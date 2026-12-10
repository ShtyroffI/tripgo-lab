package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"golang.org/x/sync/errgroup"

	"github.com/ShtyroffI/tripgo-lab/internal/consumer/tripcommands"
)

const (
	consumeSpanName = "consume"

	defaultMaxParallel    = 8
	defaultInitialBackoff = 500 * time.Millisecond
	defaultMaxBackoff     = 10 * time.Second
	defaultCommitTimeout  = 10 * time.Second
	lagTimeout            = 3 * time.Second
	// fetchErrorPause: пауза после опроса, который вернул только ошибки
	// (брокер недоступен), чтобы не крутить цикл вхолостую
	fetchErrorPause = time.Second
	// maxDLQErrorLen: потолок заголовка dlq.error в байтах
	maxDLQErrorLen = 1024
)

// Заголовки DLQ-сообщения по заданию. Остальные заголовки исходного
// сообщения (content-type, traceparent) уезжают как есть
const (
	HeaderDLQReason            = "dlq.reason"
	HeaderDLQError             = "dlq.error"
	HeaderDLQOriginalTopic     = "dlq.original_topic"
	HeaderDLQOriginalPartition = "dlq.original_partition"
	HeaderDLQOriginalOffset    = "dlq.original_offset"
	HeaderDLQOccurredAt        = "dlq.occurred_at"
)

type (
	// CommandHandler принимает решение по одному сообщению
	CommandHandler interface {
		Handle(ctx context.Context, msg tripcommands.Message) tripcommands.Result
	}

	// DLQPublisher синхронно отправляет сообщение в топик; реализует Producer
	DLQPublisher interface {
		Publish(ctx context.Context, topic string, key []byte, headers []Header, value []byte) error
	}

	// ConsumerMetrics: счётчик tripgo.commands.consumed{result}
	ConsumerMetrics interface {
		CommandConsumed(ctx context.Context, result string)
	}
)

// ConsumerConfig задаёт параметры consumer
type ConsumerConfig struct {
	Brokers  []string
	Group    string
	Topic    string
	DLQTopic string

	Handler CommandHandler
	DLQ     DLQPublisher
	Metrics ConsumerMetrics
	Log     *slog.Logger

	// MaxParallel: сколько партиций обрабатывается одновременно
	MaxParallel int
	// InitialBackoff и MaxBackoff: пауза между повторами отправки в DLQ,
	// когда сам DLQ недоступен; удваивается до MaxBackoff
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	// CommitTimeout: предел одного коммита оффсетов, в том числе при остановке
	CommitTimeout time.Duration

	TracerProvider trace.TracerProvider
	Propagator     propagation.TextMapPropagator
}

// Consumer читает топик командами в составе consumer-группы. Оффсеты
// коммитятся вручную после обработки пачки, партиции обрабатываются
// параллельно, записи внутри партиции строго по порядку
type Consumer struct {
	client  *kgo.Client
	admin   *kadm.Client
	cfg     ConsumerConfig
	tracer  trace.Tracer
	prop    propagation.TextMapPropagator
	log     *slog.Logger
	now     func() time.Time
	cancel  context.CancelFunc
	done    chan struct{}
	started bool
	stopped atomic.Bool
}

// NewConsumer создаёт consumer. Подключение к брокеру ленивое: недоступный
// брокер старту не мешает, kgo переподключается сам
func NewConsumer(cfg ConsumerConfig) (*Consumer, error) {
	if cfg.Handler == nil || cfg.DLQ == nil || cfg.Metrics == nil || cfg.Log == nil {
		return nil, errors.New("kafka consumer: handler, dlq, metrics and log are required")
	}
	if cfg.MaxParallel <= 0 {
		cfg.MaxParallel = defaultMaxParallel
	}
	if cfg.InitialBackoff <= 0 {
		cfg.InitialBackoff = defaultInitialBackoff
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = defaultMaxBackoff
	}
	if cfg.CommitTimeout <= 0 {
		cfg.CommitTimeout = defaultCommitTimeout
	}
	tp := cfg.TracerProvider
	if tp == nil {
		tp = tracenoop.NewTracerProvider()
	}
	prop := cfg.Propagator
	if prop == nil {
		prop = propagation.TraceContext{}
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		// Оффсеты коммитим сами и только после обработки: автокоммит мог бы
		// зафиксировать запись, которую мы ещё не обработали
		kgo.DisableAutoCommit(),
		// Пока пачка обрабатывается, ребалансировка ждёт AllowRebalance:
		// иначе партицию могут отдать другому consumer'у посреди пачки
		kgo.BlockRebalanceOnPoll(),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka consumer client: %w", err)
	}

	return &Consumer{
		client: client,
		admin:  kadm.NewClient(client),
		cfg:    cfg,
		tracer: tp.Tracer(meterName),
		prop:   prop,
		log:    cfg.Log,
		now:    time.Now,
		done:   make(chan struct{}),
	}, nil
}

// Start запускает цикл чтения в отдельной горутине. Вызывать один раз
func (c *Consumer) Start(ctx context.Context) {
	ctx, c.cancel = context.WithCancel(ctx)
	c.started = true
	go func() {
		defer close(c.done)
		c.run(ctx)
	}()
}

// Stop отменяет опрос, ждёт, пока цикл доработает текущую запись и
// закоммитит обработанное, и закрывает клиент (он покидает группу). Если ctx
// истёк раньше, клиент закрывается принудительно: необработанное придёт снова
func (c *Consumer) Stop(ctx context.Context) error {
	var err error
	if c.started {
		c.cancel()
		select {
		case <-c.done:
		case <-ctx.Done():
			err = fmt.Errorf("wait for consumer loop: %w", ctx.Err())
		}
	}
	// Лаг-gauge опрашивает брокера через этот клиент: после закрытия не трогаем
	c.stopped.Store(true)
	c.client.Close()
	return err
}

// run: опрос → обработка пачки по партициям → коммит → AllowRebalance
func (c *Consumer) run(ctx context.Context) {
	for ctx.Err() == nil {
		fetches := c.client.PollFetches(ctx)
		if fetches.IsClientClosed() {
			return
		}
		c.logFetchErrors(ctx, fetches)

		handled := c.processFetches(ctx, fetches)
		c.commit(ctx, handled)
		c.client.AllowRebalance()

		// Только ошибки и ни одной записи: брокер недоступен, не крутим цикл
		if fetches.NumRecords() == 0 && fetches.Err0() != nil {
			_ = wait(ctx, fetchErrorPause)
		}
	}
}

func (c *Consumer) logFetchErrors(ctx context.Context, fetches kgo.Fetches) {
	fetches.EachError(func(topic string, partition int32, err error) {
		if errors.Is(err, context.Canceled) {
			return
		}
		c.log.WarnContext(ctx, "kafka fetch error",
			"topic", topic, "partition", partition, "error", err)
	})
}

// processFetches обрабатывает пачку: на каждую партицию своя горутина (не
// больше MaxParallel одновременно), внутри партиции записи по порядку.
// Возвращает по одной последней полностью обработанной записи на партицию
func (c *Consumer) processFetches(ctx context.Context, fetches kgo.Fetches) []*kgo.Record {
	var (
		mu      sync.Mutex
		handled []*kgo.Record
		g       errgroup.Group
	)
	g.SetLimit(c.cfg.MaxParallel)

	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		if len(p.Records) == 0 {
			return
		}
		g.Go(func() error {
			if last := c.processPartition(ctx, p.Records); last != nil {
				mu.Lock()
				handled = append(handled, last)
				mu.Unlock()
			}
			return nil
		})
	})
	_ = g.Wait()
	return handled
}

// processPartition обрабатывает записи одной партиции по порядку и
// останавливается на первой, которую не удалось довести до конца (остановка
// сервиса во время повтора отправки в DLQ). Возвращает последнюю обработанную запись или nil. Оффсет за
// необработанной записью не уходит никогда
func (c *Consumer) processPartition(ctx context.Context, records []*kgo.Record) *kgo.Record {
	var last *kgo.Record
	for _, rec := range records {
		if ctx.Err() != nil || !c.processRecord(ctx, rec) {
			break
		}
		last = rec
	}
	return last
}

// commit синхронно коммитит оффсеты: для каждой партиции запись последней
// обработанной + 1. Контекст отвязан от отмены, чтобы при остановке
// закоммитить уже сделанное. Ошибка коммита не фатальна: следующий коммит
// накроет этот, а в худшем случае после рестарта часть записей придёт
// второй раз, и inbox их отсеет
func (c *Consumer) commit(ctx context.Context, handled []*kgo.Record) {
	if len(handled) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.cfg.CommitTimeout)
	defer cancel()

	if err := c.client.CommitRecords(ctx, handled...); err != nil {
		c.log.ErrorContext(ctx, "commit offsets failed, records may be redelivered", "error", err)
	}
}

// processRecord доводит одну запись до решения и возвращает true, если
// оффсет за ней можно коммитить. Повторов обработки нет: ok, duplicate и dlq
// это окончательные решения. false только при остановке сервиса, пока
// ждали доступности DLQ
func (c *Consumer) processRecord(ctx context.Context, rec *kgo.Record) bool {
	// Контекст трассировки из заголовков: consume становится потомком publish.
	// Отмену при остановке не наследуем: текущую запись дорабатываем
	spanCtx := c.prop.Extract(context.WithoutCancel(ctx), &headerCarrier{headers: &rec.Headers})
	spanCtx, span := c.tracer.Start(spanCtx, consumeSpanName,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("messaging.system", systemKafka),
			attribute.String("messaging.destination.name", rec.Topic),
			attribute.String("messaging.operation.name", "process"),
			attribute.String("messaging.operation.type", "process"),
			attribute.String("messaging.consumer.group.name", c.cfg.Group),
			attribute.Int("messaging.destination.partition.id", int(rec.Partition)),
			attribute.Int64("messaging.kafka.offset", rec.Offset),
			attribute.Int("messaging.message.body.size", len(rec.Value)),
		))
	defer span.End()

	res := c.safeHandle(spanCtx, rec)
	if res.Kind == tripcommands.KindDLQ {
		span.SetStatus(codes.Error, res.Reason)
		span.SetAttributes(attribute.String("error.type", res.Reason))
		if !c.deliverDLQ(ctx, spanCtx, rec, res) {
			return false
		}
	}
	c.cfg.Metrics.CommandConsumed(spanCtx, string(res.Kind))
	return true
}

// safeHandle вызывает обработчик. Паника не роняет процесс: это такая же
// необработанная команда, она уезжает в DLQ с причиной processing_error
func (c *Consumer) safeHandle(ctx context.Context, rec *kgo.Record) (res tripcommands.Result) {
	defer func() {
		if r := recover(); r != nil {
			res = tripcommands.Result{
				Kind: tripcommands.KindDLQ, Reason: tripcommands.ReasonProcessingError,
				Err: fmt.Errorf("handler panic: %v", r),
			}
		}
	}()
	return c.cfg.Handler.Handle(ctx, tripcommands.Message{
		Topic: rec.Topic, Partition: rec.Partition, Offset: rec.Offset,
		Key: rec.Key, Value: rec.Value,
	})
}

// deliverDLQ отправляет запись в DLQ и повторяет отправку, пока брокер не
// подтвердит. Пока DLQ недоступен, партиция стоит: оффсет не двигается, чтобы
// не потерять сообщение, которое нигде не сохранено. false только при остановке
func (c *Consumer) deliverDLQ(ctx, spanCtx context.Context, rec *kgo.Record, res tripcommands.Result) bool {
	headers := dlqHeaders(rec, res, c.now())
	for attempt := 0; ; attempt++ {
		err := c.cfg.DLQ.Publish(spanCtx, c.cfg.DLQTopic, rec.Key, headers, rec.Value)
		if err == nil {
			c.log.ErrorContext(spanCtx, "command sent to dlq",
				"reason", res.Reason, "error", res.Err,
				"topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset)
			return true
		}

		delay := c.backoff(attempt)
		c.log.ErrorContext(spanCtx, "dlq publish failed, partition paused until it succeeds",
			"topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset,
			"attempt", attempt+1, "retry_in", delay, "error", err)
		if werr := wait(ctx, delay); werr != nil {
			return false
		}
	}
}

// backoff: InitialBackoff, удваивается на каждой попытке до MaxBackoff
func (c *Consumer) backoff(attempt int) time.Duration {
	d := c.cfg.InitialBackoff
	for i := 0; i < attempt && d < c.cfg.MaxBackoff; i++ {
		d *= 2
	}
	return min(d, c.cfg.MaxBackoff)
}

// wait ждёт d или отмены ctx; таймер вместо time.Sleep, чтобы остановка не ждала
func wait(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// dlqHeaders: заголовки исходного сообщения как есть плюс служебные dlq.*
func dlqHeaders(rec *kgo.Record, res tripcommands.Result, at time.Time) []Header {
	headers := make([]Header, 0, len(rec.Headers)+6)
	for _, h := range rec.Headers {
		headers = append(headers, Header{Key: h.Key, Value: string(h.Value)})
	}

	errText := ""
	if res.Err != nil {
		errText = truncate(res.Err.Error(), maxDLQErrorLen)
	}
	return append(headers,
		Header{Key: HeaderDLQReason, Value: res.Reason},
		Header{Key: HeaderDLQError, Value: errText},
		Header{Key: HeaderDLQOriginalTopic, Value: rec.Topic},
		Header{Key: HeaderDLQOriginalPartition, Value: strconv.Itoa(int(rec.Partition))},
		Header{Key: HeaderDLQOriginalOffset, Value: strconv.FormatInt(rec.Offset, 10)},
		Header{Key: HeaderDLQOccurredAt, Value: at.UTC().Format(time.RFC3339)},
	)
}

// truncate обрезает строку до n байт, не разрывая UTF-8
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// Lag: сколько сообщений топика группа ещё не закоммитила. Считает kadm:
// конец партиций минус закоммитированные оффсеты. Для gauge
// tripgo.consumer.lag. ok=false после Stop: клиент закрыт, значения нет
func (c *Consumer) Lag(ctx context.Context) (lag int64, ok bool, err error) {
	if c.stopped.Load() {
		return 0, false, nil
	}
	ctx, cancel := context.WithTimeout(ctx, lagTimeout)
	defer cancel()

	lags, err := c.admin.Lag(ctx, c.cfg.Group)
	if err != nil {
		return 0, false, fmt.Errorf("describe group lag: %w", err)
	}
	group, found := lags[c.cfg.Group]
	if !found {
		return 0, true, nil
	}
	if err := group.Error(); err != nil {
		return 0, false, fmt.Errorf("group %s lag: %w", c.cfg.Group, err)
	}
	return group.Lag.TotalByTopic()[c.cfg.Topic].Lag, true, nil
}
