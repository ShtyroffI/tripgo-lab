// Package kafka: клиент брокера (Kafka/Redpanda) на franz-go. Producer
// публикует сообщения синхронно, пишет спан publish, метрику
// messaging.publish.duration и кладёт контекст трассировки в заголовки
// сообщения (W3C TraceContext). Про форматы сообщений пакет ничего не знает
package kafka

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

const (
	meterName   = "github.com/ShtyroffI/tripgo-lab/internal/infra/kafka"
	spanName    = "publish"
	systemKafka = "kafka"
)

// Границы корзин гистограммы в секундах: те же, что у rpc.client.duration
var durationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10}

// Header: заголовок сообщения. Срез, а не map, чтобы порядок был предсказуемым
type Header struct {
	Key   string
	Value string
}

// Config задаёт параметры producer
type Config struct {
	Brokers []string
	// Timeout ограничивает один Publish целиком, включая ретраи franz-go
	Timeout        time.Duration
	TracerProvider trace.TracerProvider
	MeterProvider  metric.MeterProvider
	Propagator     propagation.TextMapPropagator
}

// Producer публикует сообщения через один переиспользуемый kgo.Client
type Producer struct {
	client   *kgo.Client
	timeout  time.Duration
	tracer   trace.Tracer
	prop     propagation.TextMapPropagator
	duration metric.Float64Histogram
}

// New создаёт producer. Соединение с брокером открывается лениво при первой
// публикации, поэтому недоступный брокер старту не мешает
func New(cfg Config) (*Producer, error) {
	tp := cfg.TracerProvider
	if tp == nil {
		tp = tracenoop.NewTracerProvider()
	}
	mp := cfg.MeterProvider
	if mp == nil {
		mp = metricnoop.NewMeterProvider()
	}
	prop := cfg.Propagator
	if prop == nil {
		prop = propagation.TraceContext{}
	}

	duration, err := mp.Meter(meterName).Float64Histogram("messaging.publish.duration",
		metric.WithDescription("Длительность публикации сообщения в топик"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(durationBuckets...))
	if err != nil {
		return nil, fmt.Errorf("create messaging.publish.duration: %w", err)
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		// Подтверждение от всех синхронных реплик. Вместе с идемпотентным
		// producer (включён в franz-go по умолчанию) ретраи внутри клиента не
		// плодят дублей и не переставляют сообщения
		kgo.RequiredAcks(kgo.AllISRAcks()),
		// Если запись ушла, а ответ потерялся, идемпотентный producer по
		// умолчанию не даёт её отменить и ждёт исхода. Нам важнее уложиться в
		// таймаут, поэтому отмену разрешаем. Цена: повторная отправка
		// отменённой записи может дать дубль
		kgo.AllowIdempotentProduceCancellation(),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka client: %w", err)
	}

	return &Producer{
		client:   client,
		timeout:  cfg.Timeout,
		tracer:   tp.Tracer(meterName),
		prop:     prop,
		duration: duration,
	}, nil
}

// Close дописывает буферизованные сообщения и закрывает соединения
func (p *Producer) Close() {
	p.client.Close()
}

// Publish синхронно отправляет одно сообщение и ждёт подтверждения брокера.
// Отмена ctx вызывающего не обрывает публикацию (запрос клиента уже может быть
// закрыт, а поездка завершена), но трейс из ctx сохраняется. Предел один:
// Config.Timeout. Ошибка таймаута не значит, что записи нет в топике: брокер
// мог её принять, а ответ потеряться
func (p *Producer) Publish(ctx context.Context, topic string, key []byte, headers []Header, value []byte) (err error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.timeout)
	defer cancel()

	destination := attribute.String("messaging.destination.name", topic)

	ctx, span := p.tracer.Start(ctx, spanName,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", systemKafka),
			destination,
			attribute.String("messaging.operation.name", "publish"),
			attribute.String("messaging.operation.type", "send"),
			attribute.Int("messaging.message.body.size", len(value)),
		))
	start := time.Now()
	defer func() {
		// Длительность пишем и для ошибок: именно по ним видно проблемы брокера
		p.duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(destination))
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			span.SetAttributes(attribute.String("error.type", errorType(err)))
		}
		span.End()
	}()

	rec := &kgo.Record{
		Topic:   topic,
		Key:     key,
		Value:   value,
		Headers: make([]kgo.RecordHeader, 0, len(headers)+1),
	}
	for _, h := range headers {
		rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: h.Key, Value: []byte(h.Value)})
	}
	// Контекст спана publish уходит в traceparent: consumer продолжит этот трейс
	p.prop.Inject(ctx, &headerCarrier{headers: &rec.Headers})

	if err := p.produce(ctx, rec); err != nil {
		return fmt.Errorf("produce to %s: %w", topic, err)
	}
	return nil
}

// produce отправляет запись и ждёт исхода не дольше ctx. ProduceSync не
// подходит: отмену он замечает не сразу, например после обрыва соединения
// сначала ждёт обновления метаданных (до 5 с). Буфер канала нужен, чтобы
// запоздавший ответ не заблокировал клиент
func (p *Producer) produce(ctx context.Context, rec *kgo.Record) error {
	done := make(chan error, 1)
	p.client.Produce(ctx, rec, func(_ *kgo.Record, err error) { done <- err })

	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func errorType(err error) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	return "publish_error"
}

// headerCarrier: propagation.TextMapCarrier поверх заголовков записи Kafka
type headerCarrier struct {
	headers *[]kgo.RecordHeader
}

func (c *headerCarrier) Get(key string) string {
	for _, h := range *c.headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func (c *headerCarrier) Set(key, value string) {
	for i, h := range *c.headers {
		if h.Key == key {
			(*c.headers)[i].Value = []byte(value)
			return
		}
	}
	*c.headers = append(*c.headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
}

func (c *headerCarrier) Keys() []string {
	keys := make([]string, 0, len(*c.headers))
	for _, h := range *c.headers {
		keys = append(keys, h.Key)
	}
	return keys
}
