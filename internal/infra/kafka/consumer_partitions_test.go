package kafka_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ShtyroffI/tripgo-lab/internal/consumer/tripcommands"
	"github.com/ShtyroffI/tripgo-lab/internal/infra/kafka"
)

const (
	partitionsWait = 20 * time.Second
	partitionsTick = 10 * time.Millisecond

	// badBody: команда, которую обработчик отправляет в DLQ
	badBody = "bad"
)

// partitionLog записывает, что и в каком порядке обработано по партициям.
// Тело badBody даёт исход dlq, остальные ok
type partitionLog struct {
	mu   sync.Mutex
	seen map[int32][]string
	// onHandle вызывается внутри обработки, вне блокировки
	onHandle func(body string)
}

func newPartitionLog() *partitionLog { return &partitionLog{seen: map[int32][]string{}} }

func (l *partitionLog) Handle(_ context.Context, msg tripcommands.Message) tripcommands.Result {
	body := string(msg.Value)
	if l.onHandle != nil {
		l.onHandle(body)
	}
	l.mu.Lock()
	l.seen[msg.Partition] = append(l.seen[msg.Partition], body)
	l.mu.Unlock()
	if body == badBody {
		return tripcommands.Result{Kind: tripcommands.KindDLQ, Reason: tripcommands.ReasonInvalidJSON, Err: errors.New("broken")}
	}
	return tripcommands.Result{Kind: tripcommands.KindOK}
}

func (l *partitionLog) of(partition int32) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.seen[partition]...)
}

// gatedDLQ: DLQ, который недоступен, пока его не откроют
type gatedDLQ struct {
	open     atomic.Bool
	attempts atomic.Int32
}

func (d *gatedDLQ) Publish(context.Context, string, []byte, []kafka.Header, []byte) error {
	d.attempts.Add(1)
	if !d.open.Load() {
		return errors.New("dlq unavailable")
	}
	return nil
}

type noMetrics struct{}

func (noMetrics) CommandConsumed(context.Context, string) {}

// partitionsEnv: топик с несколькими партициями и своя группа
type partitionsEnv struct {
	brokers      []string
	topic, group string
	client       *kgo.Client
	admin        *kadm.Client
}

func newPartitionsEnv(t *testing.T, brokers []string, partitions int32) *partitionsEnv {
	t.Helper()

	e := &partitionsEnv{
		brokers: brokers,
		topic:   "test.trip.commands." + uuid.NewString(),
		group:   "test-group-" + uuid.NewString(),
	}
	var err error
	e.client, err = kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	require.NoError(t, err)
	t.Cleanup(e.client.Close)
	e.admin = kadm.NewClient(e.client)
	_, err = e.admin.CreateTopic(t.Context(), partitions, 1, nil, e.topic)
	require.NoError(t, err)
	return e
}

func newFakeEnv(t *testing.T, partitions int32) *partitionsEnv {
	t.Helper()

	cluster, err := kfake.NewCluster(kfake.NumBrokers(1))
	require.NoError(t, err)
	t.Cleanup(cluster.Close)
	return newPartitionsEnv(t, cluster.ListenAddrs(), partitions)
}

func (e *partitionsEnv) send(t *testing.T, partition int32, bodies ...string) {
	t.Helper()
	for _, b := range bodies {
		rec := &kgo.Record{Topic: e.topic, Partition: partition, Value: []byte(b)}
		require.NoError(t, e.client.ProduceSync(t.Context(), rec).FirstErr())
	}
}

func (e *partitionsEnv) start(t *testing.T, h kafka.CommandHandler, dlq kafka.DLQPublisher, maxParallel int) *kafka.Consumer {
	t.Helper()

	c := e.startNoCleanup(t, h, dlq, maxParallel)
	t.Cleanup(func() { stopWithin(t, c, partitionsWait) })
	return c
}

func (e *partitionsEnv) startNoCleanup(t *testing.T, h kafka.CommandHandler, dlq kafka.DLQPublisher, maxParallel int) *kafka.Consumer {
	t.Helper()

	c, err := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers: e.brokers, Group: e.group, Topic: e.topic, DLQTopic: "dlq",
		Handler: h, DLQ: dlq, Metrics: noMetrics{},
		Log:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		MaxParallel:    maxParallel,
		InitialBackoff: time.Millisecond, MaxBackoff: 10 * time.Millisecond,
	})
	require.NoError(t, err)
	c.Start(context.Background())
	return c
}

func stopWithin(t *testing.T, c *kafka.Consumer, limit time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	assert.NoError(t, c.Stop(ctx))
}

// committed: закоммиченный оффсет партиции, 0 если коммита не было
func (e *partitionsEnv) committed(partition int32) int64 {
	ctx, cancel := context.WithTimeout(context.Background(), partitionsWait)
	defer cancel()
	offsets, err := e.admin.FetchOffsets(ctx, e.group)
	if err != nil {
		return -1
	}
	o, ok := offsets.Lookup(e.topic, partition)
	if !ok {
		return 0
	}
	return o.At
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	require.Eventually(t, cond, partitionsWait, partitionsTick, what)
}

func bodies(prefix string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s-%d", prefix, i)
	}
	return out
}

// checkBlockedPartitionIsolated: партиция 0 стоит, потому что DLQ недоступен,
// партиция 1 при этом получает новые команды и коммитит их. Потом DLQ
// возвращается, и партиция 0 доходит до конца, ничего не потеряв
func checkBlockedPartitionIsolated(t *testing.T, e *partitionsEnv) {
	t.Helper()

	h, dlq := newPartitionLog(), &gatedDLQ{}
	e.send(t, 0, "ok-before", badBody)
	e.send(t, 1, "first")
	e.start(t, h, dlq, 0)
	eventually(t, "DLQ должен отказать", func() bool { return dlq.attempts.Load() > 0 })

	eventually(t, "готовая запись партиции 1 закоммичена", func() bool { return e.committed(1) == 1 })
	// Новые сообщения по одному, чтобы пришли разными опросами. Партиция 0
	// тоже получает новые: они ждут своей очереди и чтение не останавливают
	for i := range 10 {
		e.send(t, 0, fmt.Sprintf("tail-%d", i))
		e.send(t, 1, fmt.Sprintf("next-%d", i))
		eventually(t, "партиция 1 работает дальше", func() bool { return e.committed(1) == int64(i+2) })
	}
	assert.Equal(t, []string{"ok-before", badBody}, h.of(0), "за непринятой записью ничего не обработано")
	assert.Equal(t, int64(1), e.committed(0), "запись до битой закоммичена, битая нет")

	dlq.open.Store(true)

	eventually(t, "партиция 0 продолжила", func() bool { return e.committed(0) == 12 })
	assert.Equal(t, append([]string{"ok-before", badBody}, bodies("tail", 10)...), h.of(0), "порядок сохранён, повторов нет")
	assert.Equal(t, append([]string{"first"}, bodies("next", 10)...), h.of(1))
}

func TestConsumer_BlockedPartitionDoesNotStopOthers(t *testing.T) {
	t.Parallel()
	checkBlockedPartitionIsolated(t, newFakeEnv(t, 2))
}

// Партиция, ждущая DLQ, не занимает место в общем пределе параллелизма
func TestConsumer_BlockedPartitionReleasesParallelSlot(t *testing.T) {
	t.Parallel()

	e := newFakeEnv(t, 2)
	h, dlq := newPartitionLog(), &gatedDLQ{}
	e.send(t, 0, badBody)
	e.start(t, h, dlq, 1)
	eventually(t, "DLQ должен отказать", func() bool { return dlq.attempts.Load() > 0 })

	e.send(t, 1, "a", "b")

	eventually(t, "партиция 1 обработана", func() bool { return e.committed(1) == 2 })
}

// Обработчиков одновременно не больше MaxParallel на все партиции
func TestConsumer_MaxParallelIsShared(t *testing.T) {
	t.Parallel()

	const partitions, limit = 6, 2
	e := newFakeEnv(t, partitions)
	h := newPartitionLog()
	var running, peak atomic.Int32
	entered := make(chan struct{}, 1000)
	release := make(chan struct{})
	h.onHandle = func(string) {
		n := running.Add(1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		entered <- struct{}{}
		<-release
		running.Add(-1)
	}
	for p := range int32(partitions) {
		e.send(t, p, bodies("m", 3)...)
	}
	e.start(t, h, &gatedDLQ{}, limit)
	for range limit {
		<-entered // предел достигнут: обработчики стоят одновременно
	}
	close(release)

	eventually(t, "всё обработано", func() bool {
		for p := range int32(partitions) {
			if e.committed(p) != 3 {
				return false
			}
		}
		return true
	})
	assert.Equal(t, int32(limit), peak.Load())
}

// Остановка не ждёт недоступный DLQ, а новый consumer начинает с битой записи
func TestConsumer_StopWhileDLQDown_RedeliversUnhandled(t *testing.T) {
	t.Parallel()

	e := newFakeEnv(t, 1)
	dlq := &gatedDLQ{}
	e.send(t, 0, "ok", badBody, "after")
	c := e.start(t, newPartitionLog(), dlq, 0)
	eventually(t, "DLQ должен отказать", func() bool { return dlq.attempts.Load() > 0 })

	stopWithin(t, c, 5*time.Second)
	assert.Equal(t, int64(1), e.committed(0))

	dlq.open.Store(true)
	h2 := newPartitionLog()
	e.start(t, h2, dlq, 0)
	eventually(t, "остаток обработан", func() bool { return e.committed(0) == 3 })
	assert.Equal(t, []string{badBody, "after"}, h2.of(0))
}

// Обработчик завис: Stop возвращается по своему сроку, а не ждёт его
func TestConsumer_StopTimeout_DoesNotHang(t *testing.T) {
	t.Parallel()

	e := newFakeEnv(t, 1)
	h := newPartitionLog()
	entered, release := make(chan struct{}, 1), make(chan struct{})
	h.onHandle = func(string) { entered <- struct{}{}; <-release }
	t.Cleanup(func() { close(release) })
	e.send(t, 0, "slow")
	c := e.startNoCleanup(t, h, &gatedDLQ{}, 0)
	<-entered

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	stopped := make(chan error, 1)
	go func() { stopped <- c.Stop(ctx) }()

	select {
	case err := <-stopped:
		require.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(partitionsWait):
		require.FailNow(t, "Stop завис")
	}
	assert.Equal(t, int64(0), e.committed(0), "недоработанная запись не закоммичена")
}

// Второй участник группы забирает часть партиций, пока одна стоит: отзыв не
// зависает, каждая запись доведена до конца, порядок в партиции сохранён
func TestConsumer_RebalanceWhilePartitionBlocked(t *testing.T) {
	t.Parallel()

	const partitions = 4
	e := newFakeEnv(t, partitions)
	h1, h2, dlq := newPartitionLog(), newPartitionLog(), &gatedDLQ{}
	for p := range int32(partitions) {
		e.send(t, p, badBody, "one")
	}
	e.start(t, h1, dlq, 0)
	eventually(t, "все партиции стоят", func() bool {
		for p := range int32(partitions) {
			if len(h1.of(p)) == 0 {
				return false
			}
		}
		return true
	})

	e.start(t, h2, dlq, 0)
	owned := func() (n int) {
		for p := range int32(partitions) {
			if len(h2.of(p)) > 0 {
				n++
			}
		}
		return n
	}
	eventually(t, "второй consumer получил партиции", func() bool { return owned() == partitions/2 })

	dlq.open.Store(true)
	for p := range int32(partitions) {
		e.send(t, p, "two")
	}
	eventually(t, "всё закоммичено", func() bool {
		for p := range int32(partitions) {
			if e.committed(p) != 3 {
				return false
			}
		}
		return true
	})
	want := []string{badBody, "one", "two"}
	for p := range int32(partitions) {
		if got := h2.of(p); len(got) > 0 {
			assert.Equal(t, want, got, "новый владелец начал с незакоммиченной записи")
			assert.Equal(t, []string{badBody}, h1.of(p), "прежний владелец больше не работает")
		} else {
			assert.Equal(t, want, h1.of(p))
		}
	}
}

// Партицию отбирают, пока команда обрабатывается: прежний владелец доводит её
// до конца и коммитит, новый начинает со следующей. Повторов нет
func TestConsumer_RebalanceWaitsForRunningCommand(t *testing.T) {
	t.Parallel()

	const partitions = 2
	e := newFakeEnv(t, partitions)
	h1, h2, dlq := newPartitionLog(), newPartitionLog(), &gatedDLQ{}
	entered, release := make(chan struct{}, 100), make(chan struct{})
	h1.onHandle = func(string) { entered <- struct{}{}; <-release }
	for p := range int32(partitions) {
		e.send(t, p, "one", "two")
	}
	e.start(t, h1, dlq, 0)
	for range partitions {
		<-entered
	}

	e.start(t, h2, dlq, 0)
	eventually(t, "группа начала ребалансировку", func() bool {
		groups, err := e.admin.DescribeGroups(context.Background(), e.group)
		return err == nil && len(groups[e.group].Members) == 2
	})
	close(release)

	eventually(t, "всё закоммичено", func() bool { return e.committed(0) == 2 && e.committed(1) == 2 })
	for p := range int32(partitions) {
		assert.Equal(t, []string{"one", "two"}, append(h1.of(p), h2.of(p)...), "партиция %d", p)
	}
}
