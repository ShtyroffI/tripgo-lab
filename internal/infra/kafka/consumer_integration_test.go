//go:build integration

package kafka_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/ShtyroffI/tripgo-lab/internal/consumer/tripcommands"
	"github.com/ShtyroffI/tripgo-lab/internal/infra/kafka"
)

// fakeHandler решает по телу сообщения: badBody и "fail" уезжают в DLQ (с
// разными причинами), остальное успешно. Все вызовы записываются
type fakeHandler struct {
	mu    sync.Mutex
	calls []string
	// onCall вызывается перед ответом с телом и номером вызова для этого тела
	onCall func(body string, n int)
	seen   chan string
}

func newFakeHandler() *fakeHandler {
	return &fakeHandler{seen: make(chan string, 100)}
}

func (h *fakeHandler) Handle(_ context.Context, msg tripcommands.Message) tripcommands.Result {
	body := string(msg.Value)

	h.mu.Lock()
	h.calls = append(h.calls, body)
	n := 0
	for _, c := range h.calls {
		if c == body {
			n++
		}
	}
	h.mu.Unlock()

	if h.onCall != nil {
		h.onCall(body, n)
	}

	var res tripcommands.Result
	switch body {
	case badBody:
		res = tripcommands.Result{Kind: tripcommands.KindDLQ, Reason: tripcommands.ReasonInvalidJSON, Err: fmt.Errorf("broken: %s", body)}
	case "fail":
		res = tripcommands.Result{Kind: tripcommands.KindDLQ, Reason: tripcommands.ReasonProcessingError, Err: fmt.Errorf("db down")}
	default:
		res = tripcommands.Result{Kind: tripcommands.KindOK}
	}
	h.seen <- body
	return res
}

func (h *fakeHandler) callsFor(body string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, c := range h.calls {
		if c == body {
			n++
		}
	}
	return n
}

type countingMetrics struct {
	mu      sync.Mutex
	results []string
}

func (m *countingMetrics) CommandConsumed(_ context.Context, result string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.results = append(m.results, result)
}

func (m *countingMetrics) snapshot() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.results...)
}

const resultDLQ = "dlq"

func produce(t *testing.T, topic string, headers []kgo.RecordHeader, values ...string) {
	t.Helper()

	cl, err := kgo.NewClient(kgo.SeedBrokers(testBroker))
	require.NoError(t, err)
	defer cl.Close()

	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	for _, v := range values {
		rec := &kgo.Record{Topic: topic, Key: []byte("driver-1"), Value: []byte(v), Headers: headers}
		require.NoError(t, cl.ProduceSync(ctx, rec).FirstErr())
	}
}

func startConsumer(t *testing.T, kit *telemetryKit, group, topic, dlqTopic string, h kafka.CommandHandler, m kafka.ConsumerMetrics) *kafka.Consumer {
	t.Helper()

	c, err := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers:        []string{testBroker},
		Group:          group,
		Topic:          topic,
		DLQTopic:       dlqTopic,
		Handler:        h,
		DLQ:            kit.producer(t, []string{testBroker}, testTimeout),
		Metrics:        m,
		Log:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		InitialBackoff: time.Millisecond,
		MaxBackoff:     5 * time.Millisecond,
		TracerProvider: kit.tp,
		Propagator:     kit.prop,
	})
	require.NoError(t, err)
	c.Start(t.Context())
	return c
}

func stop(t *testing.T, c *kafka.Consumer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	require.NoError(t, c.Stop(ctx))
}

// awaitSeen ждёт n окончательно обработанных сообщений; предел ctx, без Sleep
func awaitSeen(t *testing.T, h *fakeHandler, n int) []string {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	var got []string
	for len(got) < n {
		select {
		case body := <-h.seen:
			got = append(got, body)
		case <-ctx.Done():
			require.FailNowf(t, "timeout", "got %v, want %d messages", got, n)
		}
	}
	return got
}

// committedOffset: закоммитированный оффсет партиции 0 или -1, если коммита нет
func committedOffset(t *testing.T, group, topic string) int64 {
	t.Helper()

	cl, err := kgo.NewClient(kgo.SeedBrokers(testBroker))
	require.NoError(t, err)
	defer cl.Close()

	offsets, err := kadm.NewClient(cl).FetchOffsets(t.Context(), group)
	require.NoError(t, err)
	o, ok := offsets.Lookup(topic, 0)
	if !ok {
		return -1
	}
	return o.At
}

func consumeAll(t *testing.T, topic string, n int) []*kgo.Record {
	t.Helper()

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(testBroker),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	require.NoError(t, err)
	defer cl.Close()

	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	var out []*kgo.Record
	for len(out) < n {
		fetches := cl.PollRecords(ctx, n-len(out))
		require.NoError(t, fetches.Err())
		out = append(out, fetches.Records()...)
	}
	return out
}

func TestConsumer_BrokenMessageGoesToDLQAndOffsetsCommitted(t *testing.T) {
	topic, dlqTopic := newTopic(t), newTopic(t)
	group := "test-group-" + uuid.NewString()
	kit := newTelemetryKit(t)
	h, m := newFakeHandler(), &countingMetrics{}

	// Родительский спан: consume должен продолжить его трейс
	ctx, parent := kit.tracer.Start(t.Context(), "parent")
	defer parent.End()
	traceparent := fmt.Sprintf("00-%s-%s-01", parent.SpanContext().TraceID(), parent.SpanContext().SpanID())
	_ = ctx

	produce(t, topic,
		[]kgo.RecordHeader{{Key: "content-type", Value: []byte("application/json")}, {Key: "traceparent", Value: []byte(traceparent)}},
		"first", badBody, "second")

	c := startConsumer(t, kit, group, topic, dlqTopic, h, m)
	got := awaitSeen(t, h, 3)
	assert.Equal(t, []string{"first", badBody, "second"}, got, "сообщение после битого обработано, порядок сохранён")

	stop(t, c) // дорабатывает пачку и коммитит
	assert.Equal(t, int64(3), committedOffset(t, group, topic))
	assert.Equal(t, []string{"ok", "dlq", "ok"}, m.snapshot())

	// DLQ: сообщение как есть + все заголовки
	dlq := consumeAll(t, dlqTopic, 1)[0]
	assert.Equal(t, "driver-1", string(dlq.Key))
	assert.Equal(t, badBody, string(dlq.Value))
	hs := headerValues(dlq)
	assert.Equal(t, "application/json", hs["content-type"])
	assert.Equal(t, "invalid_json", hs["dlq.reason"])
	assert.Equal(t, "broken: bad", hs["dlq.error"])
	assert.Equal(t, topic, hs["dlq.original_topic"])
	assert.Equal(t, "0", hs["dlq.original_partition"])
	assert.Equal(t, "1", hs["dlq.original_offset"])
	occurred, err := time.Parse(time.RFC3339, hs["dlq.occurred_at"])
	require.NoError(t, err)
	assert.WithinDuration(t, time.Now(), occurred, time.Minute)

	// Спан consume продолжает трейс отправителя
	var consumeSpans int
	for _, s := range kit.spans.Ended() {
		if s.Name() == "consume" {
			consumeSpans++
			assert.Equal(t, parent.SpanContext().TraceID(), s.SpanContext().TraceID())
			assert.Equal(t, parent.SpanContext().SpanID(), s.Parent().SpanID())
		}
	}
	assert.Equal(t, 3, consumeSpans)

	// Новый consumer той же группы ничего не получает повторно, только новое
	h2 := newFakeHandler()
	produce(t, topic, nil, "third")
	c2 := startConsumer(t, kit, group, topic, dlqTopic, h2, &countingMetrics{})
	assert.Equal(t, []string{"third"}, awaitSeen(t, h2, 1))
	stop(t, c2)
	assert.Equal(t, 0, h2.callsFor("first")+h2.callsFor(badBody)+h2.callsFor("second"), "нет повторной доставки")
	assert.Equal(t, int64(4), committedOffset(t, group, topic))
}

func TestConsumer_UsecaseError_GoesToDLQWithoutRetryAndNextRecordProcessed(t *testing.T) {
	topic, dlqTopic := newTopic(t), newTopic(t)
	group := "test-group-" + uuid.NewString()
	kit := newTelemetryKit(t)
	m := &countingMetrics{}
	h := newFakeHandler()

	produce(t, topic, nil, "fail", "after")
	c := startConsumer(t, kit, group, topic, dlqTopic, h, m)
	got := awaitSeen(t, h, 2)
	stop(t, c)

	assert.Equal(t, []string{"fail", "after"}, got)
	assert.Equal(t, 1, h.callsFor("fail"), "повторов обработки нет")
	assert.Equal(t, int64(2), committedOffset(t, group, topic))
	assert.Equal(t, []string{resultDLQ, "ok"}, m.snapshot())

	dlq := consumeAll(t, dlqTopic, 1)[0]
	assert.Equal(t, "fail", string(dlq.Value))
	hs := headerValues(dlq)
	assert.Equal(t, "processing_error", hs["dlq.reason"])
	assert.Equal(t, "0", hs["dlq.original_offset"])
}

func TestConsumer_Lag(t *testing.T) {
	topic, dlqTopic := newTopic(t), newTopic(t)
	group := "test-group-" + uuid.NewString()
	kit := newTelemetryKit(t)
	h := newFakeHandler()

	produce(t, topic, nil, "a", "b", "c")
	c := startConsumer(t, kit, group, topic, dlqTopic, h, &countingMetrics{})
	awaitSeen(t, h, 3)

	// Коммит идёт после пачки, поэтому лаг доходит до нуля чуть позже
	require.Eventually(t, func() bool {
		lag, ok, err := c.Lag(t.Context())
		return err == nil && ok && lag == 0
	}, testTimeout, 20*time.Millisecond)
	stop(t, c)
}

// Тот же сценарий, что в unit-тесте на kfake, но на настоящем Redpanda
func TestConsumer_BlockedPartitionDoesNotStopOthers_Redpanda(t *testing.T) {
	checkBlockedPartitionIsolated(t, newPartitionsEnv(t, []string{testBroker}, 2))
}
