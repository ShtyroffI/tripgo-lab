package kafka

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/propagation"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/ShtyroffI/tripgo-lab/internal/consumer/tripcommands"
)

// scriptedHandler отдаёт заранее заданные результаты по порядку вызовов;
// на последнем результате остаётся. hook вызывается перед ответом
type scriptedHandler struct {
	results []tripcommands.Result
	calls   int
	hook    func(call int)
}

func (h *scriptedHandler) Handle(_ context.Context, _ tripcommands.Message) tripcommands.Result {
	i := min(h.calls, len(h.results)-1)
	h.calls++
	if h.hook != nil {
		h.hook(h.calls)
	}
	return h.results[i]
}

type dlqCall struct {
	topic   string
	key     []byte
	headers []Header
	value   []byte
}

// fakeDLQ: первые failures публикаций падают
type fakeDLQ struct {
	failures int
	attempts int
	sent     []dlqCall
	onFail   func()
}

func (d *fakeDLQ) Publish(_ context.Context, topic string, key []byte, headers []Header, value []byte) error {
	d.attempts++
	if d.attempts <= d.failures {
		if d.onFail != nil {
			d.onFail()
		}
		return errors.New("broker unavailable")
	}
	d.sent = append(d.sent, dlqCall{topic: topic, key: key, headers: headers, value: value})
	return nil
}

type fakeMetrics struct{ results []string }

func (m *fakeMetrics) CommandConsumed(_ context.Context, result string) {
	m.results = append(m.results, result)
}

const (
	testTopic         = "trip.commands.v1"
	testDLQTopic      = "trip.commands.v1.dlq"
	resultDLQ         = "dlq"
	headerContentType = "content-type"
)

func newTestConsumer(h CommandHandler, dlq DLQPublisher, m ConsumerMetrics) *Consumer {
	return &Consumer{
		cfg: ConsumerConfig{
			Group: "trip-service", Topic: testTopic, DLQTopic: testDLQTopic,
			Handler: h, DLQ: dlq, Metrics: m,
			// Микросекундные паузы: настоящие таймеры, но тест не ждёт
			InitialBackoff: time.Microsecond, MaxBackoff: 4 * time.Microsecond,
		},
		tracer: tracenoop.NewTracerProvider().Tracer("test"),
		prop:   propagation.TraceContext{},
		log:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		now:    func() time.Time { return time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC) },
	}
}

func record(offset int64, value string) *kgo.Record {
	return &kgo.Record{
		Topic: testTopic, Partition: 3, Offset: offset,
		Key: []byte("driver-1"), Value: []byte(value),
		Headers: []kgo.RecordHeader{{Key: headerContentType, Value: []byte("application/json")}},
	}
}

var (
	resOK  = tripcommands.Result{Kind: tripcommands.KindOK}
	resDup = tripcommands.Result{Kind: tripcommands.KindDuplicate}
	resDLQ = tripcommands.Result{Kind: tripcommands.KindDLQ, Reason: tripcommands.ReasonInvalidJSON, Err: errors.New("bad json")}
)

func TestProcessRecord_OKAndDuplicate_CommitWithoutDLQ(t *testing.T) {
	for _, res := range []tripcommands.Result{resOK, resDup} {
		t.Run(string(res.Kind), func(t *testing.T) {
			dlq, m := &fakeDLQ{}, &fakeMetrics{}
			c := newTestConsumer(&scriptedHandler{results: []tripcommands.Result{res}}, dlq, m)

			assert.True(t, c.processRecord(t.Context(), record(1, "{}")))
			assert.Empty(t, dlq.sent)
			assert.Equal(t, []string{string(res.Kind)}, m.results)
		})
	}
}

func TestProcessRecord_DLQ_PublishesAsIsWithHeaders(t *testing.T) {
	dlq, m := &fakeDLQ{}, &fakeMetrics{}
	c := newTestConsumer(&scriptedHandler{results: []tripcommands.Result{resDLQ}}, dlq, m)

	require.True(t, c.processRecord(t.Context(), record(42, "{broken")))

	require.Len(t, dlq.sent, 1)
	sent := dlq.sent[0]
	assert.Equal(t, testDLQTopic, sent.topic)
	assert.Contains(t, sent.headers, Header{Key: HeaderDLQReason, Value: tripcommands.ReasonInvalidJSON})
	assert.Contains(t, sent.headers, Header{Key: HeaderDLQOriginalOffset, Value: "42"})
	assert.Contains(t, sent.headers, Header{Key: headerContentType, Value: "application/json"})
	assert.Equal(t, "driver-1", string(sent.key))
	assert.Equal(t, "{broken", string(sent.value))
	assert.Equal(t, []string{resultDLQ}, m.results)
}

func TestProcessRecord_ProcessingError_GoesToDLQAndIsHandledOnce(t *testing.T) {
	dlq, m := &fakeDLQ{}, &fakeMetrics{}
	res := tripcommands.Result{Kind: tripcommands.KindDLQ, Reason: tripcommands.ReasonProcessingError, Err: errors.New("db down")}
	h := &scriptedHandler{results: []tripcommands.Result{res}}
	c := newTestConsumer(h, dlq, m)

	assert.True(t, c.processRecord(t.Context(), record(1, "{}")), "оффсет можно коммитить")

	assert.Equal(t, 1, h.calls, "ретраев обработки нет")
	require.Len(t, dlq.sent, 1)
	assert.Contains(t, dlq.sent[0].headers, Header{Key: HeaderDLQReason, Value: tripcommands.ReasonProcessingError})
	assert.Equal(t, []string{resultDLQ}, m.results)
}

func TestProcessRecord_DLQUnavailable_RetriesPublishWithoutRerunningHandler(t *testing.T) {
	dlq, m := &fakeDLQ{failures: 2}, &fakeMetrics{}
	h := &scriptedHandler{results: []tripcommands.Result{resDLQ}}
	c := newTestConsumer(h, dlq, m)

	assert.True(t, c.processRecord(t.Context(), record(1, "{broken")))

	assert.Equal(t, 1, h.calls)
	assert.Equal(t, 3, dlq.attempts)
	assert.Len(t, dlq.sent, 1)
	assert.Equal(t, []string{resultDLQ}, m.results)
}

func TestProcessRecord_ShutdownDuringDLQRetry_NotHandled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	// Отменяем сразу после первой неудачной публикации
	dlq := &fakeDLQ{failures: 1 << 30, onFail: cancel}
	c := newTestConsumer(&scriptedHandler{results: []tripcommands.Result{resDLQ}}, dlq, &fakeMetrics{})

	assert.False(t, c.processRecord(ctx, record(1, "{broken")))
}

func TestProcessRecord_HandlerPanic_GoesToDLQ(t *testing.T) {
	dlq, m := &fakeDLQ{}, &fakeMetrics{}
	h := &scriptedHandler{results: []tripcommands.Result{resOK}, hook: func(int) { panic("boom") }}
	c := newTestConsumer(h, dlq, m)

	assert.True(t, c.processRecord(t.Context(), record(1, "{}")))

	assert.Equal(t, 1, h.calls)
	require.Len(t, dlq.sent, 1)
	assert.Contains(t, dlq.sent[0].headers, Header{Key: HeaderDLQReason, Value: tripcommands.ReasonProcessingError})
	assert.Equal(t, []string{resultDLQ}, m.results)
}

func TestProcessPartition_ShutdownWhileDLQDown_ReturnsLastFullyHandledRecord(t *testing.T) {
	// 10 и 11 обработаны; запись 12 уходит в DLQ, он недоступен, и сервис
	// останавливают; 13 не трогаем
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	dlq := &fakeDLQ{failures: 1 << 30, onFail: cancel}
	h := &scriptedHandler{results: []tripcommands.Result{resOK, resDup, resDLQ}}
	c := newTestConsumer(h, dlq, &fakeMetrics{})
	records := []*kgo.Record{record(10, "a"), record(11, "b"), record(12, "c"), record(13, "d")}

	last := c.processPartition(ctx, records)

	require.NotNil(t, last)
	assert.Equal(t, int64(11), last.Offset)
	assert.Equal(t, 3, h.calls, "запись 13 не должна обрабатываться")
}

func TestProcessPartition_NothingHandled_ReturnsNil(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	dlq := &fakeDLQ{failures: 1 << 30, onFail: cancel}
	c := newTestConsumer(&scriptedHandler{results: []tripcommands.Result{resDLQ}}, dlq, &fakeMetrics{})

	assert.Nil(t, c.processPartition(ctx, []*kgo.Record{record(5, "a")}))
}

func TestProcessPartition_DLQRecordDoesNotBlockNext(t *testing.T) {
	dlq, m := &fakeDLQ{}, &fakeMetrics{}
	h := &scriptedHandler{results: []tripcommands.Result{resOK, resDLQ, resOK}}
	c := newTestConsumer(h, dlq, m)
	records := []*kgo.Record{record(1, "ok"), record(2, "{broken"), record(3, "ok")}

	last := c.processPartition(t.Context(), records)

	require.NotNil(t, last)
	assert.Equal(t, int64(3), last.Offset)
	assert.Len(t, dlq.sent, 1)
	assert.Equal(t, []string{"ok", resultDLQ, "ok"}, m.results)
}

func TestDLQHeaders(t *testing.T) {
	rec := record(42, "{broken")
	at := time.Date(2026, 8, 24, 15, 0, 0, 0, time.FixedZone("MSK", 3*3600))

	headers := dlqHeaders(rec, resDLQ, at)

	got := map[string]string{}
	for _, h := range headers {
		got[h.Key] = h.Value
	}
	assert.Equal(t, map[string]string{
		headerContentType:        "application/json",
		"dlq.reason":             "invalid_json",
		"dlq.error":              "bad json",
		"dlq.original_topic":     testTopic,
		"dlq.original_partition": "3",
		"dlq.original_offset":    "42",
		"dlq.occurred_at":        "2026-08-24T12:00:00Z",
	}, got)
}

func TestDLQHeaders_TruncatesLongError(t *testing.T) {
	res := tripcommands.Result{Kind: tripcommands.KindDLQ, Reason: "x", Err: errors.New(strings.Repeat("я", maxDLQErrorLen))}

	headers := dlqHeaders(record(1, ""), res, time.Now())

	for _, h := range headers {
		if h.Key == HeaderDLQError {
			assert.LessOrEqual(t, len(h.Value), maxDLQErrorLen)
			assert.True(t, strings.HasSuffix(h.Value, "я"), "UTF-8 не должен разрываться")
			return
		}
	}
	t.Fatal("dlq.error header not found")
}

func TestBackoff_DoublesUpToMax(t *testing.T) {
	c := &Consumer{cfg: ConsumerConfig{InitialBackoff: 100 * time.Millisecond, MaxBackoff: 500 * time.Millisecond}}

	assert.Equal(t, 100*time.Millisecond, c.backoff(0))
	assert.Equal(t, 200*time.Millisecond, c.backoff(1))
	assert.Equal(t, 400*time.Millisecond, c.backoff(2))
	assert.Equal(t, 500*time.Millisecond, c.backoff(3))
	assert.Equal(t, 500*time.Millisecond, c.backoff(1000))
}
