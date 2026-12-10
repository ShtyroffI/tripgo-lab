//go:build integration

package kafka_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/redpanda"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
	"github.com/ShtyroffI/tripgo-lab/internal/events/tripevents"
	"github.com/ShtyroffI/tripgo-lab/internal/infra/kafka"
	"github.com/ShtyroffI/tripgo-lab/internal/infra/telemetry"
)

const (
	redpandaImage = "docker.redpanda.com/redpandadata/redpanda:v25.2.4"
	// Общий предел на подключение, публикацию и чтение в тесте
	testTimeout = 30 * time.Second
)

// Один контейнер Redpanda на пакет
var testBroker string

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

// run отдельно от TestMain, чтобы defer отработали до os.Exit
func run(m *testing.M) int {
	ctx := context.Background()

	container, err := redpanda.Run(ctx, redpandaImage)
	if err != nil {
		fmt.Fprintln(os.Stderr, "start redpanda container:", err)
		return 1
	}
	defer func() {
		if err := testcontainers.TerminateContainer(container); err != nil {
			fmt.Fprintln(os.Stderr, "terminate redpanda container:", err)
		}
	}()

	testBroker, err = container.KafkaSeedBroker(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, "kafka seed broker:", err)
		return 1
	}

	return m.Run()
}

// newTopic создаёт уникальный топик: тесты и повторные прогоны (-count=2) не видят чужих сообщений
func newTopic(t *testing.T) string {
	t.Helper()

	topic := "test.trip.events." + uuid.NewString()
	cl, err := kgo.NewClient(kgo.SeedBrokers(testBroker))
	require.NoError(t, err)
	t.Cleanup(cl.Close)

	_, err = kadm.NewClient(cl).CreateTopic(t.Context(), 1, 1, nil, topic)
	require.NoError(t, err)
	return topic
}

// consumeOne читает единственное сообщение топика с начала; ожидание ограничено ctx, без Sleep
func consumeOne(t *testing.T, topic string) *kgo.Record {
	t.Helper()

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(testBroker),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	require.NoError(t, err)
	t.Cleanup(cl.Close)

	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()

	fetches := cl.PollRecords(ctx, 1)
	require.NoError(t, fetches.Err())
	records := fetches.Records()
	require.Len(t, records, 1)
	return records[0]
}

type telemetryKit struct {
	spans   *tracetest.SpanRecorder
	reader  *sdkmetric.ManualReader
	tracer  trace.Tracer
	tp      *sdktrace.TracerProvider
	mp      *sdkmetric.MeterProvider
	prop    propagation.TextMapPropagator
	metrics *telemetry.EventMetrics
}

func newTelemetryKit(t *testing.T) *telemetryKit {
	t.Helper()

	spans := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		_ = tp.Shutdown(context.Background())
		_ = mp.Shutdown(context.Background())
	})

	em, err := telemetry.NewEventMetrics(mp)
	require.NoError(t, err)
	return &telemetryKit{
		spans: spans, reader: reader, tracer: tp.Tracer("test"), tp: tp, mp: mp,
		prop: propagation.TraceContext{}, metrics: em,
	}
}

func (k *telemetryKit) producer(t *testing.T, brokers []string, timeout time.Duration) *kafka.Producer {
	t.Helper()

	p, err := kafka.New(kafka.Config{
		Brokers:        brokers,
		Timeout:        timeout,
		TracerProvider: k.tp,
		MeterProvider:  k.mp,
		Propagator:     k.prop,
	})
	require.NoError(t, err)
	t.Cleanup(p.Close)
	return p
}

func (k *telemetryKit) collect(t *testing.T) map[string]metricdata.Metrics {
	t.Helper()

	var rm metricdata.ResourceMetrics
	require.NoError(t, k.reader.Collect(t.Context(), &rm))
	out := map[string]metricdata.Metrics{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			out[m.Name] = m
		}
	}
	return out
}

func headerValues(r *kgo.Record) map[string]string {
	m := make(map[string]string, len(r.Headers))
	for _, h := range r.Headers {
		m[h.Key] = string(h.Value)
	}
	return m
}

func TestProducer_Publish_KeyHeadersValueAndTrace(t *testing.T) {
	topic := newTopic(t)
	kit := newTelemetryKit(t)
	p := kit.producer(t, []string{testBroker}, testTimeout)

	// Родительский спан: publish должен стать его потомком
	ctx, parent := kit.tracer.Start(t.Context(), "parent")
	defer parent.End()

	err := p.Publish(ctx, topic, []byte("key-1"),
		[]kafka.Header{{Key: "event_type", Value: "x.y"}, {Key: "content-type", Value: "application/json"}},
		[]byte(`{"a":1}`))
	require.NoError(t, err)

	rec := consumeOne(t, topic)
	assert.Equal(t, "key-1", string(rec.Key))
	assert.JSONEq(t, `{"a":1}`, string(rec.Value))
	h := headerValues(rec)
	assert.Equal(t, "x.y", h["event_type"])
	assert.Equal(t, "application/json", h["content-type"])

	// Спан publish: kind PRODUCER, атрибуты messaging.*, ребёнок parent
	var publishSpan sdktrace.ReadOnlySpan
	for _, s := range kit.spans.Ended() {
		if s.Name() == "publish" {
			publishSpan = s
		}
	}
	require.NotNil(t, publishSpan)
	assert.Equal(t, trace.SpanKindProducer, publishSpan.SpanKind())
	assert.Equal(t, parent.SpanContext().SpanID(), publishSpan.Parent().SpanID())
	attrs := map[string]string{}
	for _, a := range publishSpan.Attributes() {
		attrs[string(a.Key)] = a.Value.String()
	}
	assert.Equal(t, "kafka", attrs["messaging.system"])
	assert.Equal(t, topic, attrs["messaging.destination.name"])

	// traceparent в заголовке продолжает трейс и указывает на спан publish
	require.Contains(t, h, "traceparent")
	extracted := trace.SpanContextFromContext(
		kit.prop.Extract(t.Context(), propagation.MapCarrier{"traceparent": h["traceparent"]}),
	)
	assert.Equal(t, publishSpan.SpanContext().TraceID(), extracted.TraceID())
	assert.Equal(t, publishSpan.SpanContext().SpanID(), extracted.SpanID())

	// Метрика длительности с атрибутом топика
	hist, ok := kit.collect(t)["messaging.publish.duration"].Data.(metricdata.Histogram[float64])
	require.True(t, ok)
	require.Len(t, hist.DataPoints, 1)
	assert.Equal(t, uint64(1), hist.DataPoints[0].Count)
	v, ok := hist.DataPoints[0].Attributes.Value("messaging.destination.name")
	require.True(t, ok)
	assert.Equal(t, topic, v.AsString())
}

func TestProducer_PublishTripCompleted_EndToEnd(t *testing.T) {
	topic := newTopic(t)
	kit := newTelemetryKit(t)
	p := kit.producer(t, []string{testBroker}, testTimeout)
	pub := tripevents.NewPublisher(p, kit.metrics, topic)

	started := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
	finished := started.Add(18 * time.Minute)
	tr := trip.Trip{
		ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(), Price: 1450,
		Status: trip.StatusCompleted, StartedAt: started, FinishedAt: &finished,
	}

	require.NoError(t, pub.PublishTripCompleted(t.Context(), tr))

	rec := consumeOne(t, topic)
	assert.Equal(t, tr.ID.String(), string(rec.Key))
	h := headerValues(rec)
	assert.Equal(t, "trip.completed", h["event_type"])
	assert.Equal(t, "application/json", h["content-type"])
	assert.Contains(t, h, "traceparent")

	var body map[string]any
	require.NoError(t, json.Unmarshal(rec.Value, &body))
	assert.Equal(t, h["event_id"], body["event_id"])
	assert.Equal(t, "trip.completed", body["event_type"])
	assert.Equal(t, tr.ID.String(), body["trip_id"])
	assert.Equal(t, tr.UserID.String(), body["user_id"])
	assert.Equal(t, tr.DriverID.String(), body["driver_id"])
	assert.InDelta(t, 1450, body["price"], 0)
	assert.Equal(t, "2026-08-24T12:00:00Z", body["started_at"])
	assert.Equal(t, "2026-08-24T12:18:00Z", body["finished_at"])
	assert.Contains(t, body, "occurred_at")

	// tripgo.events.published{event_type=trip.completed,result=ok} == 1
	sum, ok := kit.collect(t)["tripgo.events.published"].Data.(metricdata.Sum[int64])
	require.True(t, ok)
	require.Len(t, sum.DataPoints, 1)
	assert.Equal(t, int64(1), sum.DataPoints[0].Value)
	result, _ := sum.DataPoints[0].Attributes.Value("result")
	assert.Equal(t, "ok", result.AsString())
}

func TestProducer_Publish_BrokerUnavailable(t *testing.T) {
	kit := newTelemetryKit(t)
	// Порт без брокера: Publish не зависает, а возвращает ошибку по таймауту
	p := kit.producer(t, []string{"127.0.0.1:1"}, 500*time.Millisecond)
	pub := tripevents.NewPublisher(p, kit.metrics, "trip.events.v1")
	finished := time.Now()
	tr := trip.Trip{ID: uuid.New(), Status: trip.StatusCompleted, StartedAt: finished, FinishedAt: &finished}

	err := pub.PublishTripCompleted(t.Context(), tr)

	require.Error(t, err)

	sum, ok := kit.collect(t)["tripgo.events.published"].Data.(metricdata.Sum[int64])
	require.True(t, ok)
	require.Len(t, sum.DataPoints, 1)
	result, _ := sum.DataPoints[0].Attributes.Value("result")
	assert.Equal(t, "error", result.AsString())

	var failed int
	for _, s := range kit.spans.Ended() {
		if s.Name() == "publish" {
			assert.Equal(t, "Error", s.Status().Code.String())
			failed++
		}
	}
	assert.Equal(t, 1, failed)
}
