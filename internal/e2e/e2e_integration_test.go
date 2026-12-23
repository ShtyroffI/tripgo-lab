//go:build integration

package e2e_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/ShtyroffI/tripgo-lab/internal/consumer/tripcommands"
	"github.com/ShtyroffI/tripgo-lab/internal/infra/kafka"
	"github.com/ShtyroffI/tripgo-lab/internal/infra/telemetry"
	"github.com/ShtyroffI/tripgo-lab/internal/usecase/trip/create"
)

const pollInterval = 50 * time.Millisecond

// pipeline: настоящая цепочка из container.buildConsumer, но с уникальными
// топиками и группой на каждый тест и ManualReader вместо OTLP
type pipeline struct {
	topic, dlqTopic, group string

	consumer *kafka.Consumer
	reader   *sdkmetric.ManualReader
	client   *kgo.Client // для отправки команд
	stopped  bool
	driverID []uuid.UUID
}

func newPipeline(t *testing.T) *pipeline {
	t.Helper()

	p := &pipeline{
		topic:    "test.trip.commands." + uuid.NewString(),
		dlqTopic: "test.trip.commands.dlq." + uuid.NewString(),
		group:    "test-group-" + uuid.NewString(),
	}

	// Одна партиция: порядок и оффсеты в тесте предсказуемы
	admin, err := kgo.NewClient(kgo.SeedBrokers(testBroker))
	require.NoError(t, err)
	t.Cleanup(admin.Close)
	_, err = kadm.NewClient(admin).CreateTopics(t.Context(), 1, 1, nil, p.topic, p.dlqTopic)
	require.NoError(t, err)

	p.client, err = kgo.NewClient(kgo.SeedBrokers(testBroker))
	require.NoError(t, err)
	t.Cleanup(p.client.Close)

	tp := sdktrace.NewTracerProvider()
	p.reader = sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(p.reader))
	t.Cleanup(func() {
		_ = tp.Shutdown(context.Background())
		_ = mp.Shutdown(context.Background())
	})
	prop := propagation.TraceContext{}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	// Реальная сборка: репозиторий, менеджер транзакций, usecase, обработчик
	tripMetrics, err := telemetry.NewTripMetrics(mp, testRepo)
	require.NoError(t, err)
	createUC := create.New(testRepo, testTx, tripMetrics, log)

	producer, err := kafka.New(kafka.Config{
		Brokers:        []string{testBroker},
		Timeout:        testTimeout,
		TracerProvider: tp,
		MeterProvider:  mp,
		Propagator:     prop,
	})
	require.NoError(t, err)
	t.Cleanup(producer.Close)

	cmdMetrics, err := telemetry.NewCommandMetrics(mp)
	require.NoError(t, err)

	p.consumer, err = kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers:        []string{testBroker},
		Group:          p.group,
		Topic:          p.topic,
		DLQTopic:       p.dlqTopic,
		Handler:        tripcommands.New(createUC, log),
		DLQ:            producer,
		Metrics:        cmdMetrics,
		Log:            log,
		TracerProvider: tp,
		Propagator:     prop,
	})
	require.NoError(t, err)
	p.consumer.Start(t.Context())
	t.Cleanup(func() { p.stop(t) })

	// Чистим только свои строки: processed_commands и история уходят каскадом
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		defer cancel()
		_, err := testPool.Exec(ctx, `DELETE FROM trips WHERE driver_id = ANY($1)`, p.driverID)
		assert.NoError(t, err)
	})

	return p
}

// stop останавливает consumer: он дорабатывает текущую запись и коммитит оффсеты.
// Повторный вызов безопасен
func (p *pipeline) stop(t *testing.T) {
	t.Helper()
	if p.stopped {
		return
	}
	p.stopped = true

	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	require.NoError(t, p.consumer.Stop(ctx))
}

// command: тело команды по contracts/events/README.md
type command struct {
	CommandID  string `json:"command_id"`
	UserID     string `json:"user_id"`
	DriverID   string `json:"driver_id"`
	StartPoint point  `json:"start_point"`
	EndPoint   point  `json:"end_point"`
	Price      int64  `json:"price"`
	IssuedAt   string `json:"issued_at"`
}

type point struct {
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
}

func newCommand(driverID uuid.UUID) command {
	return command{
		CommandID:  uuid.NewString(),
		UserID:     uuid.NewString(),
		DriverID:   driverID.String(),
		StartPoint: point{Latitude: 59.9398, Longitude: 30.3146},
		EndPoint:   point{Latitude: 59.9290, Longitude: 30.3626},
		Price:      1450,
		IssuedAt:   time.Now().UTC().Format(time.RFC3339),
	}
}

// newDriver выдаёт водителя и запоминает его для очистки
func (p *pipeline) newDriver() uuid.UUID {
	id := uuid.New()
	p.driverID = append(p.driverID, id)
	return id
}

// send кладёт команду в топик с ключом driver_id, как в продакшене
func (p *pipeline) send(t *testing.T, c command) {
	t.Helper()

	body, err := json.Marshal(c)
	require.NoError(t, err)
	p.sendRaw(t, c.DriverID, body)
}

func (p *pipeline) sendRaw(t *testing.T, key string, body []byte) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	rec := &kgo.Record{
		Topic:   p.topic,
		Key:     []byte(key),
		Value:   body,
		Headers: []kgo.RecordHeader{{Key: "content-type", Value: []byte("application/json")}},
	}
	require.NoError(t, p.client.ProduceSync(ctx, rec).FirstErr())
}

type tripRow struct {
	ID                                 uuid.UUID
	UserID                             uuid.UUID
	Status                             string
	StartLat, StartLon, EndLat, EndLon float64
	Price                              int64
}

func tripsOfDriver(t *testing.T, driverID uuid.UUID) []tripRow {
	t.Helper()

	rows, err := testPool.Query(t.Context(),
		`SELECT id, user_id, status, start_latitude, start_longitude, end_latitude, end_longitude, price
		 FROM trips WHERE driver_id = $1`, driverID)
	require.NoError(t, err)
	defer rows.Close()

	var out []tripRow
	for rows.Next() {
		var r tripRow
		require.NoError(t, rows.Scan(&r.ID, &r.UserID, &r.Status, &r.StartLat, &r.StartLon, &r.EndLat, &r.EndLon, &r.Price))
		out = append(out, r)
	}
	require.NoError(t, rows.Err())
	return out
}

func commandProcessed(t *testing.T, commandID string) (tripID uuid.UUID, ok bool) {
	t.Helper()

	err := testPool.QueryRow(t.Context(),
		`SELECT trip_id FROM processed_commands WHERE command_id = $1`, commandID).Scan(&tripID)
	if err != nil {
		return uuid.Nil, false
	}
	return tripID, true
}

// awaitTrips ждёт, пока у водителя появится ровно одна поездка; опрос с дедлайном
func awaitTrips(t *testing.T, driverID uuid.UUID) []tripRow {
	t.Helper()

	require.Eventually(t, func() bool {
		return len(tripsOfDriver(t, driverID)) == 1
	}, testTimeout, pollInterval, "ждали одну поездку водителя %s", driverID)
	return tripsOfDriver(t, driverID)
}

// consumedCounts собирает tripgo.commands.consumed по лейблу result
func (p *pipeline) consumedCounts(t *testing.T) map[string]int64 {
	t.Helper()

	var rm metricdata.ResourceMetrics
	require.NoError(t, p.reader.Collect(t.Context(), &rm))

	out := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "tripgo.commands.consumed" {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			for _, dp := range sum.DataPoints {
				res, _ := dp.Attributes.Value("result")
				out[res.AsString()] += dp.Value
			}
		}
	}
	return out
}

// awaitConsumed ждёт, пока счётчик consumed совпадёт с want
func (p *pipeline) awaitConsumed(t *testing.T, want map[string]int64) {
	t.Helper()

	var got map[string]int64
	ok := assert.Eventually(t, func() bool {
		got = p.consumedCounts(t)
		for k, v := range want {
			if got[k] != v {
				return false
			}
		}
		return true
	}, testTimeout, pollInterval)
	require.True(t, ok, "tripgo.commands.consumed: got %v, want %v", got, want)
}

// committed: закоммитированный группой оффсет партиции 0 или -1
func (p *pipeline) committed(t *testing.T) int64 {
	t.Helper()

	cl, err := kgo.NewClient(kgo.SeedBrokers(testBroker))
	require.NoError(t, err)
	defer cl.Close()

	offsets, err := kadm.NewClient(cl).FetchOffsets(t.Context(), p.group)
	require.NoError(t, err)
	o, ok := offsets.Lookup(p.topic, 0)
	if !ok {
		return -1
	}
	return o.At
}

// awaitDLQ читает n сообщений DLQ с начала; ожидание ограничено ctx
func (p *pipeline) awaitDLQ(t *testing.T, n int) []*kgo.Record {
	t.Helper()

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(testBroker),
		kgo.ConsumeTopics(p.dlqTopic),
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

func headerValues(r *kgo.Record) map[string]string {
	m := make(map[string]string, len(r.Headers))
	for _, h := range r.Headers {
		m[h.Key] = string(h.Value)
	}
	return m
}

// assertDLQEnd сверяет конечный оффсет DLQ (сколько сообщений туда попало):
// так отсутствие лишних записей проверяется без ожидания "на всякий случай"
func (p *pipeline) assertDLQEnd(t *testing.T, want int64) {
	t.Helper()

	cl, err := kgo.NewClient(kgo.SeedBrokers(testBroker))
	require.NoError(t, err)
	defer cl.Close()

	ends, err := kadm.NewClient(cl).ListEndOffsets(t.Context(), p.dlqTopic)
	require.NoError(t, err)
	o, ok := ends.Lookup(p.dlqTopic, 0)
	require.True(t, ok)
	assert.Equal(t, want, o.Offset)
}

func TestE2E_ValidCommandCreatesTrip(t *testing.T) {
	p := newPipeline(t)
	driver := p.newDriver()
	cmd := newCommand(driver)

	p.send(t, cmd)

	trips := awaitTrips(t, driver)
	tr := trips[0]
	assert.Equal(t, "active", tr.Status)
	assert.Equal(t, cmd.UserID, tr.UserID.String())
	assert.EqualValues(t, 1450, tr.Price)
	assert.InDelta(t, 59.9398, tr.StartLat, 1e-9)
	assert.InDelta(t, 30.3146, tr.StartLon, 1e-9)
	assert.InDelta(t, 59.9290, tr.EndLat, 1e-9)
	assert.InDelta(t, 30.3626, tr.EndLon, 1e-9)

	// inbox: command_id привязан к созданной поездке
	require.Eventually(t, func() bool {
		id, ok := commandProcessed(t, cmd.CommandID)
		return ok && id == tr.ID
	}, testTimeout, pollInterval)

	p.awaitConsumed(t, map[string]int64{"ok": 1})
	p.stop(t) // коммит оффсетов при остановке
	assert.Equal(t, int64(1), p.committed(t), "сообщение закоммичено")
	p.assertDLQEnd(t, 0)
}

func TestE2E_DuplicateCommandCreatesOneTrip(t *testing.T) {
	p := newPipeline(t)
	driver := p.newDriver()
	cmd := newCommand(driver)

	p.send(t, cmd)
	awaitTrips(t, driver)
	p.awaitConsumed(t, map[string]int64{"ok": 1})

	// Та же команда ещё раз (повторная доставка): тот же command_id
	p.send(t, cmd)
	p.awaitConsumed(t, map[string]int64{"ok": 1, "duplicate": 1})

	assert.Len(t, tripsOfDriver(t, driver), 1, "поездка одна")
	p.stop(t)
	assert.Equal(t, int64(2), p.committed(t), "оба сообщения закоммичены")
	p.assertDLQEnd(t, 0) // дубль не ошибка, в DLQ не уходит
}

func TestE2E_BrokenJSONGoesToDLQAndNextCommandProcessed(t *testing.T) {
	p := newPipeline(t)
	driver := p.newDriver()

	// Битое сообщение с тем же ключом, что у следующей валидной команды
	broken := []byte(`{"command_id": "not a json`)
	p.sendRaw(t, driver.String(), broken)
	cmd := newCommand(driver)
	p.send(t, cmd)

	// Партиция не заблокирована: валидная команда после битой создала поездку
	trips := awaitTrips(t, driver)
	assert.Equal(t, "active", trips[0].Status)

	p.awaitConsumed(t, map[string]int64{"ok": 1, "dlq": 1})
	p.stop(t)
	assert.Equal(t, int64(2), p.committed(t))

	dlq := p.awaitDLQ(t, 1)[0]
	assert.Equal(t, driver.String(), string(dlq.Key))
	assert.Equal(t, broken, dlq.Value, "тело сообщения в DLQ без изменений")
	h := headerValues(dlq)
	assert.Equal(t, "invalid_json", h["dlq.reason"])
	assert.NotEmpty(t, h["dlq.error"])
	assert.Equal(t, p.topic, h["dlq.original_topic"])
	assert.Equal(t, "0", h["dlq.original_partition"])
	assert.Equal(t, "0", h["dlq.original_offset"])
	_, err := time.Parse(time.RFC3339, h["dlq.occurred_at"])
	require.NoError(t, err)
	assert.Equal(t, "application/json", h["content-type"])
	p.assertDLQEnd(t, 1)
}

func TestE2E_NewCommandForBusyDriverGoesToDLQ(t *testing.T) {
	p := newPipeline(t)
	driver := p.newDriver()

	first := newCommand(driver)
	p.send(t, first)
	awaitTrips(t, driver)

	// Новый command_id, тот же водитель с активной поездкой
	second := newCommand(driver)
	p.send(t, second)
	p.awaitConsumed(t, map[string]int64{"ok": 1, "dlq": 1})

	dlq := p.awaitDLQ(t, 1)[0]
	h := headerValues(dlq)
	assert.Equal(t, "driver_busy", h["dlq.reason"])
	assert.Equal(t, p.topic, h["dlq.original_topic"])
	assert.Equal(t, "1", h["dlq.original_offset"])
	var got command
	require.NoError(t, json.Unmarshal(dlq.Value, &got))
	assert.Equal(t, second.CommandID, got.CommandID)

	trips := tripsOfDriver(t, driver)
	require.Len(t, trips, 1, "активная поездка одна")
	assert.Equal(t, "active", trips[0].Status)

	// Откат транзакции: у отвергнутой команды нет записи в inbox
	_, ok := commandProcessed(t, second.CommandID)
	assert.False(t, ok)
	_, ok = commandProcessed(t, first.CommandID)
	assert.True(t, ok)

	p.stop(t)
	assert.Equal(t, int64(2), p.committed(t))
}
