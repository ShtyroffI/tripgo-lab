package positions_test

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.uber.org/mock/gomock"

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
	"github.com/ShtyroffI/tripgo-lab/internal/worker/positions"
)

type fakeTicker struct {
	ch      chan time.Time
	stopped atomic.Bool
}

func newFakeTicker() *fakeTicker {
	return &fakeTicker{ch: make(chan time.Time)}
}

func (f *fakeTicker) C() <-chan time.Time { return f.ch }
func (f *fakeTicker) Stop()               { f.stopped.Store(true) }

func (f *fakeTicker) tick(ctx context.Context) {
	select {
	case f.ch <- time.Now():
	case <-ctx.Done():
	}
}

func allowAllMetrics(m *Mockmetrics) {
	m.EXPECT().StaleCheck(gomock.Any(), gomock.Any()).AnyTimes()
	m.EXPECT().PositionRequest(gomock.Any(), gomock.Any()).AnyTimes()
	m.EXPECT().PositionRequestDuration(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes()
	m.EXPECT().QueueSize(gomock.Any(), gomock.Any()).AnyTimes()
	m.EXPECT().ActiveWorkers(gomock.Any(), gomock.Any()).AnyTimes()
}

func newTestPool(
	t *testing.T,
	cfg positions.Config,
) (*positions.Pool, *MockstaleTripsFinder, *MockpushSender, *Mockmetrics, *fakeTicker) {
	t.Helper()
	ctrl := gomock.NewController(t)
	finder := NewMockstaleTripsFinder(ctrl)
	push := NewMockpushSender(ctrl)
	m := NewMockmetrics(ctrl)
	ticker := newFakeTicker()

	if cfg.CheckInterval == 0 {
		cfg.CheckInterval = time.Second
	}
	if cfg.StaleAfter == 0 {
		cfg.StaleAfter = 30 * time.Second
	}
	if cfg.Workers == 0 {
		cfg.Workers = 1
	}
	if cfg.QueueSize == 0 {
		cfg.QueueSize = 4
	}
	if cfg.RequestTimeout == 0 {
		cfg.RequestTimeout = time.Second
	}
	cfg.Ticker = ticker

	pool := positions.New(finder, push, m, slog.New(slog.DiscardHandler), cfg)
	return pool, finder, push, m, ticker
}

func TestPool_Deduplication(t *testing.T) {
	pool, finder, push, m, ticker := newTestPool(t, positions.Config{
		Workers:   1,
		QueueSize: 4,
	})

	st := trip.StaleTrip{ID: uuid.New(), DriverID: uuid.New()}
	pushStarted := make(chan struct{})
	pushRelease := make(chan struct{})
	dupRecorded := make(chan struct{})

	finder.EXPECT().FindStaleActive(gomock.Any(), gomock.Any()).Return([]trip.StaleTrip{st}, nil).Times(2)

	push.EXPECT().RequestPosition(gomock.Any(), st.ID, st.DriverID).DoAndReturn(
		func(_ context.Context, _, _ uuid.UUID) error {
			close(pushStarted)
			<-pushRelease
			return nil
		},
	).Times(1)

	m.EXPECT().StaleCheck(gomock.Any(), "queued").Times(1)
	m.EXPECT().StaleCheck(gomock.Any(), "duplicate").Do(func(_ context.Context, _ string) {
		close(dupRecorded)
	}).Times(1)
	m.EXPECT().PositionRequest(gomock.Any(), "success").Times(1)
	m.EXPECT().PositionRequestDuration(gomock.Any(), "success", gomock.Any()).Times(1)
	m.EXPECT().QueueSize(gomock.Any(), gomock.Any()).AnyTimes()
	m.EXPECT().ActiveWorkers(gomock.Any(), gomock.Any()).AnyTimes()

	pool.Start(t.Context())

	// Первый тик ставит задачу в работу, воркер блокируется внутри RequestPosition
	ticker.tick(t.Context())
	<-pushStarted

	// Второй тик видит ту же поездку в inFlight и отсеивает как дубликат
	ticker.tick(t.Context())
	<-dupRecorded

	close(pushRelease)
	require.NoError(t, pool.Stop(t.Context()))
	assert.True(t, ticker.stopped.Load())
}

func TestPool_CancelBeforeWorkerReadsQueue(t *testing.T) {
	pool, finder, push, m, ticker := newTestPool(t, positions.Config{
		Workers:   1,
		QueueSize: 4,
	})

	tripA := trip.StaleTrip{ID: uuid.New(), DriverID: uuid.New()}
	tripB := trip.StaleTrip{ID: uuid.New(), DriverID: uuid.New()}

	tripAStarted := make(chan struct{})
	tripARelease := make(chan struct{})
	bothQueued := make(chan struct{})
	var queuedCount atomic.Int32

	finder.EXPECT().FindStaleActive(gomock.Any(), gomock.Any()).
		Return([]trip.StaleTrip{tripA, tripB}, nil).Times(1)

	push.EXPECT().RequestPosition(gomock.Any(), tripA.ID, tripA.DriverID).DoAndReturn(
		func(_ context.Context, _, _ uuid.UUID) error {
			close(tripAStarted)
			<-tripARelease
			return nil
		},
	).Times(1)

	m.EXPECT().StaleCheck(gomock.Any(), "queued").Do(func(_ context.Context, _ string) {
		if queuedCount.Add(1) == 2 {
			close(bothQueued)
		}
	}).Times(2)
	m.EXPECT().PositionRequest(gomock.Any(), "success").Times(1)
	m.EXPECT().PositionRequestDuration(gomock.Any(), "success", gomock.Any()).Times(1)
	m.EXPECT().QueueSize(gomock.Any(), gomock.Any()).AnyTimes()
	m.EXPECT().ActiveWorkers(gomock.Any(), gomock.Any()).AnyTimes()

	pool.Start(t.Context())
	ticker.tick(t.Context())

	<-tripAStarted
	<-bothQueued

	// Отменяем tripB, пока единственный воркер занят обработкой tripA
	pool.Cancel(tripB.ID)
	close(tripARelease)

	require.NoError(t, pool.Stop(t.Context()))
}

func TestPool_QueueOverflowDropsWithoutBlockingScanner(t *testing.T) {
	pool, finder, push, m, ticker := newTestPool(t, positions.Config{
		Workers:   1,
		QueueSize: 2,
	})

	blocker := trip.StaleTrip{ID: uuid.New(), DriverID: uuid.New()}
	t1 := trip.StaleTrip{ID: uuid.New(), DriverID: uuid.New()}
	t2 := trip.StaleTrip{ID: uuid.New(), DriverID: uuid.New()}
	t3 := trip.StaleTrip{ID: uuid.New(), DriverID: uuid.New()}
	t4 := trip.StaleTrip{ID: uuid.New(), DriverID: uuid.New()}

	blockerStarted := make(chan struct{})
	blockerRelease := make(chan struct{})
	droppedDone := make(chan struct{})
	var droppedStale atomic.Int32

	gomock.InOrder(
		finder.EXPECT().FindStaleActive(gomock.Any(), gomock.Any()).Return([]trip.StaleTrip{blocker}, nil),
		finder.EXPECT().FindStaleActive(gomock.Any(), gomock.Any()).Return([]trip.StaleTrip{t1, t2, t3, t4}, nil),
	)

	push.EXPECT().RequestPosition(gomock.Any(), blocker.ID, blocker.DriverID).DoAndReturn(
		func(_ context.Context, _, _ uuid.UUID) error {
			close(blockerStarted)
			<-blockerRelease
			return nil
		},
	).Times(1)
	push.EXPECT().RequestPosition(gomock.Any(), t1.ID, t1.DriverID).Return(nil).Times(1)
	push.EXPECT().RequestPosition(gomock.Any(), t2.ID, t2.DriverID).Return(nil).Times(1)

	m.EXPECT().StaleCheck(gomock.Any(), "queued").Times(3)
	m.EXPECT().StaleCheck(gomock.Any(), "dropped").Do(func(_ context.Context, _ string) {
		if droppedStale.Add(1) == 2 {
			close(droppedDone)
		}
	}).Times(2)
	m.EXPECT().PositionRequest(gomock.Any(), "dropped").Times(2)
	m.EXPECT().PositionRequest(gomock.Any(), "success").Times(3)
	m.EXPECT().PositionRequestDuration(gomock.Any(), "success", gomock.Any()).Times(3)
	m.EXPECT().QueueSize(gomock.Any(), gomock.Any()).AnyTimes()
	m.EXPECT().ActiveWorkers(gomock.Any(), gomock.Any()).AnyTimes()

	pool.Start(t.Context())

	// Блокируем единственный воркер, чтобы очередь гарантированно не освобождалась во время второго тика
	ticker.tick(t.Context())
	<-blockerStarted

	// Задачи t1 и t2 заполняют очередь ёмкостью 2, а t3 и t4 сбрасываются без блокировки сканера
	ticker.tick(t.Context())
	<-droppedDone

	close(blockerRelease)
	require.NoError(t, pool.Stop(t.Context()))
}

func TestPool_FixedWorkerPoolConcurrency(t *testing.T) {
	const (
		workersCount = 3
		totalTrips   = 12
	)

	pool, finder, push, m, ticker := newTestPool(t, positions.Config{
		Workers:   workersCount,
		QueueSize: totalTrips,
	})

	trips := make([]trip.StaleTrip, totalTrips)
	for i := range trips {
		trips[i] = trip.StaleTrip{ID: uuid.New(), DriverID: uuid.New()}
	}

	finder.EXPECT().FindStaleActive(gomock.Any(), gomock.Any()).Return(trips, nil).Times(1)
	allowAllMetrics(m)

	var (
		current   atomic.Int32
		peak      atomic.Int32
		processed atomic.Int32
		entered   = make(chan struct{}, totalTrips)
		release   = make(chan struct{})
	)

	push.EXPECT().RequestPosition(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _, _ uuid.UUID) error {
			cur := current.Add(1)
			defer current.Add(-1)

			for {
				prev := peak.Load()
				if cur <= prev || peak.CompareAndSwap(prev, cur) {
					break
				}
			}

			n := processed.Add(1)
			entered <- struct{}{}
			if n <= workersCount {
				<-release
			}
			return nil
		},
	).Times(totalTrips)

	pool.Start(t.Context())
	ticker.tick(t.Context())

	// Ждём, пока все 3 воркера одновременно зайдут в RequestPosition
	for range workersCount {
		<-entered
	}
	close(release)

	require.NoError(t, pool.Stop(t.Context()))
	assert.Equal(t, int32(totalTrips), processed.Load())
	assert.Equal(t, int32(workersCount), peak.Load())
}

func TestPool_GracefulShutdownDrainsQueue(t *testing.T) {
	pool, finder, push, m, ticker := newTestPool(t, positions.Config{
		Workers:   1,
		QueueSize: 4,
	})

	t1 := trip.StaleTrip{ID: uuid.New(), DriverID: uuid.New()}
	t2 := trip.StaleTrip{ID: uuid.New(), DriverID: uuid.New()}
	t3 := trip.StaleTrip{ID: uuid.New(), DriverID: uuid.New()}

	t1Started := make(chan struct{})
	t1Release := make(chan struct{})
	allQueued := make(chan struct{})
	var queuedCount atomic.Int32
	var processed atomic.Int32

	finder.EXPECT().FindStaleActive(gomock.Any(), gomock.Any()).
		Return([]trip.StaleTrip{t1, t2, t3}, nil).Times(1)

	push.EXPECT().RequestPosition(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, tripID, _ uuid.UUID) error {
			if tripID == t1.ID {
				close(t1Started)
				<-t1Release
			}
			processed.Add(1)
			return nil
		},
	).Times(3)

	m.EXPECT().StaleCheck(gomock.Any(), "queued").Do(func(_ context.Context, _ string) {
		if queuedCount.Add(1) == 3 {
			close(allQueued)
		}
	}).Times(3)
	m.EXPECT().PositionRequest(gomock.Any(), "success").Times(3)
	m.EXPECT().PositionRequestDuration(gomock.Any(), "success", gomock.Any()).Times(3)
	m.EXPECT().QueueSize(gomock.Any(), gomock.Any()).AnyTimes()
	m.EXPECT().ActiveWorkers(gomock.Any(), gomock.Any()).AnyTimes()

	pool.Start(t.Context())
	ticker.tick(t.Context())

	<-t1Started
	<-allQueued

	stopErr := make(chan error, 1)
	go func() {
		stopErr <- pool.Stop(context.Background())
	}()

	close(t1Release)
	require.NoError(t, <-stopErr)
	assert.Equal(t, int32(3), processed.Load())
}

func TestPool_ForcedShutdownOnCancelledContext(t *testing.T) {
	pool, finder, push, m, ticker := newTestPool(t, positions.Config{
		Workers:        2,
		QueueSize:      4,
		RequestTimeout: time.Minute,
	})

	trips := []trip.StaleTrip{
		{ID: uuid.New(), DriverID: uuid.New()},
		{ID: uuid.New(), DriverID: uuid.New()},
		{ID: uuid.New(), DriverID: uuid.New()},
		{ID: uuid.New(), DriverID: uuid.New()},
	}

	finder.EXPECT().FindStaleActive(gomock.Any(), gomock.Any()).Return(trips, nil).Times(1)
	allowAllMetrics(m)

	entered := make(chan struct{}, 2)

	push.EXPECT().RequestPosition(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, _, _ uuid.UUID) error {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return ctx.Err()
		},
	).MinTimes(2).MaxTimes(4)

	pool.Start(t.Context())
	ticker.tick(t.Context())

	// Ждём, пока оба воркера возьмут первые две задачи и заблокируются на ctx.Done()
	<-entered
	<-entered

	stopCtx, cancel := context.WithCancel(context.Background())
	cancel()

	err := pool.Stop(stopCtx)
	require.ErrorIs(t, err, context.Canceled)
}

func TestPool_PushErrorDoesNotCrashWorker(t *testing.T) {
	pool, finder, push, m, ticker := newTestPool(t, positions.Config{
		Workers:   1,
		QueueSize: 4,
	})

	t1 := trip.StaleTrip{ID: uuid.New(), DriverID: uuid.New()}
	t2 := trip.StaleTrip{ID: uuid.New(), DriverID: uuid.New()}
	pushErr := errors.New("push service unavailable")
	secondDone := make(chan struct{})

	finder.EXPECT().FindStaleActive(gomock.Any(), gomock.Any()).
		Return([]trip.StaleTrip{t1, t2}, nil).Times(1)

	gomock.InOrder(
		push.EXPECT().RequestPosition(gomock.Any(), t1.ID, t1.DriverID).Return(pushErr),
		push.EXPECT().RequestPosition(gomock.Any(), t2.ID, t2.DriverID).DoAndReturn(
			func(_ context.Context, _, _ uuid.UUID) error {
				close(secondDone)
				return nil
			},
		),
	)

	m.EXPECT().StaleCheck(gomock.Any(), "queued").Times(2)
	m.EXPECT().PositionRequest(gomock.Any(), "error").Times(1)
	m.EXPECT().PositionRequest(gomock.Any(), "success").Times(1)
	m.EXPECT().PositionRequestDuration(gomock.Any(), "error", gomock.Any()).Times(1)
	m.EXPECT().PositionRequestDuration(gomock.Any(), "success", gomock.Any()).Times(1)
	m.EXPECT().QueueSize(gomock.Any(), gomock.Any()).AnyTimes()
	m.EXPECT().ActiveWorkers(gomock.Any(), gomock.Any()).AnyTimes()

	pool.Start(t.Context())
	ticker.tick(t.Context())
	<-secondDone

	require.NoError(t, pool.Stop(t.Context()))
}

func TestPool_FinderErrorDoesNotStopScanner(t *testing.T) {
	pool, finder, push, m, ticker := newTestPool(t, positions.Config{
		Workers:   1,
		QueueSize: 2,
	})

	st := trip.StaleTrip{ID: uuid.New(), DriverID: uuid.New()}
	done := make(chan struct{})

	gomock.InOrder(
		finder.EXPECT().FindStaleActive(gomock.Any(), gomock.Any()).Return(nil, errors.New("db timeout")),
		finder.EXPECT().FindStaleActive(gomock.Any(), gomock.Any()).Return([]trip.StaleTrip{st}, nil),
	)
	push.EXPECT().RequestPosition(gomock.Any(), st.ID, st.DriverID).DoAndReturn(
		func(_ context.Context, _, _ uuid.UUID) error {
			close(done)
			return nil
		},
	).Times(1)
	allowAllMetrics(m)

	pool.Start(t.Context())
	ticker.tick(t.Context())
	ticker.tick(t.Context())
	<-done

	require.NoError(t, pool.Stop(t.Context()))
}

func TestPool_SpanLinkAndRootSpan(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	defer func() {
		_ = tp.Shutdown(context.Background())
	}()

	pool, finder, push, m, ticker := newTestPool(t, positions.Config{
		Workers:        1,
		QueueSize:      2,
		TracerProvider: tp,
	})

	st := trip.StaleTrip{ID: uuid.New(), DriverID: uuid.New()}
	done := make(chan struct{})

	finder.EXPECT().FindStaleActive(gomock.Any(), gomock.Any()).Return([]trip.StaleTrip{st}, nil).Times(1)
	push.EXPECT().RequestPosition(gomock.Any(), st.ID, st.DriverID).DoAndReturn(
		func(_ context.Context, _, _ uuid.UUID) error {
			close(done)
			return nil
		},
	).Times(1)
	allowAllMetrics(m)

	pool.Start(t.Context())
	ticker.tick(t.Context())
	<-done

	require.NoError(t, pool.Stop(t.Context()))

	ended := spans.Ended()
	var scanSpan, reqSpan sdktrace.ReadOnlySpan
	for _, sp := range ended {
		switch sp.Name() {
		case "positions.scan":
			scanSpan = sp
		case "positions.request":
			reqSpan = sp
		}
	}

	require.NotNil(t, scanSpan)
	require.NotNil(t, reqSpan)
	assert.False(t, reqSpan.Parent().IsValid(), "positions.request должен быть корневым спаном")
	require.Len(t, reqSpan.Links(), 1)
	assert.Equal(t, scanSpan.SpanContext().TraceID(), reqSpan.Links()[0].SpanContext.TraceID())
	assert.Equal(t, scanSpan.SpanContext().SpanID(), reqSpan.Links()[0].SpanContext.SpanID())
}

func TestPool_DefaultRealTickerNoLeak(t *testing.T) {
	ctrl := gomock.NewController(t)
	finder := NewMockstaleTripsFinder(ctrl)
	push := NewMockpushSender(ctrl)
	m := NewMockmetrics(ctrl)

	finder.EXPECT().FindStaleActive(gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	allowAllMetrics(m)

	pool := positions.New(finder, push, m, slog.New(slog.DiscardHandler), positions.Config{
		CheckInterval:  time.Hour,
		StaleAfter:     time.Minute,
		Workers:        2,
		QueueSize:      2,
		RequestTimeout: time.Second,
	})

	pool.Start(t.Context())
	require.NoError(t, pool.Stop(t.Context()))
}

func TestPool_CancelAndReenqueueDoesNotReviveOldJob(t *testing.T) {
	t.Run("отменённая задача в очереди не оживает после повторной постановки", func(t *testing.T) {
		pool, finder, push, m, ticker := newTestPool(t, positions.Config{
			Workers:   1,
			QueueSize: 4,
		})

		blocker := trip.StaleTrip{ID: uuid.New(), DriverID: uuid.New()}
		target := trip.StaleTrip{ID: uuid.New(), DriverID: uuid.New()}

		blockerStarted := make(chan struct{})
		blockerRelease := make(chan struct{})
		firstBatchQueued := make(chan struct{})
		secondQueued := make(chan struct{})
		targetDone := make(chan struct{})
		var queuedCount atomic.Int32

		gomock.InOrder(
			finder.EXPECT().FindStaleActive(gomock.Any(), gomock.Any()).Return([]trip.StaleTrip{blocker, target}, nil),
			finder.EXPECT().FindStaleActive(gomock.Any(), gomock.Any()).Return([]trip.StaleTrip{target}, nil),
		)

		push.EXPECT().RequestPosition(gomock.Any(), blocker.ID, blocker.DriverID).DoAndReturn(
			func(_ context.Context, _, _ uuid.UUID) error {
				close(blockerStarted)
				<-blockerRelease
				return nil
			},
		).Times(1)

		// Старая задача target из первого тика должна быть отброшена воркером, поэтому пуш уходит ровно 1 раз
		push.EXPECT().RequestPosition(gomock.Any(), target.ID, target.DriverID).DoAndReturn(
			func(_ context.Context, _, _ uuid.UUID) error {
				close(targetDone)
				return nil
			},
		).Times(1)

		m.EXPECT().StaleCheck(gomock.Any(), "queued").Do(func(_ context.Context, _ string) {
			switch queuedCount.Add(1) {
			case 2:
				close(firstBatchQueued)
			case 3:
				close(secondQueued)
			}
		}).Times(3)
		m.EXPECT().PositionRequest(gomock.Any(), "success").Times(2)
		m.EXPECT().PositionRequestDuration(gomock.Any(), "success", gomock.Any()).Times(2)
		m.EXPECT().QueueSize(gomock.Any(), gomock.Any()).AnyTimes()
		m.EXPECT().ActiveWorkers(gomock.Any(), gomock.Any()).AnyTimes()

		pool.Start(t.Context())
		ticker.tick(t.Context())

		<-blockerStarted
		<-firstBatchQueued

		// Отменяем target и сразу ставим её же повторно, пока старая задача ещё лежит в очереди
		pool.Cancel(target.ID)
		ticker.tick(t.Context())
		<-secondQueued

		close(blockerRelease)
		<-targetDone
		require.NoError(t, pool.Stop(t.Context()))
	})

	t.Run("завершение старой задачи не удаляет запись повторно поставленной", func(t *testing.T) {
		pool, finder, push, m, ticker := newTestPool(t, positions.Config{
			Workers:   2,
			QueueSize: 4,
		})

		target := trip.StaleTrip{ID: uuid.New(), DriverID: uuid.New()}

		j1Started := make(chan struct{})
		j1Release := make(chan struct{})
		j2Started := make(chan struct{})
		j2Release := make(chan struct{})
		j1WorkerExited := make(chan struct{})
		dupRecorded := make(chan struct{})
		var pushCalls atomic.Int32

		finder.EXPECT().FindStaleActive(gomock.Any(), gomock.Any()).
			Return([]trip.StaleTrip{target}, nil).Times(3)

		push.EXPECT().RequestPosition(gomock.Any(), target.ID, target.DriverID).DoAndReturn(
			func(_ context.Context, _, _ uuid.UUID) error {
				if pushCalls.Add(1) == 1 {
					close(j1Started)
					<-j1Release
					return nil
				}
				close(j2Started)
				<-j2Release
				return nil
			},
		).Times(2)

		m.EXPECT().StaleCheck(gomock.Any(), "queued").Times(2)
		m.EXPECT().StaleCheck(gomock.Any(), "duplicate").Do(func(_ context.Context, _ string) {
			close(dupRecorded)
		}).Times(1)
		m.EXPECT().PositionRequest(gomock.Any(), "success").Times(2)
		m.EXPECT().PositionRequestDuration(gomock.Any(), "success", gomock.Any()).Times(2)
		m.EXPECT().QueueSize(gomock.Any(), gomock.Any()).AnyTimes()
		m.EXPECT().ActiveWorkers(gomock.Any(), gomock.Any()).Do(func(_ context.Context, active int64) {
			// Когда j1 завершился при работающем j2, active падает с 2 до 1 (уже после defer с проверкой токена)
			if active == 1 && pushCalls.Load() == 2 {
				select {
				case <-j1WorkerExited:
				default:
					close(j1WorkerExited)
				}
			}
		}).AnyTimes()

		pool.Start(t.Context())

		// Первый тик запускает j1 в воркере 1
		ticker.tick(t.Context())
		<-j1Started

		// Отмена + повторная постановка: j2 запускается в воркере 2 с новым токеном
		pool.Cancel(target.ID)
		ticker.tick(t.Context())
		<-j2Started

		// Завершаем j1 и ждём окончания её defer: токен j2 должен остаться в inFlight
		close(j1Release)
		<-j1WorkerExited

		// Третий тик должен увидеть j2 в inFlight и зафиксировать duplicate
		ticker.tick(t.Context())
		<-dupRecorded

		close(j2Release)
		require.NoError(t, pool.Stop(t.Context()))
	})
}

func TestPool_StopIdempotent(t *testing.T) {
	pool, finder, push, m, _ := newTestPool(t, positions.Config{
		Workers:   2,
		QueueSize: 2,
	})

	finder.EXPECT().FindStaleActive(gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	_ = push
	allowAllMetrics(m)

	pool.Start(t.Context())
	require.NoError(t, pool.Stop(t.Context()))
	require.NoError(t, pool.Stop(t.Context()))
}
