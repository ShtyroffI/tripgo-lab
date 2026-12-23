//go:build integration

package trip_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
)

const testTimeout = 30 * time.Second

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	t.Cleanup(cancel)
	return ctx
}

// newTrip собирает новую активную поездку со свежими id
func newTrip(t *testing.T, driverID uuid.UUID) trip.Trip {
	t.Helper()
	tr, err := trip.New(uuid.New(), trip.Params{
		UserID:   uuid.New(),
		DriverID: driverID,
		Start:    trip.Point{Latitude: 55.751244, Longitude: 37.618423},
		End:      trip.Point{Latitude: 59.9342802, Longitude: 30.3350986},
		Price:    12345,
	}, time.Now())
	require.NoError(t, err)
	return tr
}

// cleanup удаляет поездку, история уходит каскадом
func cleanup(t *testing.T, ids ...uuid.UUID) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		defer cancel()
		for _, id := range ids {
			_, err := testPool.Exec(ctx, `DELETE FROM trips WHERE id = $1`, id)
			assert.NoError(t, err)
		}
	})
}

func countTrips(ctx context.Context, t *testing.T, id uuid.UUID) int {
	t.Helper()
	var n int
	require.NoError(t, testPool.QueryRow(ctx, `SELECT count(*) FROM trips WHERE id = $1`, id).Scan(&n))
	return n
}

func countHistory(ctx context.Context, t *testing.T, id uuid.UUID) int {
	t.Helper()
	var n int
	require.NoError(t, testPool.QueryRow(ctx, `SELECT count(*) FROM trip_status_history WHERE trip_id = $1`, id).Scan(&n))
	return n
}

// finish: полный сценарий завершения в одной транзакции
func finish(ctx context.Context, id uuid.UUID) error {
	return testTx.Do(ctx, func(ctx context.Context) error {
		tr, err := testRepo.GetForUpdate(ctx, id)
		if err != nil {
			return err
		}
		if err := tr.Finish(time.Now()); err != nil {
			return err
		}
		if err := testRepo.SaveFinished(ctx, tr); err != nil {
			return err
		}
		from := trip.StatusActive
		return testRepo.AddStatusHistory(ctx, id, &from, trip.StatusCompleted, "finished")
	})
}

func TestSaveAndGetRoundTrip(t *testing.T) {
	ctx := testCtx(t)
	want := newTrip(t, uuid.New())
	cleanup(t, want.ID)

	require.NoError(t, testRepo.Save(ctx, want))

	got, err := testRepo.Get(ctx, want.ID)
	require.NoError(t, err)

	assert.Equal(t, want.ID, got.ID)
	assert.Equal(t, want.UserID, got.UserID)
	assert.Equal(t, want.DriverID, got.DriverID)
	assert.Equal(t, want.Start, got.Start)
	assert.Equal(t, want.End, got.End)
	assert.Equal(t, want.Price, got.Price)
	assert.Equal(t, trip.StatusActive, got.Status)
	assert.WithinDuration(t, want.StartedAt, got.StartedAt, time.Millisecond)
	assert.Equal(t, time.UTC, got.StartedAt.Location())
	assert.Nil(t, got.FinishedAt)
}

func TestGetUnknownTripReturnsNotFound(t *testing.T) {
	ctx := testCtx(t)

	_, err := testRepo.Get(ctx, uuid.New())
	require.ErrorIs(t, err, trip.ErrTripNotFound)
}

func TestGetForUpdateUnknownTripReturnsNotFound(t *testing.T) {
	ctx := testCtx(t)

	err := testTx.Do(ctx, func(ctx context.Context) error {
		_, err := testRepo.GetForUpdate(ctx, uuid.New())
		return err
	})
	require.ErrorIs(t, err, trip.ErrTripNotFound)
}

func TestSaveSecondActiveTripForDriverReturnsDriverBusy(t *testing.T) {
	ctx := testCtx(t)
	driverID := uuid.New()
	first, second := newTrip(t, driverID), newTrip(t, driverID)
	cleanup(t, first.ID, second.ID)

	require.NoError(t, testRepo.Save(ctx, first))

	err := testRepo.Save(ctx, second)
	require.ErrorIs(t, err, trip.ErrDriverBusy)
	assert.Equal(t, 0, countTrips(ctx, t, second.ID))
}

func TestSaveAfterFinishedTripForSameDriverSucceeds(t *testing.T) {
	ctx := testCtx(t)
	driverID := uuid.New()
	first, second := newTrip(t, driverID), newTrip(t, driverID)
	cleanup(t, first.ID, second.ID)

	require.NoError(t, testRepo.Save(ctx, first))
	require.NoError(t, finish(ctx, first.ID))

	require.NoError(t, testRepo.Save(ctx, second))
	got, err := testRepo.Get(ctx, second.ID)
	require.NoError(t, err)
	assert.Equal(t, trip.StatusActive, got.Status)
}

func TestFinishFlowInTransaction(t *testing.T) {
	ctx := testCtx(t)
	tr := newTrip(t, uuid.New())
	cleanup(t, tr.ID)

	require.NoError(t, testTx.Do(ctx, func(ctx context.Context) error {
		from := (*trip.Status)(nil)
		if err := testRepo.Save(ctx, tr); err != nil {
			return err
		}
		return testRepo.AddStatusHistory(ctx, tr.ID, from, trip.StatusActive, "created")
	}))

	before := time.Now()
	require.NoError(t, finish(ctx, tr.ID))

	got, err := testRepo.Get(ctx, tr.ID)
	require.NoError(t, err)
	assert.Equal(t, trip.StatusCompleted, got.Status)
	require.NotNil(t, got.FinishedAt)
	assert.WithinDuration(t, before, *got.FinishedAt, 10*time.Second)
	assert.Equal(t, time.UTC, got.FinishedAt.Location())

	// В журнале: создание (from NULL) и завершение
	rows, err := testPool.Query(ctx,
		`SELECT from_status, to_status FROM trip_status_history WHERE trip_id = $1 ORDER BY id`, tr.ID)
	require.NoError(t, err)
	defer rows.Close()

	type entry struct {
		from *string
		to   string
	}
	var entries []entry
	for rows.Next() {
		var e entry
		require.NoError(t, rows.Scan(&e.from, &e.to))
		entries = append(entries, e)
	}
	require.NoError(t, rows.Err())

	require.Len(t, entries, 2)
	assert.Nil(t, entries[0].from)
	assert.Equal(t, "active", entries[0].to)
	require.NotNil(t, entries[1].from)
	assert.Equal(t, "active", *entries[1].from)
	assert.Equal(t, "completed", entries[1].to)
}

func TestSaveFinishedOnCompletedTripReturnsTripCompleted(t *testing.T) {
	ctx := testCtx(t)
	tr := newTrip(t, uuid.New())
	cleanup(t, tr.ID)

	require.NoError(t, testRepo.Save(ctx, tr))
	require.NoError(t, finish(ctx, tr.ID))

	// Домен ещё считает поездку активной, а в бд она уже завершена
	require.NoError(t, tr.Finish(time.Now()))
	err := testRepo.SaveFinished(ctx, tr)
	require.ErrorIs(t, err, trip.ErrTripCompleted)
}

func TestCreateRollsBackBothInsertsOnHistoryFailure(t *testing.T) {
	ctx := testCtx(t)
	tr := newTrip(t, uuid.New())
	cleanup(t, tr.ID)

	err := testTx.Do(ctx, func(ctx context.Context) error {
		if err := testRepo.Save(ctx, tr); err != nil {
			return err
		}
		// Невалидный статус нарушает CHECK по to_status
		return testRepo.AddStatusHistory(ctx, tr.ID, nil, trip.Status("bogus"), "created")
	})
	require.Error(t, err)

	_, err = testRepo.Get(ctx, tr.ID)
	require.ErrorIs(t, err, trip.ErrTripNotFound)
	assert.Equal(t, 0, countTrips(ctx, t, tr.ID))
	assert.Equal(t, 0, countHistory(ctx, t, tr.ID))
}

func TestCallsOutsideTransactionUsePool(t *testing.T) {
	ctx := testCtx(t)
	tr := newTrip(t, uuid.New())
	cleanup(t, tr.ID)

	require.NoError(t, testRepo.Save(ctx, tr))
	require.NoError(t, testRepo.AddStatusHistory(ctx, tr.ID, nil, trip.StatusActive, "created"))

	got, err := testRepo.Get(ctx, tr.ID)
	require.NoError(t, err)
	assert.Equal(t, tr.ID, got.ID)
	assert.Equal(t, 1, countHistory(ctx, t, tr.ID))
}

func TestConcurrentFinishExactlyOneSucceeds(t *testing.T) {
	ctx := testCtx(t)
	tr := newTrip(t, uuid.New())
	cleanup(t, tr.ID)
	require.NoError(t, testRepo.Save(ctx, tr))

	const workers = 2
	var (
		wg    sync.WaitGroup
		start = make(chan struct{})
		errs  = make([]error, workers)
	)
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs[i] = finish(ctx, tr.ID)
		}()
	}
	close(start)
	wg.Wait()

	var ok, completed int
	for _, err := range errs {
		switch {
		case err == nil:
			ok++
		case assert.ErrorIs(t, err, trip.ErrTripCompleted):
			completed++
		}
	}
	assert.Equal(t, 1, ok)
	assert.Equal(t, workers-1, completed)
	assert.Equal(t, 1, countHistory(ctx, t, tr.ID))
}

// CountActive считает только активные поездки (gauge tripgo.trips.active).
// Тесты пакета идут последовательно, поэтому сравниваем с замером до вставки
func TestCountActiveCountsOnlyActiveTrips(t *testing.T) {
	ctx := testCtx(t)

	before, err := testRepo.CountActive(ctx)
	require.NoError(t, err)

	active := newTrip(t, uuid.New())
	finished := newTrip(t, uuid.New())
	cleanup(t, active.ID, finished.ID)

	require.NoError(t, testRepo.Save(ctx, active))
	require.NoError(t, testRepo.Save(ctx, finished))
	require.NoError(t, finished.Finish(time.Now()))
	require.NoError(t, testRepo.SaveFinished(ctx, finished))

	after, err := testRepo.CountActive(ctx)
	require.NoError(t, err)
	assert.Equal(t, before+1, after)
}

func newTripStartedAt(t *testing.T, driverID uuid.UUID, startedAt time.Time) trip.Trip {
	t.Helper()
	tr, err := trip.New(uuid.New(), trip.Params{
		UserID:   uuid.New(),
		DriverID: driverID,
		Start:    trip.Point{Latitude: 55.751244, Longitude: 37.618423},
		End:      trip.Point{Latitude: 59.9342802, Longitude: 30.3350986},
		Price:    12345,
	}, startedAt)
	require.NoError(t, err)
	return tr
}

func TestSavePositionUpdatesLastPositionAtWithoutGoingBackwards(t *testing.T) {
	ctx := testCtx(t)
	tr := newTrip(t, uuid.New())
	cleanup(t, tr.ID)
	require.NoError(t, testRepo.Save(ctx, tr))

	empty, err := testRepo.ListPositions(ctx, tr.ID)
	require.NoError(t, err)
	assert.NotNil(t, empty)
	assert.Empty(t, empty)

	base := time.Now().UTC().Truncate(time.Microsecond)
	t2 := base.Add(-2 * time.Minute)
	t1 := base.Add(-3 * time.Minute)
	t3 := base.Add(-1 * time.Minute)

	p2, err := testRepo.SavePosition(ctx, trip.Position{
		TripID:      tr.ID,
		Coordinates: trip.Point{Latitude: 55.75, Longitude: 37.61},
		RecordedAt:  t2,
	})
	require.NoError(t, err)
	assert.Positive(t, p2.ID)
	require.NoError(t, testRepo.UpdateLastPositionAt(ctx, tr.ID, t2))

	got, err := testRepo.Get(ctx, tr.ID)
	require.NoError(t, err)
	require.NotNil(t, got.LastPositionAt)
	assert.Equal(t, time.UTC, got.LastPositionAt.Location())
	assert.True(t, t2.Equal(*got.LastPositionAt))

	// Более старая офлайн-координата не должна откатывать last_position_at
	p1, err := testRepo.SavePosition(ctx, trip.Position{
		TripID:      tr.ID,
		Coordinates: trip.Point{Latitude: 55.74, Longitude: 37.60},
		RecordedAt:  t1,
	})
	require.NoError(t, err)
	require.NoError(t, testRepo.UpdateLastPositionAt(ctx, tr.ID, t1))

	got, err = testRepo.Get(ctx, tr.ID)
	require.NoError(t, err)
	require.NotNil(t, got.LastPositionAt)
	assert.True(t, t2.Equal(*got.LastPositionAt))

	// Вторая точка с тем же recorded_at = t2 должна идти после p2 по id ASC
	p2Dup, err := testRepo.SavePosition(ctx, trip.Position{
		TripID:      tr.ID,
		Coordinates: trip.Point{Latitude: 55.755, Longitude: 37.615},
		RecordedAt:  t2,
	})
	require.NoError(t, err)
	require.NoError(t, testRepo.UpdateLastPositionAt(ctx, tr.ID, t2))

	// Более свежая координата обновляет last_position_at до t3
	p3, err := testRepo.SavePosition(ctx, trip.Position{
		TripID:      tr.ID,
		Coordinates: trip.Point{Latitude: 55.76, Longitude: 37.62},
		RecordedAt:  t3,
	})
	require.NoError(t, err)
	require.NoError(t, testRepo.UpdateLastPositionAt(ctx, tr.ID, t3))

	got, err = testRepo.Get(ctx, tr.ID)
	require.NoError(t, err)
	require.NotNil(t, got.LastPositionAt)
	assert.True(t, t3.Equal(*got.LastPositionAt))

	positions, err := testRepo.ListPositions(ctx, tr.ID)
	require.NoError(t, err)
	require.Len(t, positions, 4)

	want := []trip.Position{p1, p2, p2Dup, p3}
	for i := range want {
		assert.Equal(t, want[i].ID, positions[i].ID)
		assert.Equal(t, tr.ID, positions[i].TripID)
		assert.Equal(t, want[i].Coordinates, positions[i].Coordinates)
		assert.Equal(t, time.UTC, positions[i].RecordedAt.Location())
		assert.True(t, want[i].RecordedAt.Equal(positions[i].RecordedAt))
	}
}

func TestSavePositionRollsBackTransactionOnError(t *testing.T) {
	ctx := testCtx(t)
	tr := newTrip(t, uuid.New())
	cleanup(t, tr.ID)
	require.NoError(t, testRepo.Save(ctx, tr))

	recordedAt := time.Now().UTC().Truncate(time.Microsecond)
	err := testTx.Do(ctx, func(ctx context.Context) error {
		if _, err := testRepo.SavePosition(ctx, trip.Position{
			TripID:      tr.ID,
			Coordinates: trip.Point{Latitude: 55.75, Longitude: 37.61},
			RecordedAt:  recordedAt,
		}); err != nil {
			return err
		}
		if err := testRepo.UpdateLastPositionAt(ctx, tr.ID, recordedAt); err != nil {
			return err
		}
		return errors.New("rollback")
	})
	require.Error(t, err)

	positions, err := testRepo.ListPositions(ctx, tr.ID)
	require.NoError(t, err)
	assert.Empty(t, positions)

	got, err := testRepo.Get(ctx, tr.ID)
	require.NoError(t, err)
	assert.Nil(t, got.LastPositionAt)
}

func TestFindStaleActiveFiltersAndOrdersByOldest(t *testing.T) {
	ctx := testCtx(t)
	now := time.Now().UTC().Truncate(time.Microsecond)

	staleWithPos := newTripStartedAt(t, uuid.New(), now.Add(-25*time.Minute))
	staleWithoutPos := newTripStartedAt(t, uuid.New(), now.Add(-10*time.Minute))
	freshActive := newTripStartedAt(t, uuid.New(), now.Add(-15*time.Minute))
	staleCompleted := newTripStartedAt(t, uuid.New(), now.Add(-40*time.Minute))

	cleanup(t, staleWithPos.ID, staleWithoutPos.ID, freshActive.ID, staleCompleted.ID)

	for _, tr := range []trip.Trip{staleWithPos, staleWithoutPos, freshActive, staleCompleted} {
		require.NoError(t, testRepo.Save(ctx, tr))
	}

	require.NoError(t, testRepo.UpdateLastPositionAt(ctx, staleWithPos.ID, now.Add(-20*time.Minute)))
	require.NoError(t, testRepo.UpdateLastPositionAt(ctx, freshActive.ID, now.Add(-5*time.Second)))
	require.NoError(t, testRepo.UpdateLastPositionAt(ctx, staleCompleted.ID, now.Add(-30*time.Minute)))
	require.NoError(t, finish(ctx, staleCompleted.ID))

	got, err := testRepo.FindStaleActive(ctx, time.Minute)
	require.NoError(t, err)

	want := []trip.StaleTrip{
		{ID: staleWithPos.ID, DriverID: staleWithPos.DriverID},
		{ID: staleWithoutPos.ID, DriverID: staleWithoutPos.DriverID},
	}
	assert.Equal(t, want, got)
}

func TestFindStaleActiveUsesIndex(t *testing.T) {
	ctx := testCtx(t)

	var planLines []string
	err := testTx.Do(ctx, func(ctx context.Context) error {
		exec := testTx.Executor(ctx)
		if _, err := exec.Exec(ctx, `SET LOCAL enable_seqscan = off`); err != nil {
			return err
		}

		rows, err := exec.Query(ctx, `
			EXPLAIN
			SELECT id, driver_id
			FROM trips
			WHERE status = 'active'
			  AND COALESCE(last_position_at, started_at) < now() - ($1 * interval '1 microsecond')
			ORDER BY COALESCE(last_position_at, started_at) ASC`,
			time.Minute.Microseconds(),
		)
		if err != nil {
			return err
		}
		defer rows.Close()

		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				return err
			}
			planLines = append(planLines, line)
		}
		return rows.Err()
	})
	require.NoError(t, err)

	plan := strings.Join(planLines, "\n")
	assert.Contains(t, plan, "Index Scan")
	assert.Contains(t, plan, "trips_active_stale_idx")
}

// savedTrip сохраняет поездку: processed_commands ссылается на trips по FK.
// Строки команд уходят каскадом вместе с поездкой
func savedTrip(ctx context.Context, t *testing.T) trip.Trip {
	t.Helper()
	tr := newTrip(t, uuid.New())
	cleanup(t, tr.ID)
	require.NoError(t, testRepo.Save(ctx, tr))
	return tr
}

func TestMarkCommandProcessedFirstInsertSecondIgnored(t *testing.T) {
	ctx := testCtx(t)
	tr := savedTrip(ctx, t)
	commandID := uuid.New()

	inserted, err := testRepo.MarkCommandProcessed(ctx, commandID, tr.ID)
	require.NoError(t, err)
	assert.True(t, inserted)

	// Повтор: ON CONFLICT DO NOTHING, ошибки 23505 нет
	inserted, err = testRepo.MarkCommandProcessed(ctx, commandID, tr.ID)
	require.NoError(t, err)
	assert.False(t, inserted)
}

func TestIsCommandProcessedFalseThenTrue(t *testing.T) {
	ctx := testCtx(t)
	tr := savedTrip(ctx, t)
	commandID := uuid.New()

	processed, err := testRepo.IsCommandProcessed(ctx, commandID)
	require.NoError(t, err)
	assert.False(t, processed)

	_, err = testRepo.MarkCommandProcessed(ctx, commandID, tr.ID)
	require.NoError(t, err)

	processed, err = testRepo.IsCommandProcessed(ctx, commandID)
	require.NoError(t, err)
	assert.True(t, processed)
}

func TestMarkCommandProcessedRollsBackWithTransaction(t *testing.T) {
	ctx := testCtx(t)
	tr := savedTrip(ctx, t)
	commandID := uuid.New()
	errBoom := errors.New("boom")

	err := testTx.Do(ctx, func(ctx context.Context) error {
		inserted, err := testRepo.MarkCommandProcessed(ctx, commandID, tr.ID)
		require.NoError(t, err)
		require.True(t, inserted)

		// Внутри транзакции запись уже видна
		processed, err := testRepo.IsCommandProcessed(ctx, commandID)
		require.NoError(t, err)
		require.True(t, processed)
		return errBoom
	})
	require.ErrorIs(t, err, errBoom)

	processed, err := testRepo.IsCommandProcessed(ctx, commandID)
	require.NoError(t, err)
	assert.False(t, processed)
}
