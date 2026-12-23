//go:build integration

package e2e_test

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metricnoop "go.opentelemetry.io/otel/metric/noop"

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
	"github.com/ShtyroffI/tripgo-lab/internal/infra/telemetry"
	"github.com/ShtyroffI/tripgo-lab/internal/model"
	triprepo "github.com/ShtyroffI/tripgo-lab/internal/repository/trip"
	"github.com/ShtyroffI/tripgo-lab/internal/usecase/trip/create"
)

// racingRepo делает гонку детерминированной: первые две проверки inbox ждут
// друг друга, поэтому обе транзакции видят его пустым. Дальше решает Postgres
type racingRepo struct {
	*triprepo.Repository
	checks  atomic.Int32
	barrier sync.WaitGroup
}

func newRacingRepo() *racingRepo {
	r := &racingRepo{Repository: testRepo}
	r.barrier.Add(2)
	return r
}

func (r *racingRepo) IsCommandProcessed(ctx context.Context, commandID uuid.UUID) (bool, error) {
	found, err := r.Repository.IsCommandProcessed(ctx, commandID)
	if r.checks.Add(1) <= 2 {
		r.barrier.Done()
		r.barrier.Wait()
	}
	return found, err
}

// race одновременно создаёт поездки одному водителю по двум командам и
// возвращает ошибки
func race(t *testing.T, driverID uuid.UUID, commands [2]uuid.UUID) (succeeded int, failed []error) {
	t.Helper()

	metrics, err := telemetry.NewTripMetrics(metricnoop.NewMeterProvider(), testRepo)
	require.NoError(t, err)
	uc := create.New(newRacingRepo(), testTx, metrics, slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(func() {
		_, err := testPool.Exec(context.Background(), `DELETE FROM trips WHERE driver_id = $1`, driverID)
		assert.NoError(t, err)
	})

	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	in := model.CreateTripInput{
		UserID: uuid.New(), DriverID: driverID, Price: 1450,
		Start: trip.Point{Latitude: 59.9398, Longitude: 30.3146},
		End:   trip.Point{Latitude: 59.9290, Longitude: 30.3626},
	}
	results := make(chan error, len(commands))
	for _, id := range commands {
		go func() {
			_, err := uc.CreateFromCommand(ctx, id, in)
			results <- err
		}()
	}
	for range commands {
		if err := <-results; err != nil {
			failed = append(failed, err)
		} else {
			succeeded++
		}
	}
	return succeeded, failed
}

// Две одновременные доставки одной команды: одна создаёт поездку, вторая
// дубль, а не driver_busy (иначе штатный повтор уехал бы в DLQ)
func TestCreateFromCommand_ConcurrentSameCommand_IsDuplicate(t *testing.T) {
	driverID, commandID := uuid.New(), uuid.New()

	succeeded, failed := race(t, driverID, [2]uuid.UUID{commandID, commandID})

	assert.Equal(t, 1, succeeded)
	require.Len(t, failed, 1)
	require.ErrorIs(t, failed[0], trip.ErrDuplicateCommand)
	require.NotErrorIs(t, failed[0], trip.ErrDriverBusy)
	assert.Len(t, tripsOfDriver(t, driverID), 1)
}

// Разные команды одному водителю: вторая по-прежнему конфликт
func TestCreateFromCommand_ConcurrentDifferentCommands_IsDriverBusy(t *testing.T) {
	driverID := uuid.New()

	succeeded, failed := race(t, driverID, [2]uuid.UUID{uuid.New(), uuid.New()})

	assert.Equal(t, 1, succeeded)
	require.Len(t, failed, 1)
	require.ErrorIs(t, failed[0], trip.ErrDriverBusy)
	require.NotErrorIs(t, failed[0], trip.ErrDuplicateCommand)
	assert.Len(t, tripsOfDriver(t, driverID), 1)
}
