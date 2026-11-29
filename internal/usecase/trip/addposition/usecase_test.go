package addposition_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
	"github.com/ShtyroffI/tripgo-lab/internal/model"
	"github.com/ShtyroffI/tripgo-lab/internal/usecase/trip/addposition"
)

// runTx выполняет замыкание сразу, чтобы тело транзакции действительно сработало
func runTx(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) }

func validInput() model.AddPositionInput {
	return model.AddPositionInput{
		Coordinates: trip.Point{Latitude: 59.9343, Longitude: 30.3351},
		RecordedAt:  time.Now().UTC(),
	}
}

func activeTrip(id uuid.UUID) trip.Trip {
	return trip.Trip{
		ID:        id,
		UserID:    uuid.New(),
		DriverID:  uuid.New(),
		Price:     500,
		Status:    trip.StatusActive,
		StartedAt: time.Now().UTC(),
	}
}

func newUsecase(t *testing.T) (
	*addposition.Usecase,
	*MocktripRepository,
	*MocktxManager,
	*MockpositionRequestCanceller,
	*Mockmetrics,
) {
	t.Helper()
	ctrl := gomock.NewController(t)
	repo := NewMocktripRepository(ctrl)
	tx := NewMocktxManager(ctrl)
	canceller := NewMockpositionRequestCanceller(ctrl)
	m := NewMockmetrics(ctrl)
	uc := addposition.New(repo, tx, canceller, m, slog.New(slog.DiscardHandler))
	return uc, repo, tx, canceller, m
}

func TestUsecase_Add_Success(t *testing.T) {
	t.Parallel()

	uc, repo, tx, canceller, metrics := newUsecase(t)
	tripID := uuid.New()
	in := validInput()
	tr := activeTrip(tripID)

	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(runTx)
	repo.EXPECT().GetForUpdate(gomock.Any(), tripID).Return(tr, nil)
	repo.EXPECT().SavePosition(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, p trip.Position) (trip.Position, error) {
			assert.Equal(t, tripID, p.TripID)
			assert.Equal(t, in.Coordinates, p.Coordinates)
			assert.Equal(t, time.UTC, p.RecordedAt.Location())
			p.ID = 42
			return p, nil
		},
	)
	repo.EXPECT().UpdateLastPositionAt(gomock.Any(), tripID, in.RecordedAt).Return(nil)
	canceller.EXPECT().Cancel(tripID).Times(1)
	metrics.EXPECT().PositionSaved(gomock.Any()).Times(1)

	got, err := uc.Add(t.Context(), tripID, in)

	require.NoError(t, err)
	assert.Equal(t, int64(42), got.ID)
	assert.Equal(t, tripID, got.TripID)
	assert.Equal(t, in.Coordinates, got.Coordinates)
	assert.True(t, in.RecordedAt.Equal(got.RecordedAt))
}

func TestUsecase_Add_InvalidInput(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		tripID uuid.UUID
		patch  func(in *model.AddPositionInput)
		field  string
	}{
		{"nil trip_id", uuid.Nil, func(_ *model.AddPositionInput) {}, "trip_id"},
		{"latitude out of range", uuid.New(), func(in *model.AddPositionInput) { in.Coordinates.Latitude = 91 }, "coordinates.latitude"},
		{"zero recorded_at", uuid.New(), func(in *model.AddPositionInput) { in.RecordedAt = time.Time{} }, "recorded_at"},
		{"future recorded_at", uuid.New(), func(in *model.AddPositionInput) { in.RecordedAt = time.Now().Add(2 * time.Minute) }, "recorded_at"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Моки без EXPECT: до tx.Do и репозитория доходить не должно
			uc, _, _, _, _ := newUsecase(t)
			in := validInput()
			tt.patch(&in)

			_, err := uc.Add(t.Context(), tt.tripID, in)

			var vErr *trip.ValidationError
			require.ErrorAs(t, err, &vErr)
			assert.Equal(t, tt.field, vErr.Field)
		})
	}
}

func TestUsecase_Add_TripNotFound(t *testing.T) {
	t.Parallel()

	uc, repo, tx, _, _ := newUsecase(t)
	tripID := uuid.New()
	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(runTx)
	repo.EXPECT().GetForUpdate(gomock.Any(), tripID).Return(trip.Trip{}, trip.ErrTripNotFound)

	_, err := uc.Add(t.Context(), tripID, validInput())

	require.ErrorIs(t, err, trip.ErrTripNotFound)
}

func TestUsecase_Add_TripCompleted(t *testing.T) {
	t.Parallel()

	uc, repo, tx, _, _ := newUsecase(t)
	tripID := uuid.New()
	tr := activeTrip(tripID)
	tr.Status = trip.StatusCompleted

	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(runTx)
	repo.EXPECT().GetForUpdate(gomock.Any(), tripID).Return(tr, nil)
	// SavePosition, Cancel и PositionSaved не ожидаются

	_, err := uc.Add(t.Context(), tripID, validInput())

	require.ErrorIs(t, err, trip.ErrTripCompleted)
}

func TestUsecase_Add_RepositoryError(t *testing.T) {
	t.Parallel()

	dbErr := errors.New("db down")

	tests := []struct {
		name  string
		setup func(repo *MocktripRepository, tr trip.Trip)
	}{
		{"get for update fails", func(repo *MocktripRepository, tr trip.Trip) {
			repo.EXPECT().GetForUpdate(gomock.Any(), tr.ID).Return(trip.Trip{}, dbErr)
		}},
		{"save position fails", func(repo *MocktripRepository, tr trip.Trip) {
			repo.EXPECT().GetForUpdate(gomock.Any(), tr.ID).Return(tr, nil)
			repo.EXPECT().SavePosition(gomock.Any(), gomock.Any()).Return(trip.Position{}, dbErr)
		}},
		{"update last_position_at fails", func(repo *MocktripRepository, tr trip.Trip) {
			repo.EXPECT().GetForUpdate(gomock.Any(), tr.ID).Return(tr, nil)
			repo.EXPECT().SavePosition(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, p trip.Position) (trip.Position, error) {
					p.ID = 1
					return p, nil
				},
			)
			repo.EXPECT().UpdateLastPositionAt(gomock.Any(), tr.ID, gomock.Any()).Return(dbErr)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Моки canceller и metrics без EXPECT: при ошибке вызываться не должны
			uc, repo, tx, _, _ := newUsecase(t)
			tr := activeTrip(uuid.New())
			tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(runTx)
			tt.setup(repo, tr)

			_, err := uc.Add(t.Context(), tr.ID, validInput())

			require.ErrorIs(t, err, dbErr)
			require.NotErrorIs(t, err, trip.ErrTripNotFound)
			require.NotErrorIs(t, err, trip.ErrTripCompleted)
		})
	}
}
