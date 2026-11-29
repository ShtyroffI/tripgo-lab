package listpositions_test

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
	"github.com/ShtyroffI/tripgo-lab/internal/usecase/trip/listpositions"
)

func TestUsecase_List_Success(t *testing.T) {
	t.Parallel()

	tripID := uuid.New()
	now := time.Now().UTC()

	tests := []struct {
		name string
		want []trip.Position
	}{
		{"empty list", []trip.Position{}},
		{
			"non-empty list",
			[]trip.Position{
				{ID: 1, TripID: tripID, Coordinates: trip.Point{Latitude: 59.93, Longitude: 30.31}, RecordedAt: now},
				{ID: 2, TripID: tripID, Coordinates: trip.Point{Latitude: 59.94, Longitude: 30.32}, RecordedAt: now.Add(time.Minute)},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			repo := NewMocktripRepository(gomock.NewController(t))
			repo.EXPECT().Get(gomock.Any(), tripID).Return(trip.Trip{ID: tripID}, nil)
			repo.EXPECT().ListPositions(gomock.Any(), tripID).Return(tt.want, nil)

			got, err := listpositions.New(repo).List(t.Context(), tripID)

			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestUsecase_List_TripNotFound(t *testing.T) {
	t.Parallel()

	repo := NewMocktripRepository(gomock.NewController(t))
	tripID := uuid.New()
	// ListPositions не ожидается: если поездки нет, запрос координат делать не нужно
	repo.EXPECT().Get(gomock.Any(), tripID).Return(trip.Trip{}, trip.ErrTripNotFound)

	got, err := listpositions.New(repo).List(t.Context(), tripID)

	require.ErrorIs(t, err, trip.ErrTripNotFound)
	assert.Nil(t, got)
}

func TestUsecase_List_RepositoryError(t *testing.T) {
	t.Parallel()

	dbErr := errors.New("db down")

	tests := []struct {
		name  string
		setup func(repo *MocktripRepository, tripID uuid.UUID)
	}{
		{"get fails", func(repo *MocktripRepository, tripID uuid.UUID) {
			repo.EXPECT().Get(gomock.Any(), tripID).Return(trip.Trip{}, dbErr)
		}},
		{"list positions fails", func(repo *MocktripRepository, tripID uuid.UUID) {
			repo.EXPECT().Get(gomock.Any(), tripID).Return(trip.Trip{ID: tripID}, nil)
			repo.EXPECT().ListPositions(gomock.Any(), tripID).Return(nil, dbErr)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			repo := NewMocktripRepository(gomock.NewController(t))
			tripID := uuid.New()
			tt.setup(repo, tripID)

			got, err := listpositions.New(repo).List(t.Context(), tripID)

			require.ErrorIs(t, err, dbErr)
			require.NotErrorIs(t, err, trip.ErrTripNotFound)
			assert.Nil(t, got)
		})
	}
}
