package response_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
	"github.com/ShtyroffI/tripgo-lab/internal/http/response"
)

func TestTrip(t *testing.T) {
	moscow := time.FixedZone("MSK", 3*60*60)
	startedAt := time.Date(2026, 8, 24, 15, 0, 0, 0, moscow)
	finishedAt := startedAt.Add(20 * time.Minute)
	lastPosAt := startedAt.Add(15 * time.Minute)

	got := response.Trip(trip.Trip{
		ID:             uuid.New(),
		UserID:         uuid.New(),
		DriverID:       uuid.New(),
		Start:          trip.Point{Latitude: 59.9398, Longitude: 30.3146},
		End:            trip.Point{Latitude: 59.9290, Longitude: 30.3626},
		Price:          1450,
		Status:         trip.StatusCompleted,
		StartedAt:      startedAt,
		FinishedAt:     &finishedAt,
		LastPositionAt: &lastPosAt,
	})

	assert.Equal(t, time.UTC, got.StartedAt.Location())
	assert.True(t, startedAt.Equal(got.StartedAt))

	require.NotNil(t, got.FinishedAt)
	assert.Equal(t, time.UTC, got.FinishedAt.Location())
	assert.True(t, finishedAt.Equal(*got.FinishedAt))

	require.NotNil(t, got.LastPositionAt)
	assert.Equal(t, time.UTC, got.LastPositionAt.Location())
	assert.True(t, lastPosAt.Equal(*got.LastPositionAt))

	nilTimes := response.Trip(trip.Trip{StartedAt: startedAt})
	assert.Nil(t, nilTimes.FinishedAt)
	assert.Nil(t, nilTimes.LastPositionAt)
}
