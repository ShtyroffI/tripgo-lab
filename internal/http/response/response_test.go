package response_test

import (
	"encoding/json"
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

func TestPosition(t *testing.T) {
	moscow := time.FixedZone("MSK", 3*60*60)
	recordedAt := time.Date(2026, 9, 1, 13, 5, 0, 0, moscow)
	tripID := uuid.New()

	got := response.Position(trip.Position{
		ID:          7,
		TripID:      tripID,
		Coordinates: trip.Point{Latitude: 59.9343, Longitude: 30.3351},
		RecordedAt:  recordedAt,
	})

	assert.Equal(t, int64(7), got.Id)
	assert.Equal(t, tripID, got.TripId)
	assert.Equal(t, 59.9343, got.Coordinates.Latitude)
	assert.Equal(t, 30.3351, got.Coordinates.Longitude)
	assert.Equal(t, time.UTC, got.RecordedAt.Location())
	assert.True(t, recordedAt.Equal(got.RecordedAt))
}

func TestPositions(t *testing.T) {
	empty := response.Positions(nil)
	require.NotNil(t, empty.Positions)
	assert.Empty(t, empty.Positions)
	raw, err := json.Marshal(empty)
	require.NoError(t, err)
	assert.JSONEq(t, `{"positions":[]}`, string(raw))

	moscow := time.FixedZone("MSK", 3*60*60)
	t1 := time.Date(2026, 9, 1, 13, 5, 0, 0, moscow)
	t2 := t1.Add(time.Minute)
	tripID := uuid.New()

	got := response.Positions([]trip.Position{
		{ID: 1, TripID: tripID, Coordinates: trip.Point{Latitude: 59.93, Longitude: 30.31}, RecordedAt: t1},
		{ID: 2, TripID: tripID, Coordinates: trip.Point{Latitude: 59.94, Longitude: 30.32}, RecordedAt: t2},
	})

	require.Len(t, got.Positions, 2)
	assert.Equal(t, int64(1), got.Positions[0].Id)
	assert.Equal(t, time.UTC, got.Positions[0].RecordedAt.Location())
	assert.Equal(t, int64(2), got.Positions[1].Id)
	assert.True(t, t2.Equal(got.Positions[1].RecordedAt))
}
