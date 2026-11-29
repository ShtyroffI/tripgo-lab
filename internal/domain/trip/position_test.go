package trip_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
)

func TestNewPosition(t *testing.T) {
	tripID := uuid.MustParse("5cb72c04-7650-45c9-a79b-bcdba0631e0c")
	moscow := time.FixedZone("MSK", 3*60*60)
	now := time.Date(2026, 8, 24, 15, 0, 0, 0, time.UTC)
	validPoint := trip.Point{Latitude: 59.9398, Longitude: 30.3146}

	t.Run("valid point in non-UTC timezone converts to UTC", func(t *testing.T) {
		recordedAt := time.Date(2026, 8, 24, 18, 0, 0, 0, moscow)

		got, err := trip.NewPosition(tripID, trip.PositionParams{
			Coordinates: validPoint,
			RecordedAt:  recordedAt,
		}, now)
		require.NoError(t, err)

		assert.Zero(t, got.ID)
		assert.Equal(t, tripID, got.TripID)
		assert.Equal(t, validPoint, got.Coordinates)
		assert.Equal(t, time.UTC, got.RecordedAt.Location())
		assert.True(t, recordedAt.Equal(got.RecordedAt))
	})

	tests := []struct {
		name       string
		tripID     uuid.UUID
		coords     trip.Point
		recordedAt time.Time
		wantField  string
	}{
		{
			name:       "point in the past is allowed",
			tripID:     tripID,
			coords:     validPoint,
			recordedAt: now.Add(-10 * time.Minute),
		},
		{
			name:       "59 seconds in future is allowed",
			tripID:     tripID,
			coords:     validPoint,
			recordedAt: now.Add(59 * time.Second),
		},
		{
			name:       "exactly 1 minute in future is allowed",
			tripID:     tripID,
			coords:     validPoint,
			recordedAt: now.Add(time.Minute),
		},
		{
			name:       "61 seconds in future is rejected",
			tripID:     tripID,
			coords:     validPoint,
			recordedAt: now.Add(61 * time.Second),
			wantField:  "recorded_at",
		},
		{
			name:       "zero recorded_at is rejected",
			tripID:     tripID,
			coords:     validPoint,
			recordedAt: time.Time{},
			wantField:  "recorded_at",
		},
		{
			name:       "empty trip_id is rejected",
			tripID:     uuid.Nil,
			coords:     validPoint,
			recordedAt: now,
			wantField:  "trip_id",
		},
		{
			name:       "latitude above 90 is rejected",
			tripID:     tripID,
			coords:     trip.Point{Latitude: 90.0001, Longitude: 30.3146},
			recordedAt: now,
			wantField:  "coordinates.latitude",
		},
		{
			name:       "latitude below -90 is rejected",
			tripID:     tripID,
			coords:     trip.Point{Latitude: -90.0001, Longitude: 30.3146},
			recordedAt: now,
			wantField:  "coordinates.latitude",
		},
		{
			name:       "longitude above 180 is rejected",
			tripID:     tripID,
			coords:     trip.Point{Latitude: 59.9398, Longitude: 180.0001},
			recordedAt: now,
			wantField:  "coordinates.longitude",
		},
		{
			name:       "longitude below -180 is rejected",
			tripID:     tripID,
			coords:     trip.Point{Latitude: 59.9398, Longitude: -180.0001},
			recordedAt: now,
			wantField:  "coordinates.longitude",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := trip.NewPosition(tt.tripID, trip.PositionParams{
				Coordinates: tt.coords,
				RecordedAt:  tt.recordedAt,
			}, now)

			if tt.wantField == "" {
				require.NoError(t, err)
				assert.Equal(t, time.UTC, got.RecordedAt.Location())
				assert.True(t, tt.recordedAt.Equal(got.RecordedAt))
				return
			}

			var vErr *trip.ValidationError
			require.ErrorAs(t, err, &vErr)
			assert.Equal(t, tt.wantField, vErr.Field)
			assert.NotEmpty(t, vErr.Reason)
			assert.Equal(t, trip.Position{}, got)
		})
	}
}

func TestCanRecordPosition(t *testing.T) {
	t.Run("active trip allows recording", func(t *testing.T) {
		tr := trip.Trip{Status: trip.StatusActive}
		assert.NoError(t, tr.CanRecordPosition())
	})

	t.Run("completed trip rejects recording", func(t *testing.T) {
		tr := trip.Trip{Status: trip.StatusCompleted}
		assert.ErrorIs(t, tr.CanRecordPosition(), trip.ErrTripCompleted)
	})
}
