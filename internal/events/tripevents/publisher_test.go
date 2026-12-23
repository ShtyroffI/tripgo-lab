package tripevents_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
	"github.com/ShtyroffI/tripgo-lab/internal/events/tripevents"
	"github.com/ShtyroffI/tripgo-lab/internal/infra/kafka"
)

const topic = "trip.events.v1"

func finishedTrip() trip.Trip {
	started := time.Date(2026, 8, 24, 12, 0, 0, 0, time.UTC)
	// Время завершения в нестандартной зоне: в событии должен быть UTC
	finished := time.Date(2026, 8, 24, 15, 18, 0, 0, time.FixedZone("MSK", 3*3600))
	return trip.Trip{
		ID:         uuid.New(),
		UserID:     uuid.New(),
		DriverID:   uuid.New(),
		Price:      1450,
		Status:     trip.StatusCompleted,
		StartedAt:  started,
		FinishedAt: &finished,
	}
}

func headerMap(hs []kafka.Header) map[string]string {
	m := make(map[string]string, len(hs))
	for _, h := range hs {
		m[h.Key] = h.Value
	}
	return m
}

func TestPublisher_PublishTripCompleted_BuildsMessage(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	prod := NewMockproducer(ctrl)
	m := NewMockmetrics(ctrl)
	tr := finishedTrip()

	prod.EXPECT().Publish(gomock.Any(), topic, gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ string, key []byte, headers []kafka.Header, value []byte) error {
			// Ключ: trip_id
			assert.Equal(t, tr.ID.String(), string(key))

			// Заголовки по контракту
			h := headerMap(headers)
			assert.Equal(t, "trip.completed", h["event_type"])
			assert.Equal(t, "application/json", h["content-type"])
			_, err := uuid.Parse(h["event_id"])
			require.NoError(t, err)

			// Тело: поля по contracts/events/README.md
			var body map[string]any
			require.NoError(t, json.Unmarshal(value, &body))
			assert.Equal(t, h["event_id"], body["event_id"])
			assert.Equal(t, "trip.completed", body["event_type"])
			assert.Equal(t, tr.ID.String(), body["trip_id"])
			assert.Equal(t, tr.UserID.String(), body["user_id"])
			assert.Equal(t, tr.DriverID.String(), body["driver_id"])
			assert.InDelta(t, 1450, body["price"], 0)
			assert.Equal(t, "2026-08-24T12:00:00Z", body["started_at"])
			assert.Equal(t, "2026-08-24T12:18:00Z", body["finished_at"])
			occurred, err := time.Parse(time.RFC3339, body["occurred_at"].(string))
			require.NoError(t, err)
			assert.Equal(t, time.UTC, occurred.Location())
			assert.Len(t, body, 9)
			return nil
		},
	).Times(1)
	m.EXPECT().EventPublished(gomock.Any(), "trip.completed", "ok").Times(1)

	p := tripevents.NewPublisher(prod, m, topic)

	require.NoError(t, p.PublishTripCompleted(t.Context(), tr))
}

func TestPublisher_PublishTripCompleted_UniqueEventID(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	prod := NewMockproducer(ctrl)
	m := NewMockmetrics(ctrl)
	var ids []string
	prod.EXPECT().Publish(gomock.Any(), topic, gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, _ string, _ []byte, headers []kafka.Header, _ []byte) error {
			ids = append(ids, headerMap(headers)["event_id"])
			return nil
		},
	).Times(2)
	m.EXPECT().EventPublished(gomock.Any(), gomock.Any(), gomock.Any()).Times(2)
	p := tripevents.NewPublisher(prod, m, topic)
	tr := finishedTrip()

	require.NoError(t, p.PublishTripCompleted(t.Context(), tr))
	require.NoError(t, p.PublishTripCompleted(t.Context(), tr))

	require.Len(t, ids, 2)
	assert.NotEqual(t, ids[0], ids[1])
}

func TestPublisher_PublishTripCompleted_ProducerError(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	prod := NewMockproducer(ctrl)
	m := NewMockmetrics(ctrl)
	brokerErr := errors.New("broker down")
	prod.EXPECT().Publish(gomock.Any(), topic, gomock.Any(), gomock.Any(), gomock.Any()).Return(brokerErr)
	// Потерянное событие видно в метрике
	m.EXPECT().EventPublished(gomock.Any(), "trip.completed", "error").Times(1)
	p := tripevents.NewPublisher(prod, m, topic)

	err := p.PublishTripCompleted(t.Context(), finishedTrip())

	require.ErrorIs(t, err, brokerErr)
}

func TestPublisher_PublishTripCompleted_NotFinishedTrip(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	prod := NewMockproducer(ctrl) // Publish не ожидается
	m := NewMockmetrics(ctrl)
	m.EXPECT().EventPublished(gomock.Any(), "trip.completed", "error").Times(1)
	p := tripevents.NewPublisher(prod, m, topic)
	tr := finishedTrip()
	tr.FinishedAt = nil

	err := p.PublishTripCompleted(t.Context(), tr)

	require.Error(t, err)
}
