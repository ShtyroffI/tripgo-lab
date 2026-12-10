// Package tripevents: события поездок для брокера. Превращает доменную
// поездку в JSON по contracts/events/README.md и отдаёт его producer
package tripevents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
	"github.com/ShtyroffI/tripgo-lab/internal/infra/kafka"
)

const (
	// EventTypeTripCompleted: значение заголовка и поля event_type
	EventTypeTripCompleted = "trip.completed"
	// ContentType: формат тела сообщения
	ContentType = "application/json"

	resultOK    = "ok"
	resultError = "error"
)

// Publisher публикует события поездок в один топик
type Publisher struct {
	producer producer
	metrics  metrics
	topic    string
	now      func() time.Time
	newID    func() uuid.UUID
}

// NewPublisher создаёт издателя событий в топик topic
func NewPublisher(p producer, m metrics, topic string) *Publisher {
	return &Publisher{
		producer: p,
		metrics:  m,
		topic:    topic,
		now:      time.Now,
		newID:    uuid.New,
	}
}

// PublishTripCompleted отправляет trip.completed и считает результат в
// tripgo.events.published. Ошибка означает, что событие потеряно: решает, что
// с ней делать, вызывающий (usecase не откатывает завершённую поездку)
func (p *Publisher) PublishTripCompleted(ctx context.Context, t trip.Trip) error {
	msg, err := buildTripCompleted(t, p.newID(), p.now())
	if err == nil {
		err = p.producer.Publish(ctx, p.topic, msg.key, msg.headers, msg.value)
	}

	result := resultOK
	if err != nil {
		result = resultError
	}
	p.metrics.EventPublished(ctx, EventTypeTripCompleted, result)

	if err != nil {
		return fmt.Errorf("publish %s: %w", EventTypeTripCompleted, err)
	}
	return nil
}

// message: готовое к отправке сообщение
type message struct {
	key     []byte
	headers []kafka.Header
	value   []byte
}

// tripCompletedBody: тело события, поля по contracts/events/README.md
type tripCompletedBody struct {
	EventID    string `json:"event_id"`
	EventType  string `json:"event_type"`
	TripID     string `json:"trip_id"`
	UserID     string `json:"user_id"`
	DriverID   string `json:"driver_id"`
	Price      int64  `json:"price"`
	StartedAt  string `json:"started_at"`
	FinishedAt string `json:"finished_at"`
	OccurredAt string `json:"occurred_at"`
}

// buildTripCompleted чистая функция: ключ trip_id, заголовки event_type,
// event_id, content-type и тело JSON. Время в RFC 3339, UTC
func buildTripCompleted(t trip.Trip, eventID uuid.UUID, occurredAt time.Time) (message, error) {
	if t.FinishedAt == nil {
		return message{}, errors.New("trip has no finished_at")
	}

	value, err := json.Marshal(tripCompletedBody{
		EventID:    eventID.String(),
		EventType:  EventTypeTripCompleted,
		TripID:     t.ID.String(),
		UserID:     t.UserID.String(),
		DriverID:   t.DriverID.String(),
		Price:      t.Price,
		StartedAt:  formatTime(t.StartedAt),
		FinishedAt: formatTime(*t.FinishedAt),
		OccurredAt: formatTime(occurredAt),
	})
	if err != nil {
		return message{}, fmt.Errorf("marshal event: %w", err)
	}

	return message{
		key: []byte(t.ID.String()),
		headers: []kafka.Header{
			{Key: "event_type", Value: EventTypeTripCompleted},
			{Key: "event_id", Value: eventID.String()},
			{Key: "content-type", Value: ContentType},
		},
		value: value,
	}, nil
}

func formatTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339)
}
