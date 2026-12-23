package telemetry

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// EventMetrics: метрики событий, которые сервис публикует в брокер
type EventMetrics struct {
	published metric.Int64Counter
}

// NewEventMetrics регистрирует счётчик tripgo.events.published
func NewEventMetrics(mp metric.MeterProvider) (*EventMetrics, error) {
	published, err := mp.Meter(meterName).Int64Counter("tripgo.events.published",
		metric.WithDescription("Опубликованные события; result=error означает, что событие потеряно"),
		metric.WithUnit("{event}"))
	if err != nil {
		return nil, fmt.Errorf("create tripgo.events.published: %w", err)
	}
	return &EventMetrics{published: published}, nil
}

// EventPublished считает попытку публикации: result это ok или error
func (m *EventMetrics) EventPublished(ctx context.Context, eventType, result string) {
	m.published.Add(ctx, 1, metric.WithAttributes(
		attribute.String("event_type", eventType),
		attribute.String("result", result),
	))
}
