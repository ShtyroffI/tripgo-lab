package telemetry

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// CommandMetrics: метрики consumer'а команд
type CommandMetrics struct {
	consumed metric.Int64Counter
}

// NewCommandMetrics регистрирует счётчик tripgo.commands.consumed
func NewCommandMetrics(mp metric.MeterProvider) (*CommandMetrics, error) {
	consumed, err := mp.Meter(meterName).Int64Counter("tripgo.commands.consumed",
		metric.WithDescription("Обработанные команды из брокера по исходу"),
		metric.WithUnit("{command}"))
	if err != nil {
		return nil, fmt.Errorf("create tripgo.commands.consumed: %w", err)
	}
	return &CommandMetrics{consumed: consumed}, nil
}

// CommandConsumed считает команду, обработку которой довели до конца:
// result это ok, duplicate или dlq
func (m *CommandMetrics) CommandConsumed(ctx context.Context, result string) {
	m.consumed.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

// lagSource отдаёт суммарное отставание consumer-группы по топику. ok=false:
// значения нет (consumer остановлен), точку не пишем и ошибкой это не считаем
type lagSource interface {
	Lag(ctx context.Context) (lag int64, ok bool, err error)
}

// RegisterConsumerLag регистрирует gauge tripgo.consumer.lag. Значение
// снимается в момент сбора метрик запросом к брокеру (kadm), поэтому
// источник сам ограничивает время запроса
func RegisterConsumerLag(mp metric.MeterProvider, src lagSource) error {
	_, err := mp.Meter(meterName).Int64ObservableGauge("tripgo.consumer.lag",
		metric.WithDescription("Сообщения топика команд, ещё не обработанные consumer-группой"),
		metric.WithUnit("{message}"),
		metric.WithInt64Callback(func(ctx context.Context, o metric.Int64Observer) error {
			lag, ok, err := src.Lag(ctx)
			if err != nil {
				return fmt.Errorf("consumer lag: %w", err)
			}
			if ok {
				o.Observe(lag)
			}
			return nil
		}))
	if err != nil {
		return fmt.Errorf("create tripgo.consumer.lag: %w", err)
	}
	return nil
}
