//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package tripevents

import (
	"context"

	"github.com/ShtyroffI/tripgo-lab/internal/infra/kafka"
)

type (
	// producer: отправка одного сообщения в топик
	producer interface {
		Publish(ctx context.Context, topic string, key []byte, headers []kafka.Header, value []byte) error
	}

	// metrics: счётчик tripgo.events.published{event_type, result}
	metrics interface {
		EventPublished(ctx context.Context, eventType, result string)
	}
)
