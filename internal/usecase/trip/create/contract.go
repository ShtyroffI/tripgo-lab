//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package create

import (
	"context"

	"github.com/google/uuid"

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
)

// Интерфейсы объявляет потребитель: usecase формулирует, что ему нужно,
// а реализацию подставляет container
type (
	tripRepository interface {
		Save(ctx context.Context, t trip.Trip) error
		AddStatusHistory(ctx context.Context, tripID uuid.UUID, from *trip.Status, to trip.Status, reason string) error
		// Inbox команд из Kafka: идемпотентность создания по command_id
		IsCommandProcessed(ctx context.Context, commandID uuid.UUID) (bool, error)
		MarkCommandProcessed(ctx context.Context, commandID, tripID uuid.UUID) (inserted bool, err error)
	}

	txManager interface {
		Do(ctx context.Context, fn func(ctx context.Context) error) error
	}

	// metrics: бизнес-счётчик. Usecase не знает про OpenTelemetry, только
	// про то, что событие надо посчитать
	metrics interface {
		TripCreated(ctx context.Context)
	}
)
