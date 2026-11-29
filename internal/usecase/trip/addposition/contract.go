//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package addposition

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
)

// Интерфейсы объявляет потребитель: usecase формулирует, что ему нужно,
// а реализацию подставляет container
type (
	tripRepository interface {
		GetForUpdate(ctx context.Context, id uuid.UUID) (trip.Trip, error)
		SavePosition(ctx context.Context, p trip.Position) (trip.Position, error)
		UpdateLastPositionAt(ctx context.Context, tripID uuid.UUID, recordedAt time.Time) error
	}

	txManager interface {
		Do(ctx context.Context, fn func(ctx context.Context) error) error
	}

	positionRequestCanceller interface {
		Cancel(tripID uuid.UUID)
	}

	metrics interface {
		PositionSaved(ctx context.Context)
	}
)
