//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package positions

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
)

// Ticker абстрагирует time.Ticker для детерминированного тестирования сканера
type Ticker interface {
	C() <-chan time.Time
	Stop()
}

// Интерфейсы объявляет потребитель: воркер формулирует, что ему нужно,
// а конкретные реализации подставляет container
type (
	staleTripsFinder interface {
		FindStaleActive(ctx context.Context, staleAfter time.Duration) ([]trip.StaleTrip, error)
	}

	pushSender interface {
		RequestPosition(ctx context.Context, tripID, driverID uuid.UUID) error
	}

	metrics interface {
		StaleCheck(ctx context.Context, result string)
		PositionRequest(ctx context.Context, result string)
		PositionRequestDuration(ctx context.Context, result string, d time.Duration)
		QueueSize(ctx context.Context, size int)
		ActiveWorkers(ctx context.Context, active int64)
	}
)
