//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package tripcommands

import (
	"context"

	"github.com/google/uuid"

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
	"github.com/ShtyroffI/tripgo-lab/internal/model"
)

// Интерфейсы объявляет потребитель: обработчику нужен один метод usecase
type usecase interface {
	CreateFromCommand(ctx context.Context, commandID uuid.UUID, in model.CreateTripInput) (trip.Trip, error)
}
