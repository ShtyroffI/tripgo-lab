// Package listpositions: получение маршрута поездки
package listpositions

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
)

type Usecase struct {
	trips tripRepository
}

func New(trips tripRepository) *Usecase {
	return &Usecase{trips: trips}
}

// List проверяет существование поездки и возвращает её координаты
func (u *Usecase) List(ctx context.Context, tripID uuid.UUID) ([]trip.Position, error) {
	if _, err := u.trips.Get(ctx, tripID); err != nil {
		return nil, fmt.Errorf("list positions: %w", err)
	}
	positions, err := u.trips.ListPositions(ctx, tripID)
	if err != nil {
		return nil, fmt.Errorf("list positions: %w", err)
	}
	return positions, nil
}
