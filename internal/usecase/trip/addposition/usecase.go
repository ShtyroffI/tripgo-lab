// Package addposition: сохранение координаты активной поездки
package addposition

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
	"github.com/ShtyroffI/tripgo-lab/internal/model"
)

type Usecase struct {
	trips     tripRepository
	tx        txManager
	canceller positionRequestCanceller
	metrics   metrics
	log       *slog.Logger
}

func New(
	trips tripRepository,
	tx txManager,
	canceller positionRequestCanceller,
	m metrics,
	log *slog.Logger,
) *Usecase {
	return &Usecase{
		trips:     trips,
		tx:        tx,
		canceller: canceller,
		metrics:   m,
		log:       log,
	}
}

// Add проверяет координату в домене и в одной транзакции блокирует поездку
// (FOR UPDATE), проверяет статус, сохраняет координату и обновляет last_position_at.
// После коммита отменяет отложенный запрос координат (если настроен) и считает метрику
func (u *Usecase) Add(ctx context.Context, tripID uuid.UUID, in model.AddPositionInput) (trip.Position, error) {
	pos, err := trip.NewPosition(tripID, in.Params(), time.Now())
	if err != nil {
		return trip.Position{}, err
	}

	var saved trip.Position
	err = u.tx.Do(ctx, func(ctx context.Context) error {
		t, err := u.trips.GetForUpdate(ctx, tripID)
		if err != nil {
			return err
		}
		if err := t.CanRecordPosition(); err != nil {
			return err
		}

		saved, err = u.trips.SavePosition(ctx, pos)
		if err != nil {
			return err
		}
		if err := u.trips.UpdateLastPositionAt(ctx, tripID, saved.RecordedAt); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return trip.Position{}, fmt.Errorf("add position: %w", err)
	}

	if u.canceller != nil {
		u.canceller.Cancel(tripID)
	}
	u.metrics.PositionSaved(ctx)
	u.log.DebugContext(ctx, "position saved", "trip_id", tripID, "position_id", saved.ID)
	return saved, nil
}
