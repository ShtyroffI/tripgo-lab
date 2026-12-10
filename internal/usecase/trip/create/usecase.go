// Package create: создание поездки
package create

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
	"github.com/ShtyroffI/tripgo-lab/internal/model"
)

const historyReason = "trip created"

type Usecase struct {
	trips   tripRepository
	tx      txManager
	metrics metrics
	log     *slog.Logger
}

func New(trips tripRepository, tx txManager, m metrics, log *slog.Logger) *Usecase {
	return &Usecase{trips: trips, tx: tx, metrics: m, log: log}
}

// Create проверяет данные в домене и пишет trips и trip_status_history в
// одной транзакции: упадёт вторая вставка, откатится и первая
func (u *Usecase) Create(ctx context.Context, in model.CreateTripInput) (trip.Trip, error) {
	t, err := trip.New(uuid.New(), in.Params(), time.Now())
	if err != nil {
		return trip.Trip{}, err
	}

	err = u.tx.Do(ctx, func(ctx context.Context) error {
		return u.insertTrip(ctx, t)
	})
	if err != nil {
		return trip.Trip{}, fmt.Errorf("create trip: %w", err)
	}

	u.metrics.TripCreated(ctx)
	u.log.InfoContext(ctx, "trip created", "trip_id", t.ID)
	return t, nil
}

// CreateFromCommand создаёт поездку по команде из Kafka идемпотентно: одна
// транзакция, порядок важен. Сначала проверка inbox: если делать её после
// Save, повтор команды упрётся в индекс одной активной поездки водителя и
// вернёт ErrDriverBusy (в DLQ) раньше, чем мы поймём, что это дубль.
// Метрика растёт только после коммита, поэтому Create изнутри чужой
// транзакции не вызываем
func (u *Usecase) CreateFromCommand(ctx context.Context, commandID uuid.UUID, in model.CreateTripInput) (trip.Trip, error) {
	t, err := trip.New(uuid.New(), in.Params(), time.Now())
	if err != nil {
		return trip.Trip{}, err
	}

	err = u.tx.Do(ctx, func(ctx context.Context) error {
		processed, err := u.trips.IsCommandProcessed(ctx, commandID)
		if err != nil {
			return fmt.Errorf("check command: %w", err)
		}
		if processed {
			return trip.ErrDuplicateCommand
		}

		if err := u.insertTrip(ctx, t); err != nil {
			return err
		}

		// Проигранная гонка двух доставок: PK processed_commands страхует,
		// откат уберёт только что вставленную поездку
		inserted, err := u.trips.MarkCommandProcessed(ctx, commandID, t.ID)
		if err != nil {
			return fmt.Errorf("mark command processed: %w", err)
		}
		if !inserted {
			return trip.ErrDuplicateCommand
		}
		return nil
	})
	if err != nil {
		return trip.Trip{}, fmt.Errorf("create trip from command: %w", err)
	}

	u.metrics.TripCreated(ctx)
	u.log.InfoContext(ctx, "trip created from command", "trip_id", t.ID, "command_id", commandID)
	return t, nil
}

// insertTrip: тело транзакции создания, общее для Create и CreateFromCommand
func (u *Usecase) insertTrip(ctx context.Context, t trip.Trip) error {
	if err := u.trips.Save(ctx, t); err != nil {
		return err
	}
	return u.trips.AddStatusHistory(ctx, t.ID, nil, trip.StatusActive, historyReason)
}
