package trip

import (
	"time"

	"github.com/google/uuid"
)

const maxPositionFutureSkew = time.Minute

// Position: сохранённая координата поездки
type Position struct {
	ID          int64
	TripID      uuid.UUID
	Coordinates Point
	RecordedAt  time.Time
}

// PositionParams: входные данные для записи координаты
type PositionParams struct {
	Coordinates Point
	RecordedAt  time.Time
}

// StaleTrip: активная поездка, по которой давно не приходили координаты
type StaleTrip struct {
	ID       uuid.UUID
	DriverID uuid.UUID
}

// NewPosition проверяет правила и создаёт координату поездки
func NewPosition(tripID uuid.UUID, p PositionParams, now time.Time) (Position, error) {
	if tripID == uuid.Nil {
		return Position{}, newValidationError("trip_id", "must not be empty")
	}
	if err := p.Coordinates.validate("coordinates"); err != nil {
		return Position{}, err
	}
	if p.RecordedAt.IsZero() {
		return Position{}, newValidationError("recorded_at", "must not be empty")
	}
	if p.RecordedAt.After(now.Add(maxPositionFutureSkew)) {
		return Position{}, newValidationError("recorded_at", "must not be more than 1 minute in the future")
	}

	return Position{
		TripID:      tripID,
		Coordinates: p.Coordinates,
		RecordedAt:  p.RecordedAt.UTC(),
	}, nil
}
