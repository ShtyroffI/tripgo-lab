package trip

import (
	"github.com/jackc/pgx/v5"

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
)

// tripColumns должен совпадать по порядку со scanTrip
var tripColumns = []string{
	"id", "user_id", "driver_id",
	"start_latitude", "start_longitude", "end_latitude", "end_longitude",
	"price", colStatus, "started_at", "finished_at", "last_position_at",
}

// positionColumns должен совпадать по порядку со scanPosition
var positionColumns = []string{
	"id", "trip_id", "latitude", "longitude", "recorded_at",
}

// scanTrip переводит строку trips в доменную модель
func scanTrip(row pgx.Row) (trip.Trip, error) {
	var t trip.Trip
	err := row.Scan(
		&t.ID, &t.UserID, &t.DriverID,
		&t.Start.Latitude, &t.Start.Longitude, &t.End.Latitude, &t.End.Longitude,
		&t.Price, &t.Status, &t.StartedAt, &t.FinishedAt, &t.LastPositionAt,
	)
	if err != nil {
		return trip.Trip{}, err
	}

	// Время отдаём в UTC, как и при создании
	t.StartedAt = t.StartedAt.UTC()
	if t.FinishedAt != nil {
		finishedAt := t.FinishedAt.UTC()
		t.FinishedAt = &finishedAt
	}
	if t.LastPositionAt != nil {
		lastPositionAt := t.LastPositionAt.UTC()
		t.LastPositionAt = &lastPositionAt
	}
	return t, nil
}

// scanPosition переводит строку trip_positions в доменную модель
func scanPosition(row pgx.Row) (trip.Position, error) {
	var p trip.Position
	err := row.Scan(
		&p.ID, &p.TripID, &p.Coordinates.Latitude, &p.Coordinates.Longitude, &p.RecordedAt,
	)
	if err != nil {
		return trip.Position{}, err
	}

	p.RecordedAt = p.RecordedAt.UTC()
	return p, nil
}
