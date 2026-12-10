package trip

import (
	"context"
	"fmt"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
)

// SavePosition сохраняет координату поездки и возвращает её с присвоенным id
func (r *Repository) SavePosition(ctx context.Context, p trip.Position) (trip.Position, error) {
	query, args, err := psql.Insert(positionsTable).
		Columns("trip_id", "latitude", "longitude", "recorded_at").
		Values(p.TripID, p.Coordinates.Latitude, p.Coordinates.Longitude, p.RecordedAt).
		Suffix("RETURNING id").
		ToSql()
	if err != nil {
		return trip.Position{}, fmt.Errorf("build insert trip_position query: %w", err)
	}

	ctx, cancel := r.withTimeout(ctx)
	defer cancel()

	if err := r.executor(ctx).QueryRow(ctx, query, args...).Scan(&p.ID); err != nil {
		return trip.Position{}, fmt.Errorf("insert trip_position: %w", err)
	}
	return p, nil
}

// UpdateLastPositionAt обновляет время последней координаты поездки в SQL,
// чтобы более старая офлайн-точка не затирала свежую
func (r *Repository) UpdateLastPositionAt(ctx context.Context, tripID uuid.UUID, recordedAt time.Time) error {
	query, args, err := psql.Update(tripsTable).
		Set("last_position_at", sq.Expr("GREATEST(last_position_at, ?)", recordedAt)).
		Set("updated_at", sq.Expr("now()")).
		Where(sq.Eq{"id": tripID}).
		ToSql()
	if err != nil {
		return fmt.Errorf("build update last_position_at query: %w", err)
	}

	ctx, cancel := r.withTimeout(ctx)
	defer cancel()

	if _, err := r.executor(ctx).Exec(ctx, query, args...); err != nil {
		return fmt.Errorf("update last_position_at: %w", err)
	}
	return nil
}

// ListPositions возвращает все координаты поездки, отсортированные по recorded_at ASC, id ASC
func (r *Repository) ListPositions(ctx context.Context, tripID uuid.UUID) ([]trip.Position, error) {
	query, args, err := psql.Select(positionColumns...).
		From(positionsTable).
		Where(sq.Eq{"trip_id": tripID}).
		OrderBy("recorded_at ASC", "id ASC").
		ToSql()
	if err != nil {
		return nil, fmt.Errorf("build list positions query: %w", err)
	}

	ctx, cancel := r.withTimeout(ctx)
	defer cancel()

	rows, err := r.executor(ctx).Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list positions: %w", err)
	}
	defer rows.Close()

	positions := make([]trip.Position, 0)
	for rows.Next() {
		p, err := scanPosition(rows)
		if err != nil {
			return nil, fmt.Errorf("scan position: %w", err)
		}
		positions = append(positions, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate positions: %w", err)
	}
	return positions, nil
}

// FindStaleActive возвращает активные поездки, по которым дольше staleAfter
// не приходили координаты, начиная с самой давней
func (r *Repository) FindStaleActive(ctx context.Context, staleAfter time.Duration) ([]trip.StaleTrip, error) {
	query, args, err := psql.Select("id", "driver_id").
		From(tripsTable).
		Where(sq.Expr(colStatus + " = 'active'")).
		Where(sq.Expr("COALESCE(last_position_at, started_at) < now() - (? * interval '1 microsecond')", staleAfter.Microseconds())).
		OrderBy("COALESCE(last_position_at, started_at) ASC").
		ToSql()
	if err != nil {
		return nil, fmt.Errorf("build find stale active trips query: %w", err)
	}

	ctx, cancel := r.withTimeout(ctx)
	defer cancel()

	rows, err := r.executor(ctx).Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("find stale active trips: %w", err)
	}
	defer rows.Close()

	res := make([]trip.StaleTrip, 0)
	for rows.Next() {
		var st trip.StaleTrip
		if err := rows.Scan(&st.ID, &st.DriverID); err != nil {
			return nil, fmt.Errorf("scan stale trip: %w", err)
		}
		res = append(res, st)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate stale trips: %w", err)
	}
	return res, nil
}
