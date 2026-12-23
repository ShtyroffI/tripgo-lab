package trip

import (
	"context"
	"fmt"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
)

// IsCommandProcessed говорит, есть ли команда в inbox (processed_commands).
// Вызывается внутри транзакции создания, до вставки поездки, и ещё раз после
// её отката, если водитель оказался занят
func (r *Repository) IsCommandProcessed(ctx context.Context, commandID uuid.UUID) (bool, error) {
	query, args, err := psql.Select("1").
		From(commandsTable).
		Where(sq.Eq{"command_id": commandID}).
		Limit(1).
		ToSql()
	if err != nil {
		return false, fmt.Errorf("build select processed_commands query: %w", err)
	}

	ctx, cancel := r.withTimeout(ctx)
	defer cancel()

	rows, err := r.executor(ctx).Query(ctx, query, args...)
	if err != nil {
		return false, fmt.Errorf("select processed_commands: %w", err)
	}
	defer rows.Close()

	found := rows.Next()
	if err := rows.Err(); err != nil {
		return false, fmt.Errorf("select processed_commands: %w", err)
	}
	return found, nil
}

// MarkCommandProcessed записывает команду в inbox. ON CONFLICT DO NOTHING:
// повтор не падает с 23505 (его Save превратил бы в ErrDriverBusy), а даёт
// inserted=false. Так usecase отличает дубль, который обогнал проверку
func (r *Repository) MarkCommandProcessed(ctx context.Context, commandID, tripID uuid.UUID) (bool, error) {
	query, args, err := psql.Insert(commandsTable).
		Columns("command_id", "trip_id").
		Values(commandID, tripID).
		Suffix("ON CONFLICT (command_id) DO NOTHING").
		ToSql()
	if err != nil {
		return false, fmt.Errorf("build insert processed_commands query: %w", err)
	}

	ctx, cancel := r.withTimeout(ctx)
	defer cancel()

	tag, err := r.executor(ctx).Exec(ctx, query, args...)
	if err != nil {
		return false, fmt.Errorf("insert processed_commands: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}
