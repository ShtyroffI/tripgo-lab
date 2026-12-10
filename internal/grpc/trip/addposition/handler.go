// Package addposition: gRPC-метод AddPosition
package addposition

import (
	"context"
	"log/slog"

	tripv1 "github.com/ShtyroffI/tripgo-lab/internal/generated/trip/v1"
	"github.com/ShtyroffI/tripgo-lab/internal/grpc/convert"
	"github.com/ShtyroffI/tripgo-lab/internal/grpc/grpcerror"
	"github.com/ShtyroffI/tripgo-lab/internal/model"
)

type Handler struct {
	uc  usecase
	log *slog.Logger
}

func New(uc usecase, log *slog.Logger) *Handler {
	return &Handler{uc: uc, log: log}
}

// AddPosition разбирает запрос, вызывает usecase и возвращает сохранённую
// координату. coordinates и recorded_at обязательны, как и в HTTP
func (h *Handler) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	tripID, err := convert.UUID("trip_id", req.GetTripId())
	if err != nil {
		return nil, grpcerror.Status(ctx, h.log, err)
	}
	coords, err := convert.Point("coordinates", req.GetCoordinates())
	if err != nil {
		return nil, grpcerror.Status(ctx, h.log, err)
	}
	recordedAt, err := convert.Time("recorded_at", req.GetRecordedAt())
	if err != nil {
		return nil, grpcerror.Status(ctx, h.log, err)
	}

	p, err := h.uc.Add(ctx, tripID, model.AddPositionInput{Coordinates: coords, RecordedAt: recordedAt})
	if err != nil {
		return nil, grpcerror.Status(ctx, h.log, err)
	}

	return convert.Position(p), nil
}
