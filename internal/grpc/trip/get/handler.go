// Package get: gRPC-метод GetTrip
package get

import (
	"context"
	"log/slog"

	tripv1 "github.com/ShtyroffI/tripgo-lab/internal/generated/trip/v1"
	"github.com/ShtyroffI/tripgo-lab/internal/grpc/convert"
	"github.com/ShtyroffI/tripgo-lab/internal/grpc/grpcerror"
)

type Handler struct {
	uc  usecase
	log *slog.Logger
}

func New(uc usecase, log *slog.Logger) *Handler {
	return &Handler{uc: uc, log: log}
}

// GetTrip: разбор trip_id, вызов usecase, ответ
func (h *Handler) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	id, err := convert.UUID("trip_id", req.GetTripId())
	if err != nil {
		return nil, grpcerror.Status(ctx, h.log, err)
	}

	t, err := h.uc.Get(ctx, id)
	if err != nil {
		return nil, grpcerror.Status(ctx, h.log, err)
	}

	return convert.Trip(t), nil
}
