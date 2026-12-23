// Package finish: gRPC-метод FinishTrip
package finish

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

// FinishTrip: разбор trip_id, вызов usecase, ответ
func (h *Handler) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	id, err := convert.UUID("trip_id", req.GetTripId())
	if err != nil {
		return nil, grpcerror.Status(ctx, h.log, err)
	}

	t, err := h.uc.Finish(ctx, id)
	if err != nil {
		return nil, grpcerror.Status(ctx, h.log, err)
	}

	return convert.Trip(t), nil
}
