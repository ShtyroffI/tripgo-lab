// Package listpositions: gRPC-метод ListPositions
package listpositions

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

// ListPositions возвращает координаты маршрута поездки. Пустой маршрут:
// успешный ответ с пустым списком, как [] в HTTP
func (h *Handler) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	tripID, err := convert.UUID("trip_id", req.GetTripId())
	if err != nil {
		return nil, grpcerror.Status(ctx, h.log, err)
	}

	ps, err := h.uc.List(ctx, tripID)
	if err != nil {
		return nil, grpcerror.Status(ctx, h.log, err)
	}

	return &tripv1.ListPositionsResponse{Positions: convert.Positions(ps)}, nil
}
