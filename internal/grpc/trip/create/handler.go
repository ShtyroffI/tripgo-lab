// Package create: gRPC-метод CreateTrip
package create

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

// CreateTrip: разбор запроса, вызов usecase, ответ. Правила значений
// (диапазоны, цена) проверяет домен
func (h *Handler) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	in, err := toInput(req)
	if err != nil {
		return nil, grpcerror.Status(ctx, h.log, err)
	}

	t, err := h.uc.Create(ctx, in)
	if err != nil {
		return nil, grpcerror.Status(ctx, h.log, err)
	}

	return convert.Trip(t), nil
}

func toInput(req *tripv1.CreateTripRequest) (model.CreateTripInput, error) {
	userID, err := convert.UUID("user_id", req.GetUserId())
	if err != nil {
		return model.CreateTripInput{}, err
	}
	driverID, err := convert.UUID("driver_id", req.GetDriverId())
	if err != nil {
		return model.CreateTripInput{}, err
	}
	start, err := convert.Point("start_point", req.GetStartPoint())
	if err != nil {
		return model.CreateTripInput{}, err
	}
	end, err := convert.Point("end_point", req.GetEndPoint())
	if err != nil {
		return model.CreateTripInput{}, err
	}

	return model.CreateTripInput{
		UserID:   userID,
		DriverID: driverID,
		Start:    start,
		End:      end,
		Price:    req.GetPrice(),
	}, nil
}
