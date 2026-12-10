//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
package server

import (
	"context"

	tripv1 "github.com/ShtyroffI/tripgo-lab/internal/generated/trip/v1"
)

// Узкие интерфейсы по одному на метод: их реализуют хендлеры
// internal/grpc/trip/*

type createHandler interface {
	CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error)
}

type getHandler interface {
	GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error)
}

type finishHandler interface {
	FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error)
}

type addPositionHandler interface {
	AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error)
}

type listPositionsHandler interface {
	ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error)
}
