// Package convert: перевод типов gRPC-контракта в доменные и обратно.
// Общий код для всех ручек, чтобы не копировать его по пакетам. Только чистые
// функции, без ввода-вывода
package convert

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
	tripv1 "github.com/ShtyroffI/tripgo-lab/internal/generated/trip/v1"
	"github.com/ShtyroffI/tripgo-lab/internal/grpc/grpcerror"
)

// UUID разбирает идентификатор из строки. Ошибка разбора: InvalidArgument
func UUID(field, s string) (uuid.UUID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return uuid.Nil, &grpcerror.InvalidArgumentError{Field: field, Detail: "must be a valid UUID"}
	}
	return id, nil
}

// Point переводит обязательные координаты запроса в доменную точку.
// Отсутствующее вложенное сообщение: InvalidArgument (как "is required" в HTTP)
func Point(field string, c *tripv1.Coordinates) (trip.Point, error) {
	if c == nil {
		return trip.Point{}, &grpcerror.InvalidArgumentError{Field: field, Detail: "is required"}
	}
	return trip.Point{Latitude: c.GetLatitude(), Longitude: c.GetLongitude()}, nil
}

// Coordinates переводит доменную точку в сообщение контракта
func Coordinates(p trip.Point) *tripv1.Coordinates {
	return &tripv1.Coordinates{Latitude: p.Latitude, Longitude: p.Longitude}
}

// Time переводит обязательный Timestamp запроса во время в UTC.
// nil и невалидный Timestamp (вне диапазона, nanos): InvalidArgument
func Time(field string, ts *timestamppb.Timestamp) (time.Time, error) {
	if ts == nil {
		return time.Time{}, &grpcerror.InvalidArgumentError{Field: field, Detail: "is required"}
	}
	if err := ts.CheckValid(); err != nil {
		return time.Time{}, &grpcerror.InvalidArgumentError{Field: field, Detail: "must be a valid timestamp"}
	}
	return ts.AsTime(), nil
}

// Status переводит доменный статус в enum контракта.
// Неизвестный статус даёт UNSPECIFIED
func Status(s trip.Status) tripv1.TripStatus {
	switch s {
	case trip.StatusActive:
		return tripv1.TripStatus_TRIP_STATUS_ACTIVE
	case trip.StatusCompleted:
		return tripv1.TripStatus_TRIP_STATUS_COMPLETED
	default:
		return tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED
	}
}

// Trip переводит доменную поездку в сообщение контракта. Время всегда в UTC,
// незаполненное время (nil) остаётся пустым полем
func Trip(t trip.Trip) *tripv1.Trip {
	return &tripv1.Trip{
		Id:             t.ID.String(),
		UserId:         t.UserID.String(),
		DriverId:       t.DriverID.String(),
		StartPoint:     Coordinates(t.Start),
		EndPoint:       Coordinates(t.End),
		Price:          t.Price,
		Status:         Status(t.Status),
		StartedAt:      timestamppb.New(t.StartedAt.UTC()),
		FinishedAt:     optionalTimestamp(t.FinishedAt),
		LastPositionAt: optionalTimestamp(t.LastPositionAt),
	}
}

// Position переводит доменную координату в сообщение контракта
func Position(p trip.Position) *tripv1.Position {
	return &tripv1.Position{
		Id:          p.ID,
		TripId:      p.TripID.String(),
		Coordinates: Coordinates(p.Coordinates),
		RecordedAt:  timestamppb.New(p.RecordedAt.UTC()),
	}
}

// Positions переводит список координат. Срез всегда не nil
func Positions(ps []trip.Position) []*tripv1.Position {
	items := make([]*tripv1.Position, len(ps))
	for i, p := range ps {
		items[i] = Position(p)
	}
	return items
}

func optionalTimestamp(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(t.UTC())
}
