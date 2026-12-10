// Package grpcerror: единственное место, где ошибка превращается в статус
// gRPC. Ручки ошибку не разбирают, а отдают сюда
package grpcerror

import (
	"context"
	"errors"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
)

// InvalidArgumentError: запрос не разобрался на уровне транспорта (не UUID,
// нет обязательного вложенного сообщения, битый Timestamp). До домена такой
// запрос не доходит
type InvalidArgumentError struct {
	Field  string
	Detail string
}

func (e *InvalidArgumentError) Error() string {
	return e.Field + ": " + e.Detail
}

// internalMessage отдаётся клиенту вместо текста внутренней ошибки
const internalMessage = "internal error"

// Status переводит ошибку в статус gRPC. Всё, что не известная доменная или
// транспортная ошибка, становится Internal без деталей: текст ошибки бд, SQL
// и стектрейс наружу не попадают. Внутренние ошибки логирует здесь, один раз:
// выше по стеку их только оборачивают
func Status(ctx context.Context, log *slog.Logger, err error) error {
	if err == nil {
		return nil
	}

	var (
		validationErr      *trip.ValidationError
		invalidArgumentErr *InvalidArgumentError
	)

	switch {
	case errors.As(err, &validationErr):
		return status.Error(codes.InvalidArgument, validationErr.Error())
	case errors.As(err, &invalidArgumentErr):
		return status.Error(codes.InvalidArgument, invalidArgumentErr.Error())
	case errors.Is(err, trip.ErrTripNotFound):
		return status.Error(codes.NotFound, "trip not found")
	case errors.Is(err, trip.ErrTripCompleted):
		return status.Error(codes.FailedPrecondition, "operation is not allowed for a completed trip")
	case errors.Is(err, trip.ErrDriverBusy):
		return status.Error(codes.AlreadyExists, "driver already has an active trip")
	default:
		log.ErrorContext(ctx, "request failed", "error", err)
		return status.Error(codes.Internal, internalMessage)
	}
}
