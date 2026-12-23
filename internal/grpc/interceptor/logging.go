package interceptor

import (
	"context"
	"log/slog"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Logging пишет одну запись на вызов, когда ответ уже готов. Тела запроса и
// ответа не логируем: там персональные данные. Info для всех кодов, кроме
// серверных ошибок (Internal, Unknown, DataLoss): код клиентской ошибки
// (NotFound, InvalidArgument) не поломка сервиса, как 4xx в HTTP
func Logging(log *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		start := time.Now()
		defer func() {
			// Паника проходит дальше в Recover, а в записи это Internal
			if p := recover(); p != nil {
				logCall(ctx, log, info.FullMethod, codes.Internal, start)
				panic(p)
			}
			logCall(ctx, log, info.FullMethod, status.Code(err), start)
		}()
		return handler(ctx, req)
	}
}

func logCall(ctx context.Context, log *slog.Logger, fullMethod string, code codes.Code, start time.Time) {
	level := slog.LevelInfo
	switch code { //nolint:exhaustive // остальные коды: Info
	case codes.Internal, codes.Unknown, codes.DataLoss:
		level = slog.LevelError
	}

	service, method := splitMethod(fullMethod)
	// ctx несёт спан из stats-хендлера: trace_id и span_id добавит хендлер логгера
	log.Log(ctx, level, "rpc handled",
		"rpc.service", service,
		"rpc.method", method,
		"rpc.grpc.status_code", int(code),
		"grpc_code", code.String(),
		"duration_ms", time.Since(start).Milliseconds(),
	)
}
