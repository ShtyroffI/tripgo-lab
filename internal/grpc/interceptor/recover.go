package interceptor

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// internalMessage отдаётся клиенту вместо значения паники
const internalMessage = "internal error"

// Recover ловит панику в ручке или во внутренних перехватчиках, логирует её
// со стектрейсом (один раз) и отвечает Internal без деталей. Процесс не
// падает. Стоит первым, чтобы поймать панику и в остальных перехватчиках.
// Спан уже лежит в ctx (его кладёт stats-хендлер до перехватчиков), поэтому
// запись получит trace_id и span_id без обходных путей, нужных в HTTP
func Recover(log *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			p := recover()
			if p == nil {
				return
			}
			log.ErrorContext(ctx, "panic recovered",
				"panic", fmt.Sprint(p),
				"stack", string(debug.Stack()),
				"rpc.method", info.FullMethod,
			)
			resp = nil
			err = status.Error(codes.Internal, internalMessage)
		}()
		return handler(ctx, req)
	}
}
