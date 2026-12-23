// Package interceptor: unary-перехватчики gRPC-сервера. Порядок фиксирован:
// Recover → Tracing → Logging → Metrics → ручка. Tracing реализован
// stats-хендлером otelgrpc, остальные: обычные перехватчики. Как и в HTTP,
// зависимости (логгер, провайдеры телеметрии) приходят аргументами из container
package interceptor

import "strings"

// splitMethod разбирает полное имя метода "/tripgo.trip.v1.TripService/CreateTrip"
// на сервис и метод. Нераспознанное имя целиком уходит в метод
func splitMethod(fullMethod string) (service, method string) {
	name := strings.TrimPrefix(fullMethod, "/")
	if i := strings.LastIndex(name, "/"); i >= 0 {
		return name[:i], name[i+1:]
	}
	return "", name
}
