package interceptor_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ShtyroffI/tripgo-lab/internal/grpc/interceptor"
	"github.com/ShtyroffI/tripgo-lab/internal/infra/telemetry"
)

const fullMethod = "/tripgo.trip.v1.TripService/CreateTrip"

var info = &grpc.UnaryServerInfo{FullMethod: fullMethod}

func newLogger() (*slog.Logger, *bytes.Buffer) {
	buf := &bytes.Buffer{}
	return telemetry.NewLogger(buf, slog.LevelDebug, "trip-service"), buf
}

func logRecords(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	text := strings.TrimSpace(buf.String())
	if text == "" {
		return nil
	}
	lines := strings.Split(text, "\n")
	records := make([]map[string]any, 0, len(lines))
	for _, line := range lines {
		var rec map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &rec))
		records = append(records, rec)
	}
	return records
}

func okHandler(context.Context, any) (any, error) { return "resp", nil }

func errHandler(err error) grpc.UnaryHandler {
	return func(context.Context, any) (any, error) { return nil, err }
}

func panicHandler(context.Context, any) (any, error) { panic("boom") }

func TestRecoverConvertsPanicToInternalAndLogsOnce(t *testing.T) {
	log, buf := newLogger()

	resp, err := interceptor.Recover(log)(context.Background(), "req", info, panicHandler)

	assert.Nil(t, resp)
	assert.Equal(t, codes.Internal, status.Code(err))
	// Значение паники и стек только в логе, не в ответе
	assert.NotContains(t, err.Error(), "boom")

	records := logRecords(t, buf)
	require.Len(t, records, 1)
	assert.Equal(t, "panic recovered", records[0]["msg"])
	assert.Equal(t, "ERROR", records[0]["level"])
	assert.Equal(t, "boom", records[0]["panic"])
	assert.NotEmpty(t, records[0]["stack"])
	assert.Equal(t, fullMethod, records[0]["rpc.method"])
}

func TestRecoverPassesResultThrough(t *testing.T) {
	log, buf := newLogger()
	wantErr := status.Error(codes.NotFound, "x")

	resp, err := interceptor.Recover(log)(context.Background(), "req", info, okHandler)
	require.NoError(t, err)
	assert.Equal(t, "resp", resp)

	_, err = interceptor.Recover(log)(context.Background(), "req", info, errHandler(wantErr))
	assert.Equal(t, wantErr, err)
	assert.Empty(t, logRecords(t, buf))
}

func TestLoggingOneRecordPerCall(t *testing.T) {
	tests := []struct {
		name      string
		handler   grpc.UnaryHandler
		wantCode  codes.Code
		wantLevel string
	}{
		{name: "ok is info", handler: okHandler, wantCode: codes.OK, wantLevel: "INFO"},
		{name: "not found is info", handler: errHandler(status.Error(codes.NotFound, "x")), wantCode: codes.NotFound, wantLevel: "INFO"},
		{name: "internal is error", handler: errHandler(status.Error(codes.Internal, "x")), wantCode: codes.Internal, wantLevel: "ERROR"},
		{name: "non-status error is unknown and error", handler: errHandler(errors.New("x")), wantCode: codes.Unknown, wantLevel: "ERROR"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			log, buf := newLogger()

			_, _ = interceptor.Logging(log)(context.Background(), "req", info, tt.handler)

			records := logRecords(t, buf)
			require.Len(t, records, 1)
			rec := records[0]
			assert.Equal(t, "rpc handled", rec["msg"])
			assert.Equal(t, tt.wantLevel, rec["level"])
			assert.Equal(t, "tripgo.trip.v1.TripService", rec["rpc.service"])
			assert.Equal(t, "CreateTrip", rec["rpc.method"])
			assert.InDelta(t, int(tt.wantCode), rec["rpc.grpc.status_code"], 0)
			assert.Equal(t, tt.wantCode.String(), rec["grpc_code"])
			assert.Contains(t, rec, "duration_ms")
		})
	}
}

func TestLoggingRecordsPanicAsInternal(t *testing.T) {
	log, buf := newLogger()

	assert.PanicsWithValue(t, "boom", func() {
		_, _ = interceptor.Logging(log)(context.Background(), "req", info, panicHandler)
	})

	records := logRecords(t, buf)
	require.Len(t, records, 1)
	assert.Equal(t, "ERROR", records[0]["level"])
	assert.Equal(t, "Internal", records[0]["grpc_code"])
}

func collectDuration(t *testing.T, reader *sdkmetric.ManualReader) metricdata.Histogram[float64] {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "rpc.server.duration" {
				continue
			}
			h, ok := m.Data.(metricdata.Histogram[float64])
			require.True(t, ok)
			assert.Equal(t, "s", m.Unit)
			return h
		}
	}
	require.Fail(t, "rpc.server.duration not found")
	return metricdata.Histogram[float64]{}
}

func TestMetricsRecordsOneDataPointPerCode(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mi, err := interceptor.Metrics(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	require.NoError(t, err)

	_, err = mi(context.Background(), "req", info, okHandler)
	require.NoError(t, err)
	_, _ = mi(context.Background(), "req", info, errHandler(status.Error(codes.NotFound, "x")))
	_, _ = mi(context.Background(), "req", info, errHandler(status.Error(codes.NotFound, "y")))
	assert.Panics(t, func() { _, _ = mi(context.Background(), "req", info, panicHandler) })

	hist := collectDuration(t, reader)
	// Серии по кодам: OK, NotFound (два вызова), Internal (паника)
	require.Len(t, hist.DataPoints, 3)

	counts := map[int64]uint64{}
	for _, dp := range hist.DataPoints {
		code, ok := dp.Attributes.Value("rpc.grpc.status_code")
		require.True(t, ok)
		counts[code.AsInt64()] = dp.Count

		for key, want := range map[string]string{
			"rpc.system":  "grpc",
			"rpc.service": "tripgo.trip.v1.TripService",
			"rpc.method":  "CreateTrip",
		} {
			v, ok := dp.Attributes.Value(attribute.Key(key))
			require.True(t, ok, key)
			assert.Equal(t, want, v.AsString(), key)
		}
	}
	assert.Equal(t, map[int64]uint64{
		int64(codes.OK):       1,
		int64(codes.NotFound): 2,
		int64(codes.Internal): 1,
	}, counts)
}
