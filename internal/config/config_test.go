package config_test

import (
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ShtyroffI/tripgo-lab/internal/config"
)

const (
	envPositionCheckInterval = "POSITION_CHECK_INTERVAL"
	envPositionStaleAfter    = "POSITION_STALE_AFTER"
	envPositionWorkers       = "POSITION_WORKERS"
	envPositionQueueSize     = "POSITION_QUEUE_SIZE"
	envPushHTTPURL           = "PUSH_HTTP_URL"
	envPushRequestTimeout    = "PUSH_REQUEST_TIMEOUT"
	envBrokerBrokers         = "BROKER_BROKERS"
)

func setValidEnv(t *testing.T) {
	t.Helper()

	envs := map[string]string{
		"HTTP_ADDR":        ":8080",
		"LOG_LEVEL":        "info",
		"SHUTDOWN_TIMEOUT": "10s",

		"DATABASE_URL":               "postgres://localhost:5432/tripgo",
		"DATABASE_MAX_CONNS":         "10",
		"DATABASE_MIN_CONNS":         "2",
		"DATABASE_MAX_CONN_LIFETIME": "30m",
		"DATABASE_CONNECT_TIMEOUT":   "5s",
		"DATABASE_QUERY_TIMEOUT":     "3s",

		"OTEL_SERVICE_NAME":           "trip-service",
		"OTEL_EXPORTER_OTLP_ENDPOINT": "http://localhost:4318",
		"OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf",
		"OTEL_RESOURCE_ATTRIBUTES":    "service.namespace=tripgo,deployment.environment=local",
		"OTEL_TRACES_SAMPLER":         "parentbased_always_on",

		envPositionCheckInterval: "30s",
		envPositionStaleAfter:    "60s",
		envPositionWorkers:       "4",
		envPositionQueueSize:     "100",

		envPushHTTPURL:        "http://localhost:8090",
		envPushRequestTimeout: "1s",

		"GRPC_ADDR":      ":9091",
		"PUSH_GRPC_ADDR": "localhost:24905",

		envBrokerBrokers:          "localhost:24092",
		"TRIP_EVENTS_TOPIC":       "trip.events.v1",
		"TRIP_COMMANDS_TOPIC":     "trip.commands.v1",
		"TRIP_COMMANDS_DLQ_TOPIC": "trip.commands.v1.dlq",
		"CONSUMER_GROUP":          "trip-service",
	}

	for k, v := range envs {
		t.Setenv(k, v)
	}
}

func TestLoadValid(t *testing.T) {
	setValidEnv(t)

	cfg, err := config.Load()
	require.NoError(t, err)

	assert.Equal(t, ":8080", cfg.HTTPAddr)
	assert.Equal(t, slog.LevelInfo, cfg.LogLevel)
	assert.Equal(t, 10*time.Second, cfg.ShutdownTimeout)

	assert.Equal(t, int32(10), cfg.DatabaseMaxConns)
	assert.Equal(t, int32(2), cfg.DatabaseMinConns)
	assert.Equal(t, 30*time.Minute, cfg.DatabaseMaxConnLifetime)
	assert.Equal(t, 5*time.Second, cfg.DatabaseConnectTimeout)
	assert.Equal(t, 3*time.Second, cfg.DatabaseQueryTimeout)

	assert.Equal(t, "trip-service", cfg.OtelServiceName)
	assert.Equal(t, config.OtelProtocolHTTP, cfg.OtelExporterProtocol)

	assert.Equal(t, 30*time.Second, cfg.PositionCheckInterval)
	assert.Equal(t, 60*time.Second, cfg.PositionStaleAfter)
	assert.Equal(t, 4, cfg.PositionWorkers)
	assert.Equal(t, 100, cfg.PositionQueueSize)

	assert.Equal(t, "http://localhost:8090", cfg.PushHTTPURL)
	assert.Equal(t, time.Second, cfg.PushRequestTimeout)

	assert.Equal(t, ":9091", cfg.GRPCAddr)
	assert.Equal(t, "localhost:24905", cfg.PushGRPCAddr)
	assert.Equal(t, []string{"localhost:24092"}, cfg.BrokerBrokers)
	assert.Equal(t, "trip.events.v1", cfg.TripEventsTopic)
	assert.Equal(t, "trip.commands.v1", cfg.TripCommandsTopic)
	assert.Equal(t, "trip.commands.v1.dlq", cfg.TripCommandsDLQTopic)
	assert.Equal(t, "trip-service", cfg.ConsumerGroup)

	t.Run("broker list with spaces", func(t *testing.T) {
		setValidEnv(t)
		t.Setenv(envBrokerBrokers, " a:1 , b:2,c:3 ")

		listCfg, err := config.Load()
		require.NoError(t, err)
		assert.Equal(t, []string{"a:1", "b:2", "c:3"}, listCfg.BrokerBrokers)
	})

	t.Run("https push url", func(t *testing.T) {
		setValidEnv(t)
		t.Setenv(envPushHTTPURL, "https://push.example.com")

		httpsCfg, err := config.Load()
		require.NoError(t, err)
		assert.Equal(t, "https://push.example.com", httpsCfg.PushHTTPURL)
	})
}

func TestLoadInvalidPositionAndPush(t *testing.T) {
	tests := []struct {
		name   string
		envKey string
		envVal string
	}{
		{name: "zero check interval", envKey: envPositionCheckInterval, envVal: "0s"},
		{name: "negative check interval", envKey: envPositionCheckInterval, envVal: "-5s"},
		{name: "missing check interval", envKey: envPositionCheckInterval, envVal: ""},
		{name: "zero stale after", envKey: envPositionStaleAfter, envVal: "0s"},
		{name: "negative stale after", envKey: envPositionStaleAfter, envVal: "-1s"},
		{name: "zero workers", envKey: envPositionWorkers, envVal: "0"},
		{name: "negative workers", envKey: envPositionWorkers, envVal: "-2"},
		{name: "non-numeric workers", envKey: envPositionWorkers, envVal: "abc"},
		{name: "zero queue size", envKey: envPositionQueueSize, envVal: "0"},
		{name: "negative queue size", envKey: envPositionQueueSize, envVal: "-10"},
		{name: "zero push timeout", envKey: envPushRequestTimeout, envVal: "0s"},
		{name: "negative push timeout", envKey: envPushRequestTimeout, envVal: "-100ms"},
		{name: "invalid push url", envKey: envPushHTTPURL, envVal: "not-a-url"},
		{name: "relative push url", envKey: envPushHTTPURL, envVal: "/push"},
		{name: "unsupported push url scheme", envKey: envPushHTTPURL, envVal: "ftp://localhost:8090"},
		{name: "push url without host", envKey: envPushHTTPURL, envVal: "http://"},
		{name: "missing push url", envKey: envPushHTTPURL, envVal: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setValidEnv(t)
			t.Setenv(tt.envKey, tt.envVal)

			_, err := config.Load()
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.envKey)
		})
	}
}

func TestLoadInvalidGRPCAndBroker(t *testing.T) {
	tests := []struct {
		name   string
		envKey string
		envVal string
	}{
		{name: "missing grpc addr", envKey: "GRPC_ADDR", envVal: ""},
		{name: "missing push grpc addr", envKey: "PUSH_GRPC_ADDR", envVal: ""},
		{name: "missing brokers", envKey: envBrokerBrokers, envVal: ""},
		{name: "empty broker item", envKey: envBrokerBrokers, envVal: "a:1,,b:2"},
		{name: "blank broker item", envKey: envBrokerBrokers, envVal: "a:1, ,b:2"},
		{name: "trailing comma in brokers", envKey: envBrokerBrokers, envVal: "a:1,"},
		{name: "missing events topic", envKey: "TRIP_EVENTS_TOPIC", envVal: ""},
		{name: "missing commands topic", envKey: "TRIP_COMMANDS_TOPIC", envVal: ""},
		{name: "missing commands dlq topic", envKey: "TRIP_COMMANDS_DLQ_TOPIC", envVal: ""},
		{name: "missing consumer group", envKey: "CONSUMER_GROUP", envVal: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			setValidEnv(t)
			t.Setenv(tt.envKey, tt.envVal)

			_, err := config.Load()
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.envKey)
		})
	}
}
