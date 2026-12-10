// Package config: настройки из переменных окружения
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	HTTPAddr        string
	GRPCAddr        string
	LogLevel        slog.Level
	ShutdownTimeout time.Duration

	DatabaseURL             string
	DatabaseMaxConns        int32
	DatabaseMinConns        int32
	DatabaseMaxConnLifetime time.Duration
	DatabaseConnectTimeout  time.Duration
	DatabaseQueryTimeout    time.Duration

	// Стандартные переменные OpenTelemetry. Эндпоинт, атрибуты ресурса и
	// сэмплер SDK читает из окружения сам, здесь проверяем, что они заданы
	OtelServiceName        string
	OtelExporterEndpoint   string
	OtelExporterProtocol   string
	OtelResourceAttributes string
	OtelTracesSampler      string

	PositionCheckInterval time.Duration
	PositionStaleAfter    time.Duration
	PositionWorkers       int
	PositionQueueSize     int

	PushHTTPURL        string
	PushRequestTimeout time.Duration
	PushGRPCAddr       string

	// Брокер сообщений: адреса, топики событий и команд, группа потребителей
	BrokerBrokers        []string
	TripEventsTopic      string
	TripCommandsTopic    string
	TripCommandsDLQTopic string
	ConsumerGroup        string

	// ServiceVersion не из окружения: версию сборки проставляет main
	// (go build -ldflags "-X main.version=...")
	ServiceVersion string
}

// Протоколы OTLP, которые поддерживает сервис
const (
	OtelProtocolHTTP = "http/protobuf"
	OtelProtocolGRPC = "grpc"
)

// loader копит ошибки, чтобы показать все проблемы разом
type loader struct {
	errs []error
}

func (l *loader) string(name string) string {
	v := os.Getenv(name)
	if v == "" {
		l.errs = append(l.errs, fmt.Errorf("%s: переменная не задана", name))
	}
	return v
}

// logLevel: debug, info, warn или error (регистр не важен). Неизвестный
// уровень: ошибка старта, а не тихий откат на info
func (l *loader) logLevel(name string) slog.Level {
	v := l.string(name)
	if v == "" {
		return slog.LevelInfo
	}
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(v)); err != nil {
		l.errs = append(l.errs, fmt.Errorf("%s: ожидается debug, info, warn или error, задано %q", name, v))
	}
	return lvl
}

// stringList разбирает список через запятую: пробелы вокруг элементов
// обрезаем, пустой элемент ("a,,b") и пустой список считаем ошибкой
func (l *loader) stringList(name string) []string {
	v := os.Getenv(name)
	if v == "" {
		l.errs = append(l.errs, fmt.Errorf("%s: переменная не задана", name))
		return nil
	}
	parts := strings.Split(v, ",")
	items := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			l.errs = append(l.errs, fmt.Errorf("%s: пустой элемент в списке (%q)", name, v))
			return nil
		}
		items = append(items, p)
	}
	return items
}

func (l *loader) duration(name string) time.Duration {
	v := os.Getenv(name)
	if v == "" {
		l.errs = append(l.errs, fmt.Errorf("%s: переменная не задана", name))
		return 0
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		l.errs = append(l.errs, fmt.Errorf("%s: не похоже на длительность (%q): %w", name, v, err))
		return 0
	}
	return d
}

func (l *loader) int32(name string) int32 {
	v := os.Getenv(name)
	if v == "" {
		l.errs = append(l.errs, fmt.Errorf("%s: переменная не задана", name))
		return 0
	}
	n, err := strconv.ParseInt(v, 10, 32)
	if err != nil {
		l.errs = append(l.errs, fmt.Errorf("%s: не похоже на число (%q): %w", name, v, err))
		return 0
	}
	return int32(n)
}

func (l *loader) int(name string) int {
	v := os.Getenv(name)
	if v == "" {
		l.errs = append(l.errs, fmt.Errorf("%s: переменная не задана", name))
		return 0
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		l.errs = append(l.errs, fmt.Errorf("%s: не похоже на число (%q): %w", name, v, err))
		return 0
	}
	return n
}

func Load() (Config, error) {
	l := &loader{}

	cfg := Config{
		HTTPAddr:        l.string("HTTP_ADDR"),
		GRPCAddr:        l.string("GRPC_ADDR"),
		LogLevel:        l.logLevel("LOG_LEVEL"),
		ShutdownTimeout: l.duration("SHUTDOWN_TIMEOUT"),

		DatabaseURL:             l.string("DATABASE_URL"),
		DatabaseMaxConns:        l.int32("DATABASE_MAX_CONNS"),
		DatabaseMinConns:        l.int32("DATABASE_MIN_CONNS"),
		DatabaseMaxConnLifetime: l.duration("DATABASE_MAX_CONN_LIFETIME"),
		DatabaseConnectTimeout:  l.duration("DATABASE_CONNECT_TIMEOUT"),
		DatabaseQueryTimeout:    l.duration("DATABASE_QUERY_TIMEOUT"),

		OtelServiceName:        l.string("OTEL_SERVICE_NAME"),
		OtelExporterEndpoint:   l.string("OTEL_EXPORTER_OTLP_ENDPOINT"),
		OtelExporterProtocol:   l.string("OTEL_EXPORTER_OTLP_PROTOCOL"),
		OtelResourceAttributes: l.string("OTEL_RESOURCE_ATTRIBUTES"),
		OtelTracesSampler:      l.string("OTEL_TRACES_SAMPLER"),

		PositionCheckInterval: l.duration("POSITION_CHECK_INTERVAL"),
		PositionStaleAfter:    l.duration("POSITION_STALE_AFTER"),
		PositionWorkers:       l.int("POSITION_WORKERS"),
		PositionQueueSize:     l.int("POSITION_QUEUE_SIZE"),

		PushHTTPURL:        l.string("PUSH_HTTP_URL"),
		PushRequestTimeout: l.duration("PUSH_REQUEST_TIMEOUT"),
		PushGRPCAddr:       l.string("PUSH_GRPC_ADDR"),

		BrokerBrokers:        l.stringList("BROKER_BROKERS"),
		TripEventsTopic:      l.string("TRIP_EVENTS_TOPIC"),
		TripCommandsTopic:    l.string("TRIP_COMMANDS_TOPIC"),
		TripCommandsDLQTopic: l.string("TRIP_COMMANDS_DLQ_TOPIC"),
		ConsumerGroup:        l.string("CONSUMER_GROUP"),
	}

	// Смысл проверяем, только если всё разобралось, иначе нули от ошибок
	if len(l.errs) == 0 {
		l.errs = cfg.validate()
	}
	if len(l.errs) > 0 {
		return Config{}, fmt.Errorf("конфигурация: %w", errors.Join(l.errs...))
	}

	return cfg, nil
}

func (c Config) validate() []error {
	var errs []error

	if c.ShutdownTimeout <= 0 {
		errs = append(errs, errors.New("SHUTDOWN_TIMEOUT: должен быть больше 0"))
	}
	if c.DatabaseConnectTimeout <= 0 {
		errs = append(errs, errors.New("DATABASE_CONNECT_TIMEOUT: должен быть больше 0"))
	}
	if c.DatabaseQueryTimeout <= 0 {
		errs = append(errs, errors.New("DATABASE_QUERY_TIMEOUT: должен быть больше 0"))
	}
	if c.DatabaseMaxConnLifetime <= 0 {
		errs = append(errs, errors.New("DATABASE_MAX_CONN_LIFETIME: должен быть больше 0"))
	}
	if c.DatabaseMaxConns < 1 {
		errs = append(errs, errors.New("DATABASE_MAX_CONNS: должен быть не меньше 1"))
	}
	if c.DatabaseMinConns < 0 {
		errs = append(errs, errors.New("DATABASE_MIN_CONNS: не может быть отрицательным"))
	}
	if c.DatabaseMinConns > c.DatabaseMaxConns {
		errs = append(errs, errors.New("DATABASE_MIN_CONNS: не может быть больше DATABASE_MAX_CONNS"))
	}
	if c.OtelExporterProtocol != OtelProtocolHTTP && c.OtelExporterProtocol != OtelProtocolGRPC {
		errs = append(errs, fmt.Errorf("OTEL_EXPORTER_OTLP_PROTOCOL: поддерживаются %q и %q, задано %q",
			OtelProtocolHTTP, OtelProtocolGRPC, c.OtelExporterProtocol))
	}
	if c.PositionCheckInterval <= 0 {
		errs = append(errs, errors.New("POSITION_CHECK_INTERVAL: должен быть больше 0"))
	}
	if c.PositionStaleAfter <= 0 {
		errs = append(errs, errors.New("POSITION_STALE_AFTER: должен быть больше 0"))
	}
	if c.PositionWorkers < 1 {
		errs = append(errs, errors.New("POSITION_WORKERS: должен быть не меньше 1"))
	}
	if c.PositionQueueSize < 1 {
		errs = append(errs, errors.New("POSITION_QUEUE_SIZE: должен быть не меньше 1"))
	}
	if c.PushRequestTimeout <= 0 {
		errs = append(errs, errors.New("PUSH_REQUEST_TIMEOUT: должен быть больше 0"))
	}
	if u, err := url.ParseRequestURI(c.PushHTTPURL); err != nil ||
		(u.Scheme != "http" && u.Scheme != "https") ||
		u.Host == "" {
		errs = append(errs, fmt.Errorf("PUSH_HTTP_URL: ожидается http или https URL с хостом, задано %q", c.PushHTTPURL))
	}
	return errs
}
