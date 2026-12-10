package push

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

const (
	pushPath            = "/api/v1/push"
	kindRequestPosition = "REQUEST_POSITION"
	// Ограничиваем дочитывание тела ответа перед закрытием, чтобы переиспользовать TCP-соединение
	// и не зависнуть на слишком большом ответе
	maxDrainBytes = 4 << 10
)

// Config задаёт параметры HTTP-клиента для Push Service
type Config struct {
	BaseURL        string
	Timeout        time.Duration
	TracerProvider trace.TracerProvider
	Propagator     propagation.TextMapPropagator
}

// HTTPError описывает неуспешный HTTP-ответ от Push Service (4xx/5xx),
// отличая его от сетевых и транспортных ошибок
type HTTPError struct {
	StatusCode int
	RetryAfter time.Duration
}

// Error возвращает человекочитаемое описание HTTP-ошибки
func (e *HTTPError) Error() string {
	if e.RetryAfter > 0 {
		return fmt.Sprintf("push service returned status %d (retry after %s)", e.StatusCode, e.RetryAfter)
	}
	return fmt.Sprintf("push service returned status %d", e.StatusCode)
}

// IsClientError сообщает, является ли ответ ошибкой клиента (4xx)
func (e *HTTPError) IsClientError() bool {
	return e.StatusCode >= http.StatusBadRequest && e.StatusCode < http.StatusInternalServerError
}

// IsServerError сообщает, является ли ответ ошибкой сервера (5xx)
func (e *HTTPError) IsServerError() bool {
	return e.StatusCode >= http.StatusInternalServerError
}

// Client выполняет HTTP-запросы к Push Service
type Client struct {
	httpClient *http.Client
	baseURL    string
}

type pushRequest struct {
	RequestID   string            `json:"request_id"`
	RecipientID string            `json:"recipient_id"`
	Kind        string            `json:"kind"`
	Data        map[string]string `json:"data,omitempty"`
}

// New создаёт HTTP-клиент для Push Service с изолированным транспортом и OTel-трейсингом
func New(cfg Config) *Client {
	tp := cfg.TracerProvider
	if tp == nil {
		tp = tracenoop.NewTracerProvider()
	}

	prop := cfg.Propagator
	if prop == nil {
		prop = propagation.TraceContext{}
	}

	var base *http.Transport
	if defaultTransport, ok := http.DefaultTransport.(*http.Transport); ok {
		base = defaultTransport.Clone()
		base.MaxIdleConnsPerHost = 16
	} else {
		base = &http.Transport{
			DialContext: (&net.Dialer{
				Timeout:   5 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			TLSHandshakeTimeout: 5 * time.Second,
			IdleConnTimeout:     90 * time.Second,
			MaxIdleConnsPerHost: 16,
		}
	}

	// Метрики HTTP-клиента отключаем: в сервисе используются только целевые метрики и трейсы
	transport := otelhttp.NewTransport(
		base,
		otelhttp.WithTracerProvider(tp),
		otelhttp.WithPropagators(prop),
		otelhttp.WithMeterProvider(metricnoop.NewMeterProvider()),
		otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string {
			return r.Method + " " + pushPath
		}),
	)

	return &Client{
		httpClient: &http.Client{
			Timeout:   cfg.Timeout,
			Transport: transport,
		},
		baseURL: strings.TrimRight(cfg.BaseURL, "/"),
	}
}

// Close закрывает простаивающие соединения пула HTTP-клиента
func (c *Client) Close() {
	c.httpClient.CloseIdleConnections()
}

// RequestPosition отправляет команду REQUEST_POSITION водителю для указанной поездки
func (c *Client) RequestPosition(ctx context.Context, tripID, driverID uuid.UUID) error {
	payload := pushRequest{
		RequestID:   uuid.NewString(),
		RecipientID: driverID.String(),
		Kind:        kindRequestPosition,
		Data: map[string]string{
			"trip_id": tripID.String(),
		},
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal push request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+pushPath, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build push request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	// Выполняем ровно одну попытку без ретраев: политикой повторов управляет вызывающий слой
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("send push request: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxDrainBytes))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode == http.StatusAccepted {
		return nil
	}

	return &HTTPError{
		StatusCode: resp.StatusCode,
		RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After")),
	}
}

func parseRetryAfter(raw string) time.Duration {
	if raw == "" {
		return 0
	}
	seconds, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || seconds <= 0 {
		return 0
	}
	return time.Duration(seconds) * time.Second
}
