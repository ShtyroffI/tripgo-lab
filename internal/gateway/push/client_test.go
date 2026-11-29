package push_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/ShtyroffI/tripgo-lab/internal/gateway/push"
)

func TestRequestPosition_Accepted(t *testing.T) {
	tripID := uuid.New()
	driverID := uuid.New()

	var (
		gotMethod      string
		gotPath        string
		gotContentType string
		gotBody        struct {
			RequestID   string            `json:"request_id"`
			RecipientID string            `json:"recipient_id"`
			Kind        string            `json:"kind"`
			Data        map[string]string `json:"data"`
		}
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotContentType = r.Header.Get("Content-Type")
		err := json.NewDecoder(r.Body).Decode(&gotBody)
		require.NoError(t, err)

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"message_id":"msg-1","accepted_at":"2026-01-01T00:00:00Z"}`))
	}))
	defer srv.Close()

	client := push.New(push.Config{
		BaseURL: srv.URL + "/",
		Timeout: time.Second,
	})
	defer client.Close()

	err := client.RequestPosition(context.Background(), tripID, driverID)
	require.NoError(t, err)

	assert.Equal(t, http.MethodPost, gotMethod)
	assert.Equal(t, "/api/v1/push", gotPath)
	assert.Equal(t, "application/json", gotContentType)
	assert.NotEmpty(t, gotBody.RequestID)
	assert.Equal(t, driverID.String(), gotBody.RecipientID)
	assert.Equal(t, "REQUEST_POSITION", gotBody.Kind)
	assert.Equal(t, map[string]string{"trip_id": tripID.String()}, gotBody.Data)
}

func TestRequestPosition_BadRequest(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer srv.Close()

	client := push.New(push.Config{
		BaseURL: srv.URL,
		Timeout: time.Second,
	})
	defer client.Close()

	err := client.RequestPosition(context.Background(), uuid.New(), uuid.New())
	require.Error(t, err)

	var httpErr *push.HTTPError
	require.ErrorAs(t, err, &httpErr)
	assert.Equal(t, http.StatusBadRequest, httpErr.StatusCode)
	assert.Zero(t, httpErr.RetryAfter)
	assert.True(t, httpErr.IsClientError())
	assert.False(t, httpErr.IsServerError())
	assert.Contains(t, httpErr.Error(), "400")
}

func TestRequestPosition_TooManyRequestsWithRetryAfter(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "5")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer srv.Close()

	client := push.New(push.Config{
		BaseURL: srv.URL,
		Timeout: time.Second,
	})
	defer client.Close()

	err := client.RequestPosition(context.Background(), uuid.New(), uuid.New())
	require.Error(t, err)

	var httpErr *push.HTTPError
	require.ErrorAs(t, err, &httpErr)
	assert.Equal(t, http.StatusTooManyRequests, httpErr.StatusCode)
	assert.Equal(t, 5*time.Second, httpErr.RetryAfter)
	assert.True(t, httpErr.IsClientError())
	assert.False(t, httpErr.IsServerError())
	assert.Contains(t, httpErr.Error(), "5s")
}

func TestRequestPosition_ServiceUnavailableSingleAttempt(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	client := push.New(push.Config{
		BaseURL: srv.URL,
		Timeout: time.Second,
	})
	defer client.Close()

	err := client.RequestPosition(context.Background(), uuid.New(), uuid.New())
	require.Error(t, err)

	var httpErr *push.HTTPError
	require.ErrorAs(t, err, &httpErr)
	assert.Equal(t, http.StatusServiceUnavailable, httpErr.StatusCode)
	assert.False(t, httpErr.IsClientError())
	assert.True(t, httpErr.IsServerError())
	assert.Equal(t, int32(1), attempts.Load())
}

func TestRequestPosition_TransportErrors(t *testing.T) {
	t.Run("закрытый сервер", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusAccepted)
		}))
		srv.Close()

		client := push.New(push.Config{
			BaseURL: srv.URL,
			Timeout: time.Second,
		})
		defer client.Close()

		err := client.RequestPosition(context.Background(), uuid.New(), uuid.New())
		require.Error(t, err)

		var httpErr *push.HTTPError
		assert.False(t, errors.As(err, &httpErr))
	})

	t.Run("таймаут клиента", func(t *testing.T) {
		done := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
			case <-done:
			}
		}))
		defer srv.Close()
		defer close(done)

		client := push.New(push.Config{
			BaseURL: srv.URL,
			Timeout: 30 * time.Millisecond,
		})
		defer client.Close()

		err := client.RequestPosition(context.Background(), uuid.New(), uuid.New())
		require.Error(t, err)

		var httpErr *push.HTTPError
		assert.False(t, errors.As(err, &httpErr))
	})
}

func TestRequestPosition_TracingAndContextPropagation(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	prop := propagation.TraceContext{}

	var gotTraceparent string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTraceparent = r.Header.Get("traceparent")
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	client := push.New(push.Config{
		BaseURL:        srv.URL,
		Timeout:        time.Second,
		TracerProvider: tp,
		Propagator:     prop,
	})
	defer client.Close()

	ctx, parentSpan := tp.Tracer("test").Start(context.Background(), "parent")
	err := client.RequestPosition(ctx, uuid.New(), uuid.New())
	parentSpan.End()
	require.NoError(t, err)

	parentSC := parentSpan.SpanContext()
	require.NotEmpty(t, gotTraceparent)
	assert.True(t, strings.Contains(gotTraceparent, parentSC.TraceID().String()))

	ended := spans.Ended()
	var clientSpan sdktrace.ReadOnlySpan
	for _, sp := range ended {
		if sp.Name() == "POST /api/v1/push" {
			clientSpan = sp
			break
		}
	}
	require.NotNil(t, clientSpan)
	assert.Equal(t, trace.SpanKindClient, clientSpan.SpanKind())
	assert.Equal(t, parentSC.TraceID(), clientSpan.SpanContext().TraceID())
	assert.Equal(t, parentSC.SpanID(), clientSpan.Parent().SpanID())
}

func TestClient_Close(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	client := push.New(push.Config{
		BaseURL: srv.URL,
		Timeout: time.Second,
	})

	require.NoError(t, client.RequestPosition(context.Background(), uuid.New(), uuid.New()))
	assert.NotPanics(t, client.Close)
}
