package addposition_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ShtyroffI/tripgo-lab/api"
	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
	"github.com/ShtyroffI/tripgo-lab/internal/http/trip/addposition"
	"github.com/ShtyroffI/tripgo-lab/internal/model"
)

func validPayload(lat, lon, recordedAt string) string {
	return `{"coordinates":{"latitude":` + lat + `,"longitude":` + lon + `},"recorded_at":"` + recordedAt + `"}`
}

func call(t *testing.T, tripID uuid.UUID, uc *Mockusecase, payload string) *httptest.ResponseRecorder {
	t.Helper()
	h := addposition.New(uc, slog.New(slog.DiscardHandler))
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/trips/"+tripID.String()+"/positions", strings.NewReader(payload))
	h.CreateTripPosition(rec, req, tripID)
	return rec
}

func TestHandler_CreateTripPosition_Created(t *testing.T) {
	t.Parallel()

	uc := NewMockusecase(gomock.NewController(t))
	tripID := uuid.New()
	recordedAt := time.Date(2026, 9, 1, 10, 5, 0, 0, time.UTC)
	wantIn := model.AddPositionInput{
		Coordinates: trip.Point{Latitude: 59.9343, Longitude: 30.3351},
		RecordedAt:  recordedAt,
	}
	uc.EXPECT().Add(gomock.Any(), tripID, wantIn).Return(trip.Position{
		ID:          15,
		TripID:      tripID,
		Coordinates: wantIn.Coordinates,
		RecordedAt:  recordedAt,
	}, nil)

	rec := call(t, tripID, uc, validPayload("59.9343", "30.3351", "2026-09-01T10:05:00Z"))

	assert.Equal(t, http.StatusCreated, rec.Code)
	assert.Equal(t, "application/json", rec.Header().Get("Content-Type"))
	var got api.TripPosition
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
	assert.Equal(t, int64(15), got.Id)
	assert.Equal(t, tripID, got.TripId)
	assert.Equal(t, 59.9343, got.Coordinates.Latitude)
	assert.Equal(t, 30.3351, got.Coordinates.Longitude)
	assert.True(t, recordedAt.Equal(got.RecordedAt))
}

func TestHandler_CreateTripPosition_ZeroCoordinatesAccepted(t *testing.T) {
	t.Parallel()

	uc := NewMockusecase(gomock.NewController(t))
	tripID := uuid.New()
	// Нулевые координаты (0, 0) допустимы: usecase должен быть вызван
	uc.EXPECT().Add(gomock.Any(), tripID, gomock.Any()).DoAndReturn(
		func(_ context.Context, _ uuid.UUID, in model.AddPositionInput) (trip.Position, error) {
			assert.InDelta(t, 0.0, in.Coordinates.Latitude, 0)
			assert.InDelta(t, 0.0, in.Coordinates.Longitude, 0)
			return trip.Position{ID: 1, TripID: tripID, Coordinates: in.Coordinates, RecordedAt: in.RecordedAt}, nil
		},
	)

	rec := call(t, tripID, uc, validPayload("0", "0", "2026-09-01T10:05:00Z"))

	assert.Equal(t, http.StatusCreated, rec.Code)
}

func TestHandler_CreateTripPosition_InvalidBody_400InvalidRequest(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		payload string
	}{
		{"not json", `not a json`},
		{"empty body", ``},
		{"json array", `[1,2,3]`},
		{"missing coordinates", `{"recorded_at":"2026-09-01T10:05:00Z"}`},
		{"null coordinates", `{"coordinates":null,"recorded_at":"2026-09-01T10:05:00Z"}`},
		{"coordinates is not an object", `{"coordinates":5,"recorded_at":"2026-09-01T10:05:00Z"}`},
		{"missing latitude", `{"coordinates":{"longitude":30.3},"recorded_at":"2026-09-01T10:05:00Z"}`},
		{"null latitude", `{"coordinates":{"latitude":null,"longitude":30.3},"recorded_at":"2026-09-01T10:05:00Z"}`},
		{"missing longitude", `{"coordinates":{"latitude":59.9},"recorded_at":"2026-09-01T10:05:00Z"}`},
		{"null longitude", `{"coordinates":{"latitude":59.9,"longitude":null},"recorded_at":"2026-09-01T10:05:00Z"}`},
		{"missing recorded_at", `{"coordinates":{"latitude":59.9,"longitude":30.3}}`},
		{"null recorded_at", `{"coordinates":{"latitude":59.9,"longitude":30.3},"recorded_at":null}`},
		{"unknown field", `{"coordinates":{"latitude":59.9,"longitude":30.3},"recorded_at":"2026-09-01T10:05:00Z","extra":1}`},
		{"invalid recorded_at format", `{"coordinates":{"latitude":59.9,"longitude":30.3},"recorded_at":"not-a-date"}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Без EXPECT: вызов usecase провалит тест
			uc := NewMockusecase(gomock.NewController(t))

			rec := call(t, uuid.New(), uc, tt.payload)

			assert.Equal(t, http.StatusBadRequest, rec.Code)
			assert.Equal(t, "application/problem+json", rec.Header().Get("Content-Type"))
			assert.Contains(t, rec.Body.String(), `"code":"invalid_request"`)
		})
	}
}

func TestHandler_CreateTripPosition_UsecaseErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		err        error
		wantStatus int
		wantCode   string
	}{
		{
			"validation error returns 400 invalid_request",
			&trip.ValidationError{Field: "coordinates.latitude", Reason: "must be between -90 and 90"},
			http.StatusBadRequest,
			"invalid_request",
		},
		{
			"missing trip returns 404 trip_not_found",
			trip.ErrTripNotFound,
			http.StatusNotFound,
			"trip_not_found",
		},
		{
			"completed trip returns 409 trip_completed",
			trip.ErrTripCompleted,
			http.StatusConflict,
			"trip_completed",
		},
		{
			"repository error returns 500 without details",
			errors.New("connection refused to 10.0.0.1"),
			http.StatusInternalServerError,
			"internal_error",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			uc := NewMockusecase(gomock.NewController(t))
			tripID := uuid.New()
			uc.EXPECT().Add(gomock.Any(), tripID, gomock.Any()).Return(trip.Position{}, tt.err)

			rec := call(t, tripID, uc, validPayload("59.9343", "30.3351", "2026-09-01T10:05:00Z"))

			assert.Equal(t, tt.wantStatus, rec.Code)
			assert.Equal(t, "application/problem+json", rec.Header().Get("Content-Type"))
			assert.Contains(t, rec.Body.String(), `"code":"`+tt.wantCode+`"`)
			assert.NotContains(t, rec.Body.String(), "connection refused")
			assert.NotContains(t, rec.Body.String(), "10.0.0.1")
		})
	}
}
