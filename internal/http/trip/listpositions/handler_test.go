package listpositions_test

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ShtyroffI/tripgo-lab/api"
	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
	"github.com/ShtyroffI/tripgo-lab/internal/http/trip/listpositions"
)

func call(t *testing.T, id uuid.UUID, uc *Mockusecase) *httptest.ResponseRecorder {
	t.Helper()
	h := listpositions.New(uc, slog.New(slog.DiscardHandler))
	rec := httptest.NewRecorder()
	h.ListTripPositions(rec, httptest.NewRequest(http.MethodGet, "/api/v1/trips/"+id.String()+"/positions", nil), id)
	return rec
}

func TestHandler_ListTripPositions_Empty(t *testing.T) {
	t.Parallel()

	uc := NewMockusecase(gomock.NewController(t))
	tripID := uuid.New()
	uc.EXPECT().List(gomock.Any(), tripID).Return([]trip.Position{}, nil)

	rec := call(t, tripID, uc)

	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "application/json", rec.Header().Get("Content-Type"))
	assert.JSONEq(t, `{"positions":[]}`, rec.Body.String())
}

func TestHandler_ListTripPositions_NonEmpty(t *testing.T) {
	t.Parallel()

	uc := NewMockusecase(gomock.NewController(t))
	tripID := uuid.New()
	t1 := time.Date(2026, 9, 1, 10, 5, 0, 0, time.UTC)
	t2 := t1.Add(time.Minute)
	want := []trip.Position{
		{ID: 1, TripID: tripID, Coordinates: trip.Point{Latitude: 59.93, Longitude: 30.31}, RecordedAt: t1},
		{ID: 2, TripID: tripID, Coordinates: trip.Point{Latitude: 59.94, Longitude: 30.32}, RecordedAt: t2},
	}
	uc.EXPECT().List(gomock.Any(), tripID).Return(want, nil)

	rec := call(t, tripID, uc)

	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "application/json", rec.Header().Get("Content-Type"))
	var got api.TripPositionsResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
	require.Len(t, got.Positions, 2)
	assert.Equal(t, int64(1), got.Positions[0].Id)
	assert.Equal(t, tripID, got.Positions[0].TripId)
	assert.Equal(t, 59.93, got.Positions[0].Coordinates.Latitude)
	assert.True(t, t1.Equal(got.Positions[0].RecordedAt))
	assert.Equal(t, int64(2), got.Positions[1].Id)
	assert.True(t, t2.Equal(got.Positions[1].RecordedAt))
}

func TestHandler_ListTripPositions_Errors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		err        error
		wantStatus int
		wantCode   string
	}{
		{"missing trip returns 404 trip_not_found", trip.ErrTripNotFound, http.StatusNotFound, "trip_not_found"},
		{"repository error returns 500 without details", errors.New("pq: password=secret"), http.StatusInternalServerError, "internal_error"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			uc := NewMockusecase(gomock.NewController(t))
			tripID := uuid.New()
			uc.EXPECT().List(gomock.Any(), tripID).Return(nil, tt.err)

			rec := call(t, tripID, uc)

			assert.Equal(t, tt.wantStatus, rec.Code)
			assert.Equal(t, "application/problem+json", rec.Header().Get("Content-Type"))
			assert.Contains(t, rec.Body.String(), `"code":"`+tt.wantCode+`"`)
			assert.NotContains(t, rec.Body.String(), "secret")
			assert.NotContains(t, rec.Body.String(), "pq:")
		})
	}
}
