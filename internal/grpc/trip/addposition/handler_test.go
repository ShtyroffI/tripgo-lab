package addposition_test

import (
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
	tripv1 "github.com/ShtyroffI/tripgo-lab/internal/generated/trip/v1"
	"github.com/ShtyroffI/tripgo-lab/internal/grpc/trip/addposition"
	"github.com/ShtyroffI/tripgo-lab/internal/model"
)

func newHandler(t *testing.T) (*addposition.Handler, *Mockusecase) {
	t.Helper()
	uc := NewMockusecase(gomock.NewController(t))
	return addposition.New(uc, slog.New(slog.DiscardHandler)), uc
}

var usecaseErrors = []struct {
	name     string
	err      error
	wantCode codes.Code
}{
	{"validation error", &trip.ValidationError{Field: "price", Reason: "must be >= 0"}, codes.InvalidArgument},
	{"trip not found", trip.ErrTripNotFound, codes.NotFound},
	{"trip completed", trip.ErrTripCompleted, codes.FailedPrecondition},
	{"driver busy", trip.ErrDriverBusy, codes.AlreadyExists},
	{"wrapped sentinel", fmt.Errorf("usecase: %w", trip.ErrTripNotFound), codes.NotFound},
	{"unknown error", errors.New("pq: password=secret"), codes.Internal},
}

func assertStatus(t *testing.T, err error, want codes.Code) {
	t.Helper()
	require.Error(t, err)
	assert.Equal(t, want, status.Code(err))
	if want == codes.Internal {
		assert.Equal(t, "internal error", status.Convert(err).Message())
		assert.NotContains(t, err.Error(), "secret")
	}
}

var recordedAt = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

func validRequest(tripID uuid.UUID) *tripv1.AddPositionRequest {
	return &tripv1.AddPositionRequest{
		TripId:      tripID.String(),
		Coordinates: &tripv1.Coordinates{Latitude: 55.5, Longitude: 37.5},
		RecordedAt:  timestamppb.New(recordedAt),
	}
}

func TestHandler_AddPosition_Success(t *testing.T) {
	t.Parallel()

	h, uc := newHandler(t)
	tripID := uuid.New()
	wantIn := model.AddPositionInput{Coordinates: trip.Point{Latitude: 55.5, Longitude: 37.5}, RecordedAt: recordedAt}
	uc.EXPECT().Add(gomock.Any(), tripID, wantIn).Return(trip.Position{
		ID: 42, TripID: tripID, Coordinates: wantIn.Coordinates, RecordedAt: recordedAt,
	}, nil)

	got, err := h.AddPosition(t.Context(), validRequest(tripID))

	require.NoError(t, err)
	assert.Equal(t, int64(42), got.GetId())
	assert.Equal(t, tripID.String(), got.GetTripId())
	assert.Equal(t, 55.5, got.GetCoordinates().GetLatitude())
	assert.Equal(t, 37.5, got.GetCoordinates().GetLongitude())
	assert.True(t, recordedAt.Equal(got.GetRecordedAt().AsTime()))
}

func TestHandler_AddPosition_UsecaseErrors(t *testing.T) {
	t.Parallel()

	for _, tt := range usecaseErrors {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h, uc := newHandler(t)
			tripID := uuid.New()
			uc.EXPECT().Add(gomock.Any(), tripID, gomock.Any()).Return(trip.Position{}, tt.err)

			got, err := h.AddPosition(t.Context(), validRequest(tripID))

			assert.Nil(t, got)
			assertStatus(t, err, tt.wantCode)
		})
	}
}

func TestHandler_AddPosition_TransportErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		mutate func(*tripv1.AddPositionRequest)
	}{
		{"empty trip_id", func(r *tripv1.AddPositionRequest) { r.TripId = "" }},
		{"bad trip_id", func(r *tripv1.AddPositionRequest) { r.TripId = "not-a-uuid" }},
		{"nil coordinates", func(r *tripv1.AddPositionRequest) { r.Coordinates = nil }},
		{"nil recorded_at", func(r *tripv1.AddPositionRequest) { r.RecordedAt = nil }},
		{"invalid recorded_at", func(r *tripv1.AddPositionRequest) { r.RecordedAt = &timestamppb.Timestamp{Seconds: 1 << 40} }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h, _ := newHandler(t) // usecase не должен вызываться: нет EXPECT
			req := validRequest(uuid.New())
			tt.mutate(req)

			got, err := h.AddPosition(t.Context(), req)

			assert.Nil(t, got)
			assertStatus(t, err, codes.InvalidArgument)
		})
	}
}
