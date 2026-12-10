package create_test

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

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
	tripv1 "github.com/ShtyroffI/tripgo-lab/internal/generated/trip/v1"
	"github.com/ShtyroffI/tripgo-lab/internal/grpc/trip/create"
	"github.com/ShtyroffI/tripgo-lab/internal/model"
)

func newHandler(t *testing.T) (*create.Handler, *Mockusecase) {
	t.Helper()
	uc := NewMockusecase(gomock.NewController(t))
	return create.New(uc, slog.New(slog.DiscardHandler)), uc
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

func validRequest() *tripv1.CreateTripRequest {
	return &tripv1.CreateTripRequest{
		UserId:     uuid.New().String(),
		DriverId:   uuid.New().String(),
		StartPoint: &tripv1.Coordinates{Latitude: 1, Longitude: 2},
		EndPoint:   &tripv1.Coordinates{Latitude: 3, Longitude: 4},
		Price:      700,
	}
}

func TestHandler_CreateTrip_Success(t *testing.T) {
	t.Parallel()

	h, uc := newHandler(t)
	req := validRequest()
	wantIn := model.CreateTripInput{
		UserID:   uuid.MustParse(req.GetUserId()),
		DriverID: uuid.MustParse(req.GetDriverId()),
		Start:    trip.Point{Latitude: 1, Longitude: 2},
		End:      trip.Point{Latitude: 3, Longitude: 4},
		Price:    700,
	}
	started := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	id := uuid.New()
	uc.EXPECT().Create(gomock.Any(), wantIn).Return(trip.Trip{
		ID: id, UserID: wantIn.UserID, DriverID: wantIn.DriverID, Start: wantIn.Start, End: wantIn.End,
		Price: 700, Status: trip.StatusActive, StartedAt: started,
	}, nil)

	got, err := h.CreateTrip(t.Context(), req)

	require.NoError(t, err)
	assert.Equal(t, id.String(), got.GetId())
	assert.Equal(t, req.GetUserId(), got.GetUserId())
	assert.Equal(t, req.GetDriverId(), got.GetDriverId())
	assert.Equal(t, int64(700), got.GetPrice())
	assert.Equal(t, tripv1.TripStatus_TRIP_STATUS_ACTIVE, got.GetStatus())
	assert.Equal(t, 1.0, got.GetStartPoint().GetLatitude())
	assert.Equal(t, 4.0, got.GetEndPoint().GetLongitude())
	assert.True(t, started.Equal(got.GetStartedAt().AsTime()))
	assert.Nil(t, got.GetFinishedAt())
}

func TestHandler_CreateTrip_UsecaseErrors(t *testing.T) {
	t.Parallel()

	for _, tt := range usecaseErrors {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h, uc := newHandler(t)
			uc.EXPECT().Create(gomock.Any(), gomock.Any()).Return(trip.Trip{}, tt.err)

			got, err := h.CreateTrip(t.Context(), validRequest())

			assert.Nil(t, got)
			assertStatus(t, err, tt.wantCode)
		})
	}
}

func TestHandler_CreateTrip_TransportErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		mutate func(*tripv1.CreateTripRequest)
	}{
		{"empty user_id", func(r *tripv1.CreateTripRequest) { r.UserId = "" }},
		{"bad user_id", func(r *tripv1.CreateTripRequest) { r.UserId = "not-a-uuid" }},
		{"bad driver_id", func(r *tripv1.CreateTripRequest) { r.DriverId = "123" }},
		{"nil start_point", func(r *tripv1.CreateTripRequest) { r.StartPoint = nil }},
		{"nil end_point", func(r *tripv1.CreateTripRequest) { r.EndPoint = nil }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h, _ := newHandler(t) // usecase не должен вызываться: нет EXPECT
			req := validRequest()
			tt.mutate(req)

			got, err := h.CreateTrip(t.Context(), req)

			assert.Nil(t, got)
			assertStatus(t, err, codes.InvalidArgument)
		})
	}
}
