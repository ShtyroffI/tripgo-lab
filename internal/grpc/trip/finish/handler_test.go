package finish_test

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
	"github.com/ShtyroffI/tripgo-lab/internal/grpc/trip/finish"
)

func newHandler(t *testing.T) (*finish.Handler, *Mockusecase) {
	t.Helper()
	uc := NewMockusecase(gomock.NewController(t))
	return finish.New(uc, slog.New(slog.DiscardHandler)), uc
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

func TestHandler_FinishTrip_Success(t *testing.T) {
	t.Parallel()

	h, uc := newHandler(t)
	id := uuid.New()
	finished := time.Date(2026, 1, 2, 4, 4, 5, 0, time.UTC)
	want := trip.Trip{
		ID: id, UserID: uuid.New(), DriverID: uuid.New(), Price: 700,
		Start:      trip.Point{Latitude: 1, Longitude: 2},
		End:        trip.Point{Latitude: 3, Longitude: 4},
		Status:     trip.StatusCompleted,
		StartedAt:  time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		FinishedAt: &finished,
	}
	uc.EXPECT().Finish(gomock.Any(), id).Return(want, nil)

	got, err := h.FinishTrip(t.Context(), &tripv1.FinishTripRequest{TripId: id.String()})

	require.NoError(t, err)
	assert.Equal(t, id.String(), got.GetId())
	assert.Equal(t, want.UserID.String(), got.GetUserId())
	assert.Equal(t, want.DriverID.String(), got.GetDriverId())
	assert.Equal(t, int64(700), got.GetPrice())
	assert.Equal(t, tripv1.TripStatus_TRIP_STATUS_COMPLETED, got.GetStatus())
	assert.Equal(t, 3.0, got.GetEndPoint().GetLatitude())
	assert.True(t, want.StartedAt.Equal(got.GetStartedAt().AsTime()))
	assert.True(t, finished.Equal(got.GetFinishedAt().AsTime()))
	assert.Nil(t, got.GetLastPositionAt())
}

func TestHandler_FinishTrip_UsecaseErrors(t *testing.T) {
	t.Parallel()

	for _, tt := range usecaseErrors {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h, uc := newHandler(t)
			id := uuid.New()
			uc.EXPECT().Finish(gomock.Any(), id).Return(trip.Trip{}, tt.err)

			got, err := h.FinishTrip(t.Context(), &tripv1.FinishTripRequest{TripId: id.String()})

			assert.Nil(t, got)
			assertStatus(t, err, tt.wantCode)
		})
	}
}

func TestHandler_FinishTrip_BadTripID(t *testing.T) {
	t.Parallel()

	for _, id := range []string{"", "not-a-uuid"} {
		h, _ := newHandler(t) // usecase не должен вызываться: нет EXPECT

		got, err := h.FinishTrip(t.Context(), &tripv1.FinishTripRequest{TripId: id})

		assert.Nil(t, got)
		assertStatus(t, err, codes.InvalidArgument)
	}
}
