package listpositions_test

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
	"github.com/ShtyroffI/tripgo-lab/internal/grpc/trip/listpositions"
)

func newHandler(t *testing.T) (*listpositions.Handler, *Mockusecase) {
	t.Helper()
	uc := NewMockusecase(gomock.NewController(t))
	return listpositions.New(uc, slog.New(slog.DiscardHandler)), uc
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

func TestHandler_ListPositions_Success(t *testing.T) {
	t.Parallel()

	h, uc := newHandler(t)
	tripID := uuid.New()
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	uc.EXPECT().List(gomock.Any(), tripID).Return([]trip.Position{
		{ID: 1, TripID: tripID, Coordinates: trip.Point{Latitude: 1, Longitude: 2}, RecordedAt: at},
		{ID: 2, TripID: tripID, Coordinates: trip.Point{Latitude: 3, Longitude: 4}, RecordedAt: at.Add(time.Minute)},
	}, nil)

	got, err := h.ListPositions(t.Context(), &tripv1.ListPositionsRequest{TripId: tripID.String()})

	require.NoError(t, err)
	require.Len(t, got.GetPositions(), 2)
	assert.Equal(t, int64(1), got.GetPositions()[0].GetId())
	assert.Equal(t, tripID.String(), got.GetPositions()[0].GetTripId())
	assert.Equal(t, 2.0, got.GetPositions()[0].GetCoordinates().GetLongitude())
	assert.True(t, at.Equal(got.GetPositions()[0].GetRecordedAt().AsTime()))
	assert.Equal(t, int64(2), got.GetPositions()[1].GetId())
}

func TestHandler_ListPositions_Empty(t *testing.T) {
	t.Parallel()

	h, uc := newHandler(t)
	tripID := uuid.New()
	uc.EXPECT().List(gomock.Any(), tripID).Return(nil, nil)

	got, err := h.ListPositions(t.Context(), &tripv1.ListPositionsRequest{TripId: tripID.String()})

	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Empty(t, got.GetPositions())
}

func TestHandler_ListPositions_UsecaseErrors(t *testing.T) {
	t.Parallel()

	for _, tt := range usecaseErrors {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			h, uc := newHandler(t)
			tripID := uuid.New()
			uc.EXPECT().List(gomock.Any(), tripID).Return(nil, tt.err)

			got, err := h.ListPositions(t.Context(), &tripv1.ListPositionsRequest{TripId: tripID.String()})

			assert.Nil(t, got)
			assertStatus(t, err, tt.wantCode)
		})
	}
}

func TestHandler_ListPositions_BadTripID(t *testing.T) {
	t.Parallel()

	for _, id := range []string{"", "not-a-uuid"} {
		h, _ := newHandler(t)

		got, err := h.ListPositions(t.Context(), &tripv1.ListPositionsRequest{TripId: id})

		assert.Nil(t, got)
		assertStatus(t, err, codes.InvalidArgument)
	}
}
