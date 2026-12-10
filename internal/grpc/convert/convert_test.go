package convert_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
	tripv1 "github.com/ShtyroffI/tripgo-lab/internal/generated/trip/v1"
	"github.com/ShtyroffI/tripgo-lab/internal/grpc/convert"
	"github.com/ShtyroffI/tripgo-lab/internal/grpc/grpcerror"
)

func TestUUID(t *testing.T) {
	t.Parallel()

	id := uuid.New()
	got, err := convert.UUID("trip_id", id.String())
	require.NoError(t, err)
	assert.Equal(t, id, got)

	for _, s := range []string{"", "not-a-uuid", "123"} {
		_, err := convert.UUID("trip_id", s)
		var ie *grpcerror.InvalidArgumentError
		require.ErrorAs(t, err, &ie, s)
		assert.Equal(t, "trip_id", ie.Field)
	}
}

func TestPoint(t *testing.T) {
	t.Parallel()

	got, err := convert.Point("start_point", &tripv1.Coordinates{Latitude: 1.5, Longitude: -2.5})
	require.NoError(t, err)
	assert.Equal(t, trip.Point{Latitude: 1.5, Longitude: -2.5}, got)

	// настоящий ноль допустим
	got, err = convert.Point("start_point", &tripv1.Coordinates{})
	require.NoError(t, err)
	assert.Equal(t, trip.Point{}, got)

	_, err = convert.Point("start_point", nil)
	var ie *grpcerror.InvalidArgumentError
	require.ErrorAs(t, err, &ie)
	assert.Equal(t, "start_point", ie.Field)
}

func TestCoordinates(t *testing.T) {
	t.Parallel()

	got := convert.Coordinates(trip.Point{Latitude: 3, Longitude: 4})
	assert.Equal(t, 3.0, got.GetLatitude())
	assert.Equal(t, 4.0, got.GetLongitude())
}

func TestTime(t *testing.T) {
	t.Parallel()

	want := time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC)
	got, err := convert.Time("recorded_at", timestamppb.New(want))
	require.NoError(t, err)
	assert.True(t, want.Equal(got))
	assert.Equal(t, time.UTC, got.Location())

	// нулевой Timestamp (эпоха) валиден, домен сам решит, что с ним делать
	got, err = convert.Time("recorded_at", &timestamppb.Timestamp{})
	require.NoError(t, err)
	assert.True(t, time.Unix(0, 0).Equal(got))

	invalid := []*timestamppb.Timestamp{
		nil,
		{Seconds: 1 << 40},
		{Seconds: 1, Nanos: -1},
		{Seconds: 1, Nanos: 1_000_000_000},
	}
	for _, ts := range invalid {
		_, err := convert.Time("recorded_at", ts)
		var ie *grpcerror.InvalidArgumentError
		require.ErrorAs(t, err, &ie, "%v", ts)
		assert.Equal(t, "recorded_at", ie.Field)
	}
}

func TestStatus(t *testing.T) {
	t.Parallel()

	assert.Equal(t, tripv1.TripStatus_TRIP_STATUS_ACTIVE, convert.Status(trip.StatusActive))
	assert.Equal(t, tripv1.TripStatus_TRIP_STATUS_COMPLETED, convert.Status(trip.StatusCompleted))
	assert.Equal(t, tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED, convert.Status(trip.Status("weird")))
	assert.Equal(t, tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED, convert.Status(""))
}

func TestTrip(t *testing.T) {
	t.Parallel()

	started := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	finished := started.Add(time.Hour).In(time.FixedZone("x", 3*3600))
	last := started.Add(time.Minute)
	src := trip.Trip{
		ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(),
		Start: trip.Point{Latitude: 1, Longitude: 2}, End: trip.Point{Latitude: 3, Longitude: 4},
		Price: 700, Status: trip.StatusCompleted,
		StartedAt: started, FinishedAt: &finished, LastPositionAt: &last,
	}

	got := convert.Trip(src)

	assert.Equal(t, src.ID.String(), got.GetId())
	assert.Equal(t, src.UserID.String(), got.GetUserId())
	assert.Equal(t, src.DriverID.String(), got.GetDriverId())
	assert.Equal(t, 1.0, got.GetStartPoint().GetLatitude())
	assert.Equal(t, 4.0, got.GetEndPoint().GetLongitude())
	assert.Equal(t, int64(700), got.GetPrice())
	assert.Equal(t, tripv1.TripStatus_TRIP_STATUS_COMPLETED, got.GetStatus())
	assert.True(t, started.Equal(got.GetStartedAt().AsTime()))
	assert.True(t, finished.Equal(got.GetFinishedAt().AsTime()))
	assert.True(t, last.Equal(got.GetLastPositionAt().AsTime()))
}

func TestTrip_NilTimes(t *testing.T) {
	t.Parallel()

	got := convert.Trip(trip.Trip{Status: trip.StatusActive})

	assert.Nil(t, got.GetFinishedAt())
	assert.Nil(t, got.GetLastPositionAt())
	// StartedAt задан всегда, даже при нулевом времени
	require.NotNil(t, got.GetStartedAt())
	assert.True(t, time.Time{}.Equal(got.GetStartedAt().AsTime()))
	assert.Equal(t, tripv1.TripStatus_TRIP_STATUS_ACTIVE, got.GetStatus())
}

func TestPosition(t *testing.T) {
	t.Parallel()

	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	tripID := uuid.New()

	got := convert.Position(trip.Position{ID: 9, TripID: tripID, Coordinates: trip.Point{Latitude: 5, Longitude: 6}, RecordedAt: at})

	assert.Equal(t, int64(9), got.GetId())
	assert.Equal(t, tripID.String(), got.GetTripId())
	assert.Equal(t, 5.0, got.GetCoordinates().GetLatitude())
	assert.Equal(t, 6.0, got.GetCoordinates().GetLongitude())
	assert.True(t, at.Equal(got.GetRecordedAt().AsTime()))
}

func TestPositions(t *testing.T) {
	t.Parallel()

	empty := convert.Positions(nil)
	assert.NotNil(t, empty)
	assert.Empty(t, empty)

	got := convert.Positions([]trip.Position{{ID: 1}, {ID: 2}})
	require.Len(t, got, 2)
	assert.Equal(t, int64(1), got[0].GetId())
	assert.Equal(t, int64(2), got[1].GetId())
}
