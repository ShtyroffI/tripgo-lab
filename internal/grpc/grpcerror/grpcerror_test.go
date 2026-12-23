package grpcerror_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
	"github.com/ShtyroffI/tripgo-lab/internal/grpc/grpcerror"
)

const msgNotFound = "trip not found"

func TestStatus(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		err      error
		wantCode codes.Code
		wantMsg  string
	}{
		{"validation error", &trip.ValidationError{Field: "price", Reason: "must be >= 0"}, codes.InvalidArgument, "price: must be >= 0"},
		{"wrapped validation error", fmt.Errorf("create: %w", &trip.ValidationError{Field: "user_id", Reason: "must not be empty"}), codes.InvalidArgument, "user_id: must not be empty"},
		{"transport parse error", &grpcerror.InvalidArgumentError{Field: "trip_id", Detail: "must be a UUID"}, codes.InvalidArgument, "trip_id: must be a UUID"},
		{"wrapped transport parse error", fmt.Errorf("decode: %w", &grpcerror.InvalidArgumentError{Field: "x", Detail: "bad"}), codes.InvalidArgument, "x: bad"},
		{"trip not found", trip.ErrTripNotFound, codes.NotFound, msgNotFound},
		{"wrapped trip not found", fmt.Errorf("get: %w", trip.ErrTripNotFound), codes.NotFound, msgNotFound},
		{"trip completed", trip.ErrTripCompleted, codes.FailedPrecondition, "operation is not allowed for a completed trip"},
		{"wrapped trip completed", fmt.Errorf("finish: %w", trip.ErrTripCompleted), codes.FailedPrecondition, "operation is not allowed for a completed trip"},
		{"driver busy", trip.ErrDriverBusy, codes.AlreadyExists, "driver already has an active trip"},
		{"wrapped driver busy", fmt.Errorf("save: %w", trip.ErrDriverBusy), codes.AlreadyExists, "driver already has an active trip"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var buf bytes.Buffer
			log := slog.New(slog.NewJSONHandler(&buf, nil))

			err := grpcerror.Status(context.Background(), log, tt.err)

			require.Error(t, err)
			assert.Equal(t, tt.wantCode, status.Code(err))
			assert.Equal(t, tt.wantMsg, status.Convert(err).Message())
			assert.Empty(t, buf.String(), "известные ошибки не логируются")
		})
	}
}

func TestStatus_Nil(t *testing.T) {
	t.Parallel()

	assert.NoError(t, grpcerror.Status(context.Background(), slog.New(slog.DiscardHandler), nil))
}

func TestStatus_InternalHidesDetailsAndLogsOnce(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&buf, nil))

	err := grpcerror.Status(context.Background(), log, fmt.Errorf("save: %w", errors.New("pq: password=secret")))

	assert.Equal(t, codes.Internal, status.Code(err))
	assert.Equal(t, "internal error", status.Convert(err).Message())
	assert.NotContains(t, err.Error(), "secret")
	assert.Contains(t, buf.String(), "pq: password=secret")
	assert.Equal(t, 1, bytes.Count(buf.Bytes(), []byte("\n")), "ровно одна запись в лог")
}
