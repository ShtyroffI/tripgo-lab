package tripcommands_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ShtyroffI/tripgo-lab/internal/consumer/tripcommands"
	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
	"github.com/ShtyroffI/tripgo-lab/internal/model"
)

var (
	commandID = uuid.MustParse("3a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c73")
	userID    = uuid.MustParse("5cb72c04-7650-45c9-a79b-bcdba0631e0c")
	driverID  = uuid.MustParse("8860b315-ec86-42eb-a17c-7c163d721ff5")
)

const validBody = `{
  "command_id": "3a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c73",
  "user_id": "5cb72c04-7650-45c9-a79b-bcdba0631e0c",
  "driver_id": "8860b315-ec86-42eb-a17c-7c163d721ff5",
  "start_point": { "latitude": 59.9398, "longitude": 30.3146 },
  "end_point":   { "latitude": 59.9290, "longitude": 30.3626 },
  "price": 1450,
  "issued_at": "2026-08-24T12:00:00Z"
}`

func newHandler(t *testing.T) (*tripcommands.Handler, *Mockusecase) {
	t.Helper()
	uc := NewMockusecase(gomock.NewController(t))
	return tripcommands.New(uc, slog.New(slog.NewTextHandler(io.Discard, nil))), uc
}

func msg(body string) tripcommands.Message {
	return tripcommands.Message{Topic: "trip.commands.v1", Partition: 2, Offset: 7, Key: []byte(driverID.String()), Value: []byte(body)}
}

func TestHandle_Valid_MapsInputAndReturnsOK(t *testing.T) {
	h, uc := newHandler(t)

	want := model.CreateTripInput{
		UserID:   userID,
		DriverID: driverID,
		Start:    trip.Point{Latitude: 59.9398, Longitude: 30.3146},
		End:      trip.Point{Latitude: 59.9290, Longitude: 30.3626},
		Price:    1450,
	}
	uc.EXPECT().CreateFromCommand(gomock.Any(), commandID, want).Return(trip.Trip{}, nil)

	res := h.Handle(context.Background(), msg(validBody))

	assert.Equal(t, tripcommands.KindOK, res.Kind)
	assert.NoError(t, res.Err)
}

func TestHandle_UnknownFieldsIgnored(t *testing.T) {
	h, uc := newHandler(t)
	uc.EXPECT().CreateFromCommand(gomock.Any(), commandID, gomock.Any()).Return(trip.Trip{}, nil)

	body := `{"command_id":"3a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c73","user_id":"5cb72c04-7650-45c9-a79b-bcdba0631e0c",
	"driver_id":"8860b315-ec86-42eb-a17c-7c163d721ff5","start_point":{"latitude":1,"longitude":2,"altitude":3},
	"end_point":{"latitude":1,"longitude":2},"price":10,"new_field":{"x":1}}`

	res := h.Handle(context.Background(), msg(body))

	assert.Equal(t, tripcommands.KindOK, res.Kind)
}

func TestHandle_Duplicate(t *testing.T) {
	h, uc := newHandler(t)
	uc.EXPECT().CreateFromCommand(gomock.Any(), commandID, gomock.Any()).
		Return(trip.Trip{}, fmt.Errorf("create trip from command: %w", trip.ErrDuplicateCommand))

	res := h.Handle(context.Background(), msg(validBody))

	assert.Equal(t, tripcommands.KindDuplicate, res.Kind)
}

func TestHandle_PermanentDomainErrors_GoToDLQ(t *testing.T) {
	tests := []struct {
		name       string
		err        error
		wantReason string
	}{
		{"validation", &trip.ValidationError{Field: "price", Reason: "must be positive"}, tripcommands.ReasonValidation},
		{"wrapped validation", fmt.Errorf("wrap: %w", &trip.ValidationError{Field: "x", Reason: "y"}), tripcommands.ReasonValidation},
		{"driver busy", fmt.Errorf("create trip from command: %w", trip.ErrDriverBusy), tripcommands.ReasonDriverBusy},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h, uc := newHandler(t)
			uc.EXPECT().CreateFromCommand(gomock.Any(), commandID, gomock.Any()).Return(trip.Trip{}, tt.err)

			res := h.Handle(context.Background(), msg(validBody))

			assert.Equal(t, tripcommands.KindDLQ, res.Kind)
			assert.Equal(t, tt.wantReason, res.Reason)
			require.Error(t, res.Err)
		})
	}
}

func TestHandle_OtherErrors_GoToDLQAsProcessingError(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{"unknown", errors.New("connection refused")},
		{"deadline", fmt.Errorf("create trip from command: %w", context.DeadlineExceeded)},
		{"canceled", context.Canceled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h, uc := newHandler(t)
			uc.EXPECT().CreateFromCommand(gomock.Any(), commandID, gomock.Any()).Return(trip.Trip{}, tt.err)

			res := h.Handle(context.Background(), msg(validBody))

			assert.Equal(t, tripcommands.KindDLQ, res.Kind)
			assert.Equal(t, tripcommands.ReasonProcessingError, res.Reason)
			assert.ErrorIs(t, res.Err, tt.err)
		})
	}
}

func TestHandle_BrokenPayload_GoesToDLQWithoutUsecase(t *testing.T) {
	tests := []struct {
		name       string
		body       string
		wantReason string
	}{
		{"not json", `{not json`, tripcommands.ReasonInvalidJSON},
		{"empty body", ``, tripcommands.ReasonInvalidJSON},
		{"json array", `[1,2]`, tripcommands.ReasonInvalidJSON},
		{"trailing data", validBody + `{}`, tripcommands.ReasonInvalidJSON},
		{"price is float", `{"command_id":"3a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c73","price":10.5}`, tripcommands.ReasonInvalidJSON},
		{"no command_id", removeField("command_id"), tripcommands.ReasonInvalidPayload},
		{"no user_id", removeField("user_id"), tripcommands.ReasonInvalidPayload},
		{"no driver_id", removeField("driver_id"), tripcommands.ReasonInvalidPayload},
		{"no start_point", removeField("start_point"), tripcommands.ReasonInvalidPayload},
		{"no end_point", removeField("end_point"), tripcommands.ReasonInvalidPayload},
		{"no price", removeField("price"), tripcommands.ReasonInvalidPayload},
		{"bad command_id", replace(`"3a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c73"`, `"nope"`), tripcommands.ReasonInvalidPayload},
		{"bad driver_id", replace(`"8860b315-ec86-42eb-a17c-7c163d721ff5"`, `"123"`), tripcommands.ReasonInvalidPayload},
		{"null user_id", replace(`"5cb72c04-7650-45c9-a79b-bcdba0631e0c"`, `null`), tripcommands.ReasonInvalidPayload},
		{"no latitude", replace(`"latitude": 59.9398,`, ``), tripcommands.ReasonInvalidPayload},
		{"bad issued_at", replace(`"2026-08-24T12:00:00Z"`, `"yesterday"`), tripcommands.ReasonInvalidPayload},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// У mock нет ожиданий: любой вызов usecase провалит тест
			h, _ := newHandler(t)

			res := h.Handle(context.Background(), msg(tt.body))

			assert.Equal(t, tripcommands.KindDLQ, res.Kind)
			assert.Equal(t, tt.wantReason, res.Reason)
			require.Error(t, res.Err)
		})
	}
}

func TestHandle_IssuedAtOptional(t *testing.T) {
	h, uc := newHandler(t)
	uc.EXPECT().CreateFromCommand(gomock.Any(), commandID, gomock.Any()).Return(trip.Trip{}, nil)

	res := h.Handle(context.Background(), msg(removeField("issued_at")))

	assert.Equal(t, tripcommands.KindOK, res.Kind)
}

// removeField убирает верхнеуровневое поле из валидного тела
func removeField(name string) string {
	var m map[string]json.RawMessage
	if err := json.Unmarshal([]byte(validBody), &m); err != nil {
		panic(err)
	}
	delete(m, name)
	out, err := json.Marshal(m)
	if err != nil {
		panic(err)
	}
	return string(out)
}

func replace(old, repl string) string {
	if !strings.Contains(validBody, old) {
		panic("fixture does not contain " + old)
	}
	return strings.Replace(validBody, old, repl, 1)
}
