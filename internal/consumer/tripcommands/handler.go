// Package tripcommands: обработка одной команды из топика trip.commands.v1.
// Пакет ничего не знает про брокер: цикл чтения и коммит оффсетов живут в
// internal/infra/kafka, сюда приходит готовое сообщение, а уходит решение,
// что с ним делать дальше (Result)
package tripcommands

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
	"github.com/ShtyroffI/tripgo-lab/internal/model"
)

// Kind: чем закончилась обработка сообщения. Значения ok, duplicate и dlq
// совпадают с лейблом result метрики tripgo.commands.consumed
type Kind string

const (
	// KindOK: поездка создана, оффсет можно коммитить
	KindOK Kind = "ok"
	// KindDuplicate: команда уже обрабатывалась, оффсет можно коммитить
	KindDuplicate Kind = "duplicate"
	// KindDLQ: сообщение необрабатываемо, повтор не поможет; в DLQ, затем коммит
	KindDLQ Kind = "dlq"
)

// Значения заголовка dlq.reason
const (
	// ReasonInvalidJSON: тело не разобралось как JSON
	ReasonInvalidJSON = "invalid_json"
	// ReasonInvalidPayload: нет обязательного поля, неверный UUID или время
	ReasonInvalidPayload = "invalid_payload"
	// ReasonValidation: доменная валидация поездки не прошла
	ReasonValidation = "validation_error"
	// ReasonDriverBusy: у водителя уже есть активная поездка
	ReasonDriverBusy = "driver_busy"
	// ReasonProcessingError: любая другая ошибка usecase (бд, таймаут, паника).
	// Ретраев в этой работе нет: сообщение уезжает в DLQ
	ReasonProcessingError = "processing_error"
)

// Message: сообщение брокера в виде, не зависящем от клиента Kafka
type Message struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
}

// Result: решение по сообщению. Reason и Err заполнены для dlq
type Result struct {
	Kind   Kind
	Reason string
	Err    error
}

// Handler превращает команду в вызов usecase и классифицирует исход
type Handler struct {
	uc  usecase
	log *slog.Logger
}

func New(uc usecase, log *slog.Logger) *Handler {
	return &Handler{uc: uc, log: log}
}

// Handle разбирает сообщение и вызывает CreateFromCommand. Ретраев нет (п. 5.4
// и 5.7 задания): любая необработанная команда уезжает в DLQ, иначе партиция
// встала бы на одной записи. Исходы:
//   - ErrDuplicateCommand: повторная доставка, штатная ситуация → duplicate;
//   - тело не JSON, нет обязательных полей, битый UUID → dlq (invalid_json,
//     invalid_payload);
//   - ValidationError → dlq (validation_error), ErrDriverBusy → dlq (driver_busy);
//   - любая другая ошибка, в том числе сбой бд → dlq (processing_error)
func (h *Handler) Handle(ctx context.Context, msg Message) Result {
	commandID, in, err := decode(msg.Value)
	if err != nil {
		var derr *decodeError
		reason := ReasonInvalidPayload
		if errors.As(err, &derr) {
			reason = derr.reason
		}
		return Result{Kind: KindDLQ, Reason: reason, Err: err}
	}

	_, err = h.uc.CreateFromCommand(ctx, commandID, in)
	switch {
	case err == nil:
		return Result{Kind: KindOK}
	case errors.Is(err, trip.ErrDuplicateCommand):
		h.log.InfoContext(ctx, "duplicate command, skipped",
			"command_id", commandID, "partition", msg.Partition, "offset", msg.Offset)
		return Result{Kind: KindDuplicate}
	case errors.Is(err, trip.ErrDriverBusy):
		return Result{Kind: KindDLQ, Reason: ReasonDriverBusy, Err: err}
	}
	var verr *trip.ValidationError
	if errors.As(err, &verr) {
		return Result{Kind: KindDLQ, Reason: ReasonValidation, Err: err}
	}
	return Result{Kind: KindDLQ, Reason: ReasonProcessingError, Err: err}
}

// decodeError: ошибка разбора тела, причина invalid_json или invalid_payload
type decodeError struct {
	reason string
	err    error
}

func (e *decodeError) Error() string { return e.err.Error() }
func (e *decodeError) Unwrap() error { return e.err }

// command: тело сообщения по contracts/events/README.md. Указатели нужны,
// чтобы отличить отсутствующее поле от нулевого значения
type command struct {
	CommandID  *string `json:"command_id"`
	UserID     *string `json:"user_id"`
	DriverID   *string `json:"driver_id"`
	StartPoint *point  `json:"start_point"`
	EndPoint   *point  `json:"end_point"`
	Price      *int64  `json:"price"`
	IssuedAt   *string `json:"issued_at"`
}

type point struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

// decode разбирает тело. Неизвестные поля игнорируются (правило контракта).
// Диапазоны координат и цены проверяет домен, здесь только форма сообщения
func decode(value []byte) (uuid.UUID, model.CreateTripInput, error) {
	var cmd command
	dec := json.NewDecoder(bytes.NewReader(value))
	if err := dec.Decode(&cmd); err != nil {
		return uuid.Nil, model.CreateTripInput{}, &decodeError{reason: ReasonInvalidJSON, err: fmt.Errorf("decode json: %w", err)}
	}
	// После объекта не должно быть мусора: {"a":1}{"b":2} это не одно сообщение
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return uuid.Nil, model.CreateTripInput{}, &decodeError{reason: ReasonInvalidJSON, err: errors.New("decode json: unexpected data after object")}
	}

	commandID, err := requiredUUID("command_id", cmd.CommandID)
	if err != nil {
		return uuid.Nil, model.CreateTripInput{}, err
	}
	userID, err := requiredUUID("user_id", cmd.UserID)
	if err != nil {
		return uuid.Nil, model.CreateTripInput{}, err
	}
	driverID, err := requiredUUID("driver_id", cmd.DriverID)
	if err != nil {
		return uuid.Nil, model.CreateTripInput{}, err
	}
	start, err := requiredPoint("start_point", cmd.StartPoint)
	if err != nil {
		return uuid.Nil, model.CreateTripInput{}, err
	}
	end, err := requiredPoint("end_point", cmd.EndPoint)
	if err != nil {
		return uuid.Nil, model.CreateTripInput{}, err
	}
	if cmd.Price == nil {
		return uuid.Nil, model.CreateTripInput{}, invalidPayload("price: required")
	}
	// issued_at не участвует в создании поездки, но по контракту обязателен
	if cmd.IssuedAt == nil {
		return uuid.Nil, model.CreateTripInput{}, invalidPayload("issued_at: required")
	}
	if _, err := time.Parse(time.RFC3339, *cmd.IssuedAt); err != nil {
		return uuid.Nil, model.CreateTripInput{}, invalidPayload("issued_at: not an RFC 3339 date-time")
	}

	return commandID, model.CreateTripInput{
		UserID:   userID,
		DriverID: driverID,
		Start:    start,
		End:      end,
		Price:    *cmd.Price,
	}, nil
}

func invalidPayload(msg string) error {
	return &decodeError{reason: ReasonInvalidPayload, err: errors.New(msg)}
}

func requiredUUID(field string, s *string) (uuid.UUID, error) {
	if s == nil {
		return uuid.Nil, invalidPayload(field + ": required")
	}
	id, err := uuid.Parse(*s)
	if err != nil {
		return uuid.Nil, invalidPayload(field + ": not a valid uuid")
	}
	return id, nil
}

func requiredPoint(field string, p *point) (trip.Point, error) {
	if p == nil {
		return trip.Point{}, invalidPayload(field + ": required")
	}
	if p.Latitude == nil {
		return trip.Point{}, invalidPayload(field + ".latitude: required")
	}
	if p.Longitude == nil {
		return trip.Point{}, invalidPayload(field + ".longitude: required")
	}
	return trip.Point{Latitude: *p.Latitude, Longitude: *p.Longitude}, nil
}
