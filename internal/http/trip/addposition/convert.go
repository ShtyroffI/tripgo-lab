package addposition

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"

	"github.com/ShtyroffI/tripgo-lab/api"
	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
	"github.com/ShtyroffI/tripgo-lab/internal/http/domainerror"
	"github.com/ShtyroffI/tripgo-lab/internal/model"
)

// maxBodyBytes ограничивает размер тела запроса
const maxBodyBytes = 1 << 20

// decodeRequest читает тело и переводит его во вход usecase. Здесь только
// разбор JSON; правила значений (диапазоны, время) проверяет домен
func decodeRequest(w http.ResponseWriter, r *http.Request) (model.AddPositionInput, error) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		return model.AddPositionInput{}, &domainerror.BadRequestError{Detail: "Request body is too large or unreadable"}
	}
	if err := checkRequiredFields(raw); err != nil {
		return model.AddPositionInput{}, err
	}

	var body api.CreateTripPositionJSONRequestBody
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&body); err != nil {
		return model.AddPositionInput{}, &domainerror.BadRequestError{Detail: "Request body is not valid JSON: " + err.Error()}
	}

	return model.AddPositionInput{
		Coordinates: trip.Point{
			Latitude:  body.Coordinates.Latitude,
			Longitude: body.Coordinates.Longitude,
		},
		RecordedAt: body.RecordedAt,
	}, nil
}

// checkRequiredFields нужен, чтобы пропущенное поле или null не стали нулём
// после декодирования. Настоящий 0 в координатах допустим
func checkRequiredFields(raw []byte) error {
	var body map[string]json.RawMessage
	if err := json.Unmarshal(raw, &body); err != nil {
		return &domainerror.BadRequestError{Detail: "Request body must be a JSON object"}
	}

	for _, name := range []string{"coordinates", "recorded_at"} {
		if !hasValue(body[name]) {
			return &trip.ValidationError{Field: name, Reason: "is required"}
		}
	}

	var coords map[string]json.RawMessage
	if err := json.Unmarshal(body["coordinates"], &coords); err != nil {
		return &trip.ValidationError{Field: "coordinates", Reason: "must be an object"}
	}
	for _, field := range []string{"latitude", "longitude"} {
		if !hasValue(coords[field]) {
			return &trip.ValidationError{Field: "coordinates." + field, Reason: "is required"}
		}
	}

	return nil
}

// hasValue: ключа нет (raw пустой) или значение null, значит поля нет
func hasValue(raw json.RawMessage) bool {
	return len(raw) > 0 && !bytes.Equal(bytes.TrimSpace(raw), []byte("null"))
}
