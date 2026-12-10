// Package response: запись JSON-ответов и перевод поездки в тип контракта.
// Общий код для всех ручек, чтобы не копировать его по пакетам
package response

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/ShtyroffI/tripgo-lab/api"
	"github.com/ShtyroffI/tripgo-lab/internal/domain/trip"
)

// JSON пишет тело с Content-Type application/json
func JSON(w http.ResponseWriter, status int, body any) {
	write(w, "application/json", status, body)
}

// ProblemJSON пишет ошибку по RFC 9457
func ProblemJSON(w http.ResponseWriter, status int, body api.Problem) {
	write(w, "application/problem+json", status, body)
}

func write(w http.ResponseWriter, contentType string, status int, body any) {
	w.Header().Set("Content-Type", contentType)
	w.WriteHeader(status)
	// Заголовок уже ушёл, ответить клиенту иначе не получится: ошибка
	// записи значит, что клиент отключился
	_ = json.NewEncoder(w).Encode(body)
}

// Trip переводит доменную поездку в тип контракта. Время всегда в UTC
func Trip(t trip.Trip) api.Trip {
	return api.Trip{
		Id:             t.ID,
		UserId:         t.UserID,
		DriverId:       t.DriverID,
		StartPoint:     api.Coordinates{Latitude: t.Start.Latitude, Longitude: t.Start.Longitude},
		EndPoint:       api.Coordinates{Latitude: t.End.Latitude, Longitude: t.End.Longitude},
		Price:          t.Price,
		Status:         api.TripStatus(t.Status),
		StartedAt:      t.StartedAt.UTC(),
		FinishedAt:     toUTC(t.FinishedAt),
		LastPositionAt: toUTC(t.LastPositionAt),
	}
}

// Position переводит доменную координату в тип контракта. Время всегда в UTC
func Position(p trip.Position) api.TripPosition {
	return api.TripPosition{
		Id:          p.ID,
		TripId:      p.TripID,
		Coordinates: api.Coordinates{Latitude: p.Coordinates.Latitude, Longitude: p.Coordinates.Longitude},
		RecordedAt:  p.RecordedAt.UTC(),
	}
}

// Positions переводит список координат в ответ контракта.
// Срез всегда не nil, чтобы пустой список сериализовался как []
func Positions(ps []trip.Position) api.TripPositionsResponse {
	items := make([]api.TripPosition, len(ps))
	for i, p := range ps {
		items[i] = Position(p)
	}
	return api.TripPositionsResponse{Positions: items}
}

func toUTC(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	utc := t.UTC()
	return &utc
}
