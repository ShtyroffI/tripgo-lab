// Package addposition: ручка POST /api/v1/trips/{tripId}/positions
package addposition

import (
	"log/slog"
	"net/http"

	"github.com/ShtyroffI/tripgo-lab/api"
	"github.com/ShtyroffI/tripgo-lab/internal/http/domainerror"
	"github.com/ShtyroffI/tripgo-lab/internal/http/response"
)

type Handler struct {
	uc  usecase
	log *slog.Logger
}

func New(uc usecase, log *slog.Logger) *Handler {
	return &Handler{uc: uc, log: log}
}

// CreateTripPosition разбирает запрос, вызывает usecase и возвращает сохранённую координату
func (h *Handler) CreateTripPosition(w http.ResponseWriter, r *http.Request, tripID api.TripId) {
	in, err := decodeRequest(w, r)
	if err != nil {
		domainerror.Write(w, r, h.log, err)
		return
	}

	p, err := h.uc.Add(r.Context(), tripID, in)
	if err != nil {
		domainerror.Write(w, r, h.log, err)
		return
	}

	response.JSON(w, http.StatusCreated, response.Position(p))
}
