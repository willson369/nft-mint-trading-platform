package handler

import (
	"encoding/json"
	"net/http"
	"strconv"

	"github.com/willson369/nft-mint-trading-platform/internal/gateway"
	"github.com/willson369/nft-mint-trading-platform/internal/service"
	"github.com/willson369/nft-mint-trading-platform/internal/ws"
)

type API struct {
	Svc      *service.LiveService
	Hub      *ws.Hub
	BetGate  func(http.Handler) http.Handler
	Circuit  *gateway.CircuitBreaker
}

func (a *API) Routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /healthz", a.health)
	mux.HandleFunc("GET /ws", a.Hub.ServeWS)
	mux.HandleFunc("POST /api/v1/rooms/{roomId}/danmaku", a.postDanmaku)
	mux.HandleFunc("POST /api/v1/rooms/{roomId}/likes", a.postLikes)
	mux.Handle("POST /api/v1/rooms/{roomId}/bets", a.BetGate(http.HandlerFunc(a.postBet)))
	mux.HandleFunc("GET /api/v1/rooms/{roomId}/leaderboard/{kind}", a.getLeaderboard)
	mux.HandleFunc("POST /api/v1/rooms/{roomId}/power", a.postPower)
	mux.HandleFunc("POST /api/v1/checkin", a.postCheckIn)
	mux.HandleFunc("POST /api/v1/rooms/{roomId}/uv", a.postUV)
	mux.HandleFunc("GET /api/v1/gateway/circuit", a.circuitState)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (a *API) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (a *API) circuitState(w http.ResponseWriter, _ *http.Request) {
	state := "unknown"
	if a.Circuit != nil {
		state = a.Circuit.State()
	}
	writeJSON(w, http.StatusOK, map[string]string{"circuit": state})
}

func (a *API) postDanmaku(w http.ResponseWriter, r *http.Request) {
	roomID := r.PathValue("roomId")
	var body struct {
		UserID  string `json:"userId"`
		Content string `json:"content"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Content == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_body"})
		return
	}
	e := service.DanmakuEvent{RoomID: roomID, UserID: body.UserID, Content: body.Content}
	if err := a.Svc.PushDanmaku(r.Context(), e); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "queued_and_pushed"})
}

func (a *API) postLikes(w http.ResponseWriter, r *http.Request) {
	roomID := r.PathValue("roomId")
	var body struct {
		UserID string `json:"userId"`
		Count  int64  `json:"count"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	e, err := a.Svc.PushLike(r.Context(), roomID, body.UserID, body.Count)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, e)
}

func (a *API) postBet(w http.ResponseWriter, r *http.Request) {
	roomID := r.PathValue("roomId")
	var body service.BetEvent
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_body"})
		return
	}
	body.RoomID = roomID
	if body.Option == "" || body.Amount <= 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "option_and_amount_required"})
		return
	}
	if err := a.Svc.PlaceBet(r.Context(), body); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "accepted"})
}

func (a *API) getLeaderboard(w http.ResponseWriter, r *http.Request) {
	roomID := r.PathValue("roomId")
	kind := r.PathValue("kind")
	n := int64(20)
	if q := r.URL.Query().Get("n"); q != "" {
		if v, err := strconv.ParseInt(q, 10, 64); err == nil && v > 0 {
			n = v
		}
	}
	board, err := a.Svc.Redis.TopN(r.Context(), roomID, kind, n)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, board)
}

func (a *API) postPower(w http.ResponseWriter, r *http.Request) {
	roomID := r.PathValue("roomId")
	var body struct {
		Player string  `json:"player"`
		Power  float64 `json:"power"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Player == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_body"})
		return
	}
	if err := a.Svc.UpdatePower(r.Context(), roomID, body.Player, body.Power); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (a *API) postCheckIn(w http.ResponseWriter, r *http.Request) {
	var body struct {
		UserID uint64 `json:"userId"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.UserID == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "userId_required"})
		return
	}
	res, err := a.Svc.CheckIn(r.Context(), body.UserID)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (a *API) postUV(w http.ResponseWriter, r *http.Request) {
	roomID := r.PathValue("roomId")
	var body struct {
		VisitorID string `json:"visitorId"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.VisitorID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "visitorId_required"})
		return
	}
	n, err := a.Svc.TrackUV(r.Context(), roomID, body.VisitorID)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"uv": n})
}
