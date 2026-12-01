package indexer

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Server exposes HTTP query, status, healthcheck, and metrics endpoints for the indexer.
type Server struct {
	store   Storage
	metrics *Metrics
	mux     *http.ServeMux
}

// NewServer creates an HTTP Server wired to store and metrics.
func NewServer(store Storage, metrics *Metrics) *Server {
	s := &Server{
		store:   store,
		metrics: metrics,
		mux:     http.NewServeMux(),
	}
	s.registerRoutes()
	return s
}

// Handler returns the http.Handler for use with http.Server or httptest.
func (s *Server) Handler() http.Handler {
	return s.mux
}

func (s *Server) registerRoutes() {
	s.mux.HandleFunc("/api/v1/events", s.handleEvents)
	s.mux.HandleFunc("/api/v1/balances", s.handleBalances)
	s.mux.HandleFunc("/api/v1/withdrawals", s.handleWithdrawals)
	s.mux.HandleFunc("/api/v1/volumes/daily", s.handleDailyVolumes)
	s.mux.HandleFunc("/api/v1/status", s.handleStatus)
	s.mux.HandleFunc("/healthz", s.handleHealth)
	s.mux.HandleFunc("/metrics", s.handleMetrics)
}

func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	qp := r.URL.Query()
	q := EventQuery{
		Address:         qp.Get("address"),
		ContractAddress: qp.Get("contract"),
		EventName:       qp.Get("event"),
		TxHash:          qp.Get("tx_hash"),
		ConfirmedOnly:   qp.Get("confirmed_only") == "true" || qp.Get("confirmed_only") == "1",
		SortAsc:         strings.EqualFold(qp.Get("sort"), "asc"),
		Page:            parseIntDefault(qp.Get("page"), 1),
		PageSize:        parseIntDefault(qp.Get("page_size"), 20),
	}
	if v := qp.Get("from_block"); v != "" {
		if n, err := strconv.ParseUint(v, 10, 64); err == nil {
			q.FromBlock = &n
		}
	}
	if v := qp.Get("to_block"); v != "" {
		if n, err := strconv.ParseUint(v, 10, 64); err == nil {
			q.ToBlock = &n
		}
	}
	if v := qp.Get("from_time"); v != "" {
		if n, err := strconv.ParseUint(v, 10, 64); err == nil {
			q.FromTime = &n
		}
	}
	if v := qp.Get("to_time"); v != "" {
		if n, err := strconv.ParseUint(v, 10, 64); err == nil {
			q.ToTime = &n
		}
	}

	res, err := s.store.QueryEvents(r.Context(), q)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleBalances(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	qp := r.URL.Query()
	res, err := s.store.GetAccountBalances(r.Context(), qp.Get("account"), qp.Get("token"))
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": res})
}

func (s *Server) handleWithdrawals(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	qp := r.URL.Query()
	res, err := s.store.GetWithdrawals(
		r.Context(),
		qp.Get("account"),
		qp.Get("status"),
		parseIntDefault(qp.Get("page"), 1),
		parseIntDefault(qp.Get("page_size"), 20),
	)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleDailyVolumes(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	qp := r.URL.Query()
	res, err := s.store.GetDailyVolumes(r.Context(), qp.Get("token"), qp.Get("from_day"), qp.Get("to_day"))
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": res})
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	cp, err := s.store.GetCheckpoint(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"checkpoint": cp,
		"metrics":    s.metrics.Snapshot(),
	})
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	healthy := s.metrics.IsHealthy(2 * time.Minute)
	code := http.StatusOK
	status := "ok"
	if !healthy {
		code = http.StatusServiceUnavailable
		status = "stale"
	}
	writeJSON(w, code, map[string]any{
		"status":           status,
		"lag_blocks":       s.metrics.LagBlocks.Load(),
		"lag_alert_active": s.metrics.LagAlertActive.Load(),
	})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.metrics.Snapshot())
}

func parseIntDefault(s string, def int) int {
	if s == "" {
		return def
	}
	v, err := strconv.Atoi(s)
	if err != nil {
		return def
	}
	return v
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
