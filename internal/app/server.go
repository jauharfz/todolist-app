package app

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/devops-sprint/opsboard/internal/store"
)

//go:embed static/index.html
var staticFS embed.FS

// Config holds runtime metadata injected from environment variables.
type Config struct {
	PodName     string
	Version     string
	Environment string
}

// Server wires HTTP routes, persistence, and Prometheus telemetry.
type Server struct {
	cfg       Config
	store     store.Store
	metrics   *Metrics
	startedAt time.Time
}

func NewServer(cfg Config, st store.Store) *Server {
	if cfg.PodName == "" {
		cfg.PodName = "local-dev"
	}
	if cfg.Version == "" {
		cfg.Version = "v1.0.0"
	}
	if cfg.Environment == "" {
		cfg.Environment = "development"
	}
	return &Server{
		cfg:       cfg,
		store:     st,
		metrics:   NewMetrics(),
		startedAt: time.Now(),
	}
}

// Handler returns the instrumented HTTP router ready for net/http.Server.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /{$}", s.handleIndex)
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	mux.HandleFunc("GET /api/v1/status", s.handleStatus)
	mux.HandleFunc("GET /api/v1/items", s.handleListItems)
	mux.HandleFunc("POST /api/v1/items", s.handleCreateItem)
	mux.HandleFunc("PATCH /api/v1/items/{id}", s.handleUpdateItemDone)
	mux.HandleFunc("DELETE /api/v1/items/{id}", s.handleDeleteItem)
	mux.HandleFunc("GET /api/v1/simulate/error", s.handleSimulateError)
	mux.HandleFunc("GET /api/v1/simulate/slow", s.handleSimulateSlow)

	return s.instrumentMiddleware(mux)
}

func (s *Server) handleIndex(w http.ResponseWriter, _ *http.Request) {
	data, err := staticFS.ReadFile("static/index.html")
	if err != nil {
		http.Error(w, "missing embedded index.html", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

// handleHealthz is purposefully lightweight and non-blocking for Kubernetes liveness/readiness probes.
func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"status":         "ok",
		"pod":            s.cfg.PodName,
		"version":        s.cfg.Version,
		"uptime_seconds": int64(time.Since(s.startedAt).Seconds()),
	})
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	dbUp := s.store.Ping(ctx) == nil
	writeJSON(w, http.StatusOK, map[string]any{
		"status":          "ok",
		"pod":             s.cfg.PodName,
		"version":         s.cfg.Version,
		"environment":     s.cfg.Environment,
		"storage_backend": s.store.Backend(),
		"db_up":           dbUp,
		"goroutines":      runtime.NumGoroutine(),
		"uptime_seconds":  int64(time.Since(s.startedAt).Seconds()),
	})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	dbUp := s.store.Ping(ctx) == nil
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	s.metrics.WritePrometheus(w, s.cfg.Version, s.cfg.Environment, s.store.Backend(), dbUp)
}

func (s *Server) handleListItems(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	items, err := s.store.List(ctx)
	if err != nil {
		slog.Error("failed to list items", "error", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "database query failed"})
		return
	}
	writeJSON(w, http.StatusOK, items)
}

type createItemRequest struct {
	Title    string `json:"title"`
	Severity string `json:"severity"`
	Priority string `json:"priority"`
}

func (s *Server) handleCreateItem(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 64*1024)
	var req createItemRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON payload"})
		return
	}
	title := strings.TrimSpace(req.Title)
	if title == "" || len(title) > 200 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "title must be 1..200 characters"})
		return
	}
	rawLevel := strings.ToLower(strings.TrimSpace(req.Severity))
	if rawLevel == "" {
		rawLevel = strings.ToLower(strings.TrimSpace(req.Priority))
	}
	var sev string
	switch rawLevel {
	case "", "info", "low", "normal", "biasa":
		sev = "info"
	case "warning", "medium", "penting":
		sev = "warning"
	case "critical", "high", "urgent", "deadline":
		sev = "critical"
	default:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "severity must be info, warning, or critical"})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	item, err := s.store.Create(ctx, title, sev, s.cfg.PodName)
	if err != nil {
		slog.Error("failed to create item", "error", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to persist item"})
		return
	}
	s.metrics.IncItemCreate()
	writeJSON(w, http.StatusCreated, item)
}

type updateDoneRequest struct {
	Done *bool `json:"done"`
}

func (s *Server) handleUpdateItemDone(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id < 1 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid item id"})
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 16*1024)
	var req updateDoneRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON payload"})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	updated, err := s.store.UpdateDone(ctx, id, req.Done)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "item not found"})
			return
		}
		slog.Error("failed to update item status", "error", err, "id", id)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to update item"})
		return
	}
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleDeleteItem(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id < 1 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid item id"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	if err := s.store.Delete(ctx, id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "item not found"})
			return
		}
		slog.Error("failed to delete item", "error", err, "id", id)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to delete item"})
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleSimulateError(w http.ResponseWriter, _ *http.Request) {
	slog.Warn("simulated HTTP 500 triggered for observability alert drill", "pod", s.cfg.PodName)
	writeJSON(w, http.StatusInternalServerError, map[string]string{
		"error": "simulated 500 error for Prometheus & Alertmanager drill",
		"pod":   s.cfg.PodName,
	})
}

func (s *Server) handleSimulateSlow(w http.ResponseWriter, r *http.Request) {
	ms, err := strconv.Atoi(r.URL.Query().Get("ms"))
	if err != nil || ms < 0 {
		ms = 350
	}
	if ms > 2000 {
		ms = 2000
	}
	select {
	case <-time.After(time.Duration(ms) * time.Millisecond):
	case <-r.Context().Done():
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"simulated_delay_ms": ms,
		"pod":                s.cfg.PodName,
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (s *Server) instrumentMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		w.Header().Set("X-Served-By", s.cfg.PodName)

		// Do not self-pollute RED request metrics with high-frequency Prometheus scrapes
		if r.URL.Path == "/metrics" {
			next.ServeHTTP(w, r)
			return
		}

		s.metrics.IncInFlight()
		defer s.metrics.DecInFlight()

		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)

		route := normalizeRoute(r.URL.Path)
		s.metrics.ObserveHTTP(r.Method, route, rec.status, time.Since(start))
	})
}

// normalizeRoute bounds Prometheus label cardinality by collapsing dynamic IDs and unknown 404 paths.
func normalizeRoute(path string) string {
	switch path {
	case "/", "/healthz", "/api/v1/status", "/api/v1/items", "/api/v1/simulate/error", "/api/v1/simulate/slow":
		return path
	default:
		if strings.HasPrefix(path, "/api/v1/items/") {
			return "/api/v1/items/{id}"
		}
		return "/other"
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
