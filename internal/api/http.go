// Package api is the read-only HTTP interface of the service.
// Endpoints are listed in docs/development.md.
package api

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/OKaluzny/recon/internal/domain"
	"github.com/OKaluzny/recon/internal/port"
)

const maxLimit = 1000

// NewHandler returns the HTTP routes over the stores.
func NewHandler(store port.Store, balances port.BalanceStore, log *slog.Logger) http.Handler {
	if log == nil {
		log = slog.Default()
	}
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := store.Ping(r.Context()); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "store unavailable"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})

	mux.HandleFunc("GET /v1/breaks", func(w http.ResponseWriter, r *http.Request) {
		f := port.BreakFilter{Status: r.URL.Query().Get("status"), Limit: 100}
		switch f.Status {
		case "", "open", "resolved", "all":
		default:
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "status must be open, resolved or all"})
			return
		}
		if raw := r.URL.Query().Get("limit"); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n < 1 || n > maxLimit {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "limit must be 1..1000"})
				return
			}
			f.Limit = n
		}
		breaks, err := store.ListBreaks(r.Context(), f)
		if err != nil {
			log.ErrorContext(r.Context(), "list breaks", "err", err)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
			return
		}
		if breaks == nil {
			breaks = []domain.Break{}
		}
		writeJSON(w, http.StatusOK, map[string]any{"breaks": breaks})
	})

	mux.HandleFunc("GET /v1/stats", func(w http.ResponseWriter, r *http.Request) {
		st, err := store.Stats(r.Context())
		if err != nil {
			log.ErrorContext(r.Context(), "stats", "err", err)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
			return
		}
		writeJSON(w, http.StatusOK, st)
	})

	mux.HandleFunc("GET /v1/balances", func(w http.ResponseWriter, r *http.Request) {
		f := port.SnapshotFilter{Asset: r.URL.Query().Get("asset"), Limit: 30}
		if raw := r.URL.Query().Get("limit"); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n < 1 || n > maxLimit {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "limit must be 1..1000"})
				return
			}
			f.Limit = n
		}
		snapshots, err := balances.ListSnapshots(r.Context(), f)
		if err != nil {
			log.ErrorContext(r.Context(), "list balance snapshots", "err", err)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
			return
		}
		if snapshots == nil {
			snapshots = []domain.BalanceSnapshot{}
		}
		for i := range snapshots {
			if snapshots[i].Components == nil {
				snapshots[i].Components = []domain.BalanceReading{}
			}
		}
		writeJSON(w, http.StatusOK, map[string]any{"snapshots": snapshots})
	})

	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
