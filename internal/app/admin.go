package app

import (
	"encoding/json"
	"net/http"

	"github.com/rknightion/hcp2otel/internal/promexporter"
)

type healthzResponse struct {
	Status  string `json:"status"`
	Version string `json:"version"`
}

type readyzResponse struct {
	Ready    bool                    `json:"ready"`
	Status   string                  `json:"status"`
	Mode     promexporter.ExportMode `json:"mode"`
	Degraded bool                    `json:"degraded"`
	Reason   string                  `json:"reason,omitempty"`
}

// HealthzHandler returns an http.Handler serving process liveness (GET /healthz).
// It never performs upstream HCP API calls.
func (s *Service) HealthzHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !allowReadMethod(w, r) {
			return
		}
		writeJSONResponse(w, http.StatusOK, healthzResponse{
			Status:  "ok",
			Version: s.version,
		})
	})
}

// ReadyzHandler returns an http.Handler serving service readiness (GET /readyz).
// Readiness requires a running scheduler, open writable checkpoint store, and
// active listeners; upstream HCP outages degrade coverage without failing
// readiness or triggering restart loops. It never performs upstream HCP calls.
func (s *Service) ReadyzHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !allowReadMethod(w, r) {
			return
		}
		st := s.Status()
		resp := readyzResponse{
			Ready:    st.Ready,
			Mode:     st.ExportMode,
			Degraded: st.Degraded,
			Reason:   st.ReadyReason,
		}
		if st.Ready {
			resp.Status = "ready"
			writeJSONResponse(w, http.StatusOK, resp)
			return
		}
		resp.Status = "not_ready"
		writeJSONResponse(w, http.StatusServiceUnavailable, resp)
	})
}

// StatusHandler returns an http.Handler serving a read-only, redacted JSON
// operational status snapshot (GET /status). It never performs upstream HCP calls.
func (s *Service) StatusHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !allowReadMethod(w, r) {
			return
		}
		writeJSONResponse(w, http.StatusOK, s.Status())
	})
}

func (s *Service) defaultAdminHandler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/healthz", s.HealthzHandler())
	mux.Handle("/readyz", s.ReadyzHandler())
	mux.Handle("/status", s.StatusHandler())
	return mux
}

func allowReadMethod(w http.ResponseWriter, r *http.Request) bool {
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		return true
	}
	w.Header().Set("Allow", "GET, HEAD")
	http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	return false
}

func writeJSONResponse(w http.ResponseWriter, status int, payload any) {
	body, err := json.Marshal(payload)
	if err != nil {
		http.Error(w, "internal serialization error", http.StatusInternalServerError)
		return
	}
	body = append(body, '\n')
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}
