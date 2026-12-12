package admin

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	// ContentSecurityPolicy is the strict CSP applied to every admin HTTP response.
	ContentSecurityPolicy = "default-src 'none'; style-src 'unsafe-inline'"
	// XContentTypeOptions prevents MIME sniffing on admin responses.
	XContentTypeOptions = "nosniff"
	// XFrameOptions forbids framing of admin pages.
	XFrameOptions = "DENY"
	// ReferrerPolicy suppresses referrer leakage from admin pages.
	ReferrerPolicy = "no-referrer"
	// CacheControl disables caching of operational status responses.
	CacheControl = "no-store"
)

type healthzPayload struct {
	Status  string `json:"status"`
	Version string `json:"version,omitempty"`
}

type readyzPayload struct {
	Ready    bool   `json:"ready"`
	Status   string `json:"status"`
	Mode     string `json:"mode,omitempty"`
	Degraded bool   `json:"degraded"`
	Reason   string `json:"reason,omitempty"`
}

// NewHandler constructs the read-only admin HTTP handler serving:
//   - GET /healthz (process liveness JSON)
//   - GET /readyz (readiness JSON: 200 ready/degraded, 503 fatal local failure)
//   - GET /status (JSON by default, HTML when ?format=html or Accept prefers text/html)
//   - GET / and GET /admin (read-only HTML status page when StatusPageEnabled)
//   - GET /admin/status.json (redacted JSON status report when StatusPageEnabled)
func NewHandler(cfg Config) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if cfg.HealthzHandler != nil {
			cfg.HealthzHandler.ServeHTTP(w, r)
			return
		}
		var version string
		if cfg.RuntimeProvider != nil {
			version = cfg.RuntimeProvider().Version
		}
		writeJSON(w, r, http.StatusOK, healthzPayload{
			Status:  "ok",
			Version: version,
		})
	})

	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if cfg.ReadyzHandler != nil {
			cfg.ReadyzHandler.ServeHTTP(w, r)
			return
		}
		report := BuildStatusReport(cfg, time.Time{})
		resp := readyzPayload{
			Ready:    report.Ready,
			Mode:     report.ExportMode,
			Degraded: report.Degraded,
			Reason:   report.ReadyReason,
		}
		if report.Ready {
			resp.Status = "ready"
			writeJSON(w, r, http.StatusOK, resp)
			return
		}
		resp.Status = "not_ready"
		writeJSON(w, r, http.StatusServiceUnavailable, resp)
	})

	mux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		if wantsHTML(r) {
			if !cfg.StatusPageEnabled {
				http.NotFound(w, r)
				return
			}
			serveHTMLStatus(w, r, cfg)
			return
		}
		report := BuildStatusReport(cfg, time.Time{})
		writeJSON(w, r, http.StatusOK, report)
	})

	mux.HandleFunc("/admin/status.json", func(w http.ResponseWriter, r *http.Request) {
		if !cfg.StatusPageEnabled {
			http.NotFound(w, r)
			return
		}
		report := BuildStatusReport(cfg, time.Time{})
		writeJSON(w, r, http.StatusOK, report)
	})

	handleHTMLPage := func(w http.ResponseWriter, r *http.Request) {
		if !cfg.StatusPageEnabled {
			http.NotFound(w, r)
			return
		}
		serveHTMLStatus(w, r, cfg)
	}

	mux.HandleFunc("/admin", handleHTMLPage)
	mux.HandleFunc("/admin/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/admin/" {
			http.NotFound(w, r)
			return
		}
		handleHTMLPage(w, r)
	})

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		handleHTMLPage(w, r)
	})

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		setSecurityHeaders(w)
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func setSecurityHeaders(w http.ResponseWriter) {
	h := w.Header()
	h.Set("Content-Security-Policy", ContentSecurityPolicy)
	h.Set("X-Content-Type-Options", XContentTypeOptions)
	h.Set("X-Frame-Options", XFrameOptions)
	h.Set("Referrer-Policy", ReferrerPolicy)
	h.Set("Cache-Control", CacheControl)
}

func serveHTMLStatus(w http.ResponseWriter, r *http.Request, cfg Config) {
	report := BuildStatusReport(cfg, time.Time{})
	body, err := renderStatusHTML(report)
	if err != nil {
		http.Error(w, "internal template error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(body)
	}
}

func writeJSON(w http.ResponseWriter, r *http.Request, status int, payload any) {
	body, err := json.Marshal(payload)
	if err != nil {
		http.Error(w, "internal serialization error", http.StatusInternalServerError)
		return
	}
	body = append(body, '\n')
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if r.Method != http.MethodHead {
		_, _ = w.Write(body)
	}
}

func wantsHTML(r *http.Request) bool {
	switch strings.ToLower(strings.TrimSpace(r.URL.Query().Get("format"))) {
	case "html":
		return true
	case "json":
		return false
	}

	accept := r.Header.Get("Accept")
	if accept == "" {
		return false
	}
	htmlQ := -1.0
	jsonQ := -1.0
	for _, part := range strings.Split(accept, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		mediaType, params, _ := strings.Cut(part, ";")
		mediaType = strings.ToLower(strings.TrimSpace(mediaType))
		q := 1.0
		if params != "" {
			for _, p := range strings.Split(params, ";") {
				k, v, ok := strings.Cut(strings.TrimSpace(p), "=")
				if ok && strings.EqualFold(k, "q") {
					if parsed, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil {
						q = parsed
					}
				}
			}
		}
		switch mediaType {
		case "text/html", "application/xhtml+xml":
			if q > htmlQ {
				htmlQ = q
			}
		case "application/json":
			if q > jsonQ {
				jsonQ = q
			}
		}
	}
	return htmlQ > 0 && htmlQ > jsonQ
}
