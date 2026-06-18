package http

import (
	"encoding/json"
	"net"
	"net/http"
	"ratelimiter/internal/config"
	"ratelimiter/internal/key"
	"ratelimiter/internal/limiter"
	"ratelimiter/internal/logger"
	"ratelimiter/internal/stats"
	"strconv"
	"strings"
)

type Middleware struct {
	cfg       *config.Config
	keyExt    *key.Extractor
	limiter   *limiter.Factory
	stats     *stats.Collector
}

func NewMiddleware(cfg *config.Config, keyExt *key.Extractor, limiterFactory *limiter.Factory, stats *stats.Collector) *Middleware {
	return &Middleware{
		cfg:     cfg,
		keyExt:  keyExt,
		limiter: limiterFactory,
		stats:   stats,
	}
}

type responseWriter struct {
	http.ResponseWriter
	statusCode  int
	written     bool
}

func (rw *responseWriter) WriteHeader(code int) {
	if rw.written {
		return
	}
	rw.statusCode = code
	rw.written = true
	rw.ResponseWriter.WriteHeader(code)
}

func (rw *responseWriter) Write(b []byte) (int, error) {
	if !rw.written {
		rw.WriteHeader(http.StatusOK)
	}
	return rw.ResponseWriter.Write(b)
}

func (m *Middleware) RateLimit(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rw := &responseWriter{ResponseWriter: w, statusCode: http.StatusOK}

		ip := m.getClientIP(r)

		if m.cfg.IsBlacklistIP(ip) {
			logger.Warn("blocked by blacklist: ip=%s path=%s", ip, r.URL.Path)
			rw.Header().Set("Content-Type", "text/plain; charset=utf-8")
			rw.WriteHeader(http.StatusForbidden)
			rw.Write([]byte("forbidden"))
			return
		}

		if m.cfg.IsWhitelistIP(ip) {
			next.ServeHTTP(rw, r)
			return
		}

		route := m.cfg.GetRouteConfig(r.URL.Path, r.Method)
		routeKey := m.makeRouteKey(r.URL.Path, r.Method)

		lim := m.limiter.GetOrCreate(routeKey, route)
		keys := m.keyExt.Extract(r, route)

		for _, k := range keys {
			allowed, remaining := lim.Allow(k)
			m.stats.RecordRequest(k, string(route.Algorithm), allowed, remaining)

			if !allowed {
				m.stats.LogBlocked(k, r.URL.Path, r.Method)

				rw.Header().Set("X-RateLimit-Limit", m.getLimitHeader(route))
				rw.Header().Set("X-RateLimit-Remaining", "0")
				rw.Header().Set("Retry-After", "1")
				rw.Header().Set("Content-Type", "application/json")

				statusCode := route.StatusCode
				if statusCode <= 0 {
					statusCode = http.StatusTooManyRequests
				}

				responseBody := route.ResponseBody
				if responseBody == "" {
					responseBody = `{"error":"rate limit exceeded"}`
				}

				rw.WriteHeader(statusCode)
				_, err := rw.Write([]byte(responseBody))
				if err != nil {
					logger.Error("failed to write rate limit response: %v", err)
				}
				logger.Debug("rate limit applied: key=%s status=%d body=%s", k, statusCode, responseBody)
				return
			}

			rw.Header().Set("X-RateLimit-Limit", m.getLimitHeader(route))
			rw.Header().Set("X-RateLimit-Remaining", strconv.FormatInt(remaining, 10))
		}

		next.ServeHTTP(rw, r)
	})
}

func (m *Middleware) getClientIP(r *http.Request) string {
	ips := r.Header.Get("X-Forwarded-For")
	if ips != "" {
		parts := strings.Split(ips, ",")
		for _, ip := range parts {
			ip = strings.TrimSpace(ip)
			if ip != "" {
				return ip
			}
		}
	}

	ip := r.Header.Get("X-Real-IP")
	if ip != "" {
		return ip
	}

	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func (m *Middleware) makeRouteKey(path, method string) string {
	return strings.ToLower(method + ":" + path)
}

func (m *Middleware) getLimitHeader(route config.RouteConfig) string {
	switch route.Algorithm {
	case config.AlgorithmTokenBucket, config.AlgorithmLeakyBucket:
		return strconv.FormatInt(route.BucketSize, 10)
	case config.AlgorithmSlidingWindow:
		return strconv.FormatInt(int64(route.Rate*float64(route.WindowSec)), 10)
	default:
		return "0"
	}
}

func (m *Middleware) ReloadConfigHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	if err := m.cfg.Reload(); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

func (m *Middleware) UpdateRouteHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPut && r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		Path   string             `json:"path"`
		Method string             `json:"method"`
		Config config.RouteConfig `json:"config"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	if req.Path == "" || req.Method == "" {
		http.Error(w, "path and method are required", http.StatusBadRequest)
		return
	}

	if err := m.cfg.UpdateRouteConfig(req.Path, req.Method, req.Config); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	routeKey := m.makeRouteKey(req.Path, req.Method)
	m.limiter.Update(routeKey, req.Config)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

func (m *Middleware) GetConfigHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	routes := m.cfg.GetAllRoutes()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"server":         m.cfg.GetServerConfig(),
		"whitelist_ips":  m.cfg.GetWhitelistIPs(),
		"blacklist_ips":  m.cfg.GetBlacklistIPs(),
		"default_route":  m.cfg.DefaultRoute,
		"routes":         routes,
	})
}

func (m *Middleware) GetStatsHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	stats := m.stats.GetStats()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"stats":                  stats,
		"total_requests_last_min": m.stats.GetTotalRequestsLastMin(),
	})
}
