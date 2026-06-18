package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"ratelimiter/internal/config"
	"ratelimiter/internal/key"
	"ratelimiter/internal/limiter"
	"ratelimiter/internal/logger"
	"ratelimiter/internal/stats"
	rhttp "ratelimiter/internal/http"
	"syscall"
	"time"
)

type gracefulCtx struct {
	server         *http.Server
	limiterFactory *limiter.Factory
	statsCollector *stats.Collector
	log            *logger.Logger
}

func (g *gracefulCtx) shutdown() {
	if g == nil {
		return
	}

	g.log.Info("starting graceful shutdown...")

	if g.server != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := g.server.Shutdown(ctx); err != nil {
			g.log.Error("server shutdown error: %v", err)
		} else {
			g.log.Info("http server stopped")
		}
	}

	if g.limiterFactory != nil {
		g.limiterFactory.Stop()
		g.log.Info("all limiters stopped")
	}

	if g.statsCollector != nil {
		if err := g.statsCollector.DumpToFile(); err != nil {
			g.log.Error("dump stats error: %v", err)
		} else {
			g.log.Info("stats dumped to file successfully")
		}
	}

	g.log.Info("server stopped gracefully")
}

func main() {
	configPath := flag.String("config", "config.yaml", "config file path")
	port := flag.Int("port", 8080, "server port")
	logLevel := flag.String("log-level", "info", "log level (debug, info, warn, error)")
	enableMetrics := flag.Bool("enable-metrics", false, "enable prometheus metrics")
	flag.Parse()

	log := logger.Init(*logLevel)

	var graceful *gracefulCtx
	defer func() {
		if r := recover(); r != nil {
			log.Error("panic recovered: %v", r)
			if graceful != nil {
				graceful.shutdown()
			}
			os.Exit(1)
		}
		if graceful != nil {
			graceful.shutdown()
		}
	}()

	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Error("load config failed: %v", err)
		os.Exit(1)
	}

	serverCfg := cfg.GetServerConfig()
	if serverCfg.Port > 0 && *port == 8080 {
		*port = serverCfg.Port
	}
	if serverCfg.LogLevel != "" {
		log.SetLevel(serverCfg.LogLevel)
	}
	if serverCfg.EnableMetrics {
		*enableMetrics = true
	}

	keyExt := key.NewExtractor()
	limiterFactory := limiter.NewFactory()
	statsCollector := stats.NewCollector(*enableMetrics, "stats_dump.json")

	middleware := rhttp.NewMiddleware(cfg, keyExt, limiterFactory, statsCollector)

	mux := http.NewServeMux()

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	})

	mux.HandleFunc("/api/config/reload", middleware.ReloadConfigHandler)
	mux.HandleFunc("/api/config/route", middleware.UpdateRouteHandler)
	mux.HandleFunc("/api/config", middleware.GetConfigHandler)
	mux.HandleFunc("/api/stats", middleware.GetStatsHandler)

	if *enableMetrics {
		mux.HandleFunc("/metrics", statsCollector.PrometheusHandler())
	}

	mux.HandleFunc("/api/test/token", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]string{
			"message":   "token bucket test",
			"path":      r.URL.Path,
			"algorithm": "token_bucket",
		})
	})

	mux.HandleFunc("/api/test/leaky", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]string{
			"message":   "leaky bucket test",
			"path":      r.URL.Path,
			"algorithm": "leaky_bucket",
		})
	})

	mux.HandleFunc("/api/test/sliding", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]string{
			"message":   "sliding window test",
			"path":      r.URL.Path,
			"algorithm": "sliding_window",
		})
	})

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]string{
			"message":   "rate limiter api gateway",
			"endpoints": "/health, /api/config, /api/config/reload, /api/config/route, /api/stats, /metrics, /api/test/*",
		})
	})

	server := &http.Server{
		Addr:    fmt.Sprintf(":%d", *port),
		Handler: middleware.RateLimit(mux),
	}

	graceful = &gracefulCtx{
		server:         server,
		limiterFactory: limiterFactory,
		statsCollector: statsCollector,
		log:            log,
	}

	go func() {
		log.Info("server starting on port %d...", *port)
		log.Info("metrics enabled: %v", *enableMetrics)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("server error: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit,
		os.Interrupt,
		syscall.SIGINT,
		syscall.SIGTERM,
		syscall.SIGQUIT,
		syscall.SIGHUP,
	)

	sig := <-quit
	log.Info("shutdown signal received: %v", sig)
}
