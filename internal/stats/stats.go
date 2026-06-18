package stats

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"ratelimiter/internal/logger"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type LimiterStats struct {
	Key             string  `json:"key"`
	Algorithm       string  `json:"algorithm"`
	RemainingTokens int64   `json:"remaining_tokens"`
	RequestsLastMin int64   `json:"requests_last_min"`
	BlockedRequests int64   `json:"blocked_requests"`
	TotalRequests   int64   `json:"total_requests"`
	BlockRate       float64 `json:"block_rate"`
	blockRateRaw    int64
}

type Collector struct {
	mu            sync.RWMutex
	stats         map[string]*LimiterStats
	requestsRing  []int64
	ringPos       int
	ringSize      int
	dumpPath      string
	enableMetrics bool
}

var (
	collector *Collector
	once      sync.Once
)

func NewCollector(enableMetrics bool, dumpPath string) *Collector {
	once.Do(func() {
		ringSize := 60
		collector = &Collector{
			stats:         make(map[string]*LimiterStats),
			requestsRing:  make([]int64, ringSize),
			ringSize:      ringSize,
			dumpPath:      dumpPath,
			enableMetrics: enableMetrics,
		}
		go collector.rotateRing()
	})
	return collector
}

func Default() *Collector {
	if collector == nil {
		return NewCollector(false, "")
	}
	return collector
}

func (c *Collector) rotateRing() {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for range ticker.C {
		c.mu.Lock()
		c.ringPos = (c.ringPos + 1) % c.ringSize
		c.requestsRing[c.ringPos] = 0
		c.mu.Unlock()
	}
}

func (c *Collector) getOrCreate(key, algorithm string) *LimiterStats {
	c.mu.Lock()
	defer c.mu.Unlock()

	if _, ok := c.stats[key]; !ok {
		c.stats[key] = &LimiterStats{
			Key:       key,
			Algorithm: algorithm,
		}
	}
	return c.stats[key]
}

func (c *Collector) RecordRequest(key, algorithm string, allowed bool, remainingTokens int64) {
	stat := c.getOrCreate(key, algorithm)

	atomic.AddInt64(&stat.TotalRequests, 1)
	atomic.StoreInt64(&stat.RemainingTokens, remainingTokens)

	if !allowed {
		atomic.AddInt64(&stat.BlockedRequests, 1)
	}

	c.mu.Lock()
	c.requestsRing[c.ringPos]++
	c.mu.Unlock()

	atomic.AddInt64(&stat.RequestsLastMin, 1)
	go c.decayRequestsLastMin(stat)

	total := atomic.LoadInt64(&stat.TotalRequests)
	blocked := atomic.LoadInt64(&stat.BlockedRequests)
	if total > 0 {
		atomic.StoreInt64(&stat.blockRateRaw, int64(float64(blocked)/float64(total)*10000))
	}
}

func (c *Collector) decayRequestsLastMin(stat *LimiterStats) {
	time.Sleep(time.Minute)
	atomic.AddInt64(&stat.RequestsLastMin, -1)
}

func (c *Collector) LogBlocked(key, path, method string) {
	logger.Warn("rate limited: key=%s path=%s method=%s time=%s",
		key, path, method, time.Now().Format(time.RFC3339))
}

func (c *Collector) GetStats() map[string]*LimiterStats {
	c.mu.RLock()
	defer c.mu.RUnlock()

	result := make(map[string]*LimiterStats, len(c.stats))
	for k, v := range c.stats {
		stat := *v
		stat.BlockRate = float64(atomic.LoadInt64(&v.blockRateRaw)) / 10000.0
		result[k] = &stat
	}
	return result
}

func (c *Collector) GetLimiterStats(key string) (*LimiterStats, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	stat, ok := c.stats[key]
	if !ok {
		return nil, false
	}

	s := *stat
	s.BlockRate = float64(atomic.LoadInt64(&stat.blockRateRaw)) / 10000.0
	return &s, true
}

func (c *Collector) GetTotalRequestsLastMin() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()

	var total int64
	for _, v := range c.requestsRing {
		total += v
	}
	return total
}

func (c *Collector) DumpToFile() error {
	if c.dumpPath == "" {
		c.dumpPath = "stats_dump.json"
	}

	c.mu.RLock()
	defer c.mu.RUnlock()

	statsCopy := make(map[string]*LimiterStats, len(c.stats))
	for k, v := range c.stats {
		s := *v
		s.BlockRate = float64(atomic.LoadInt64(&v.blockRateRaw)) / 10000.0
		statsCopy[k] = &s
	}

	data := struct {
		Timestamp         time.Time                `json:"timestamp"`
		Stats             map[string]*LimiterStats `json:"stats"`
		TotalRequestsLastMin int64                 `json:"total_requests_last_min"`
	}{
		Timestamp:             time.Now(),
		Stats:                 statsCopy,
		TotalRequestsLastMin:  c.GetTotalRequestsLastMin(),
	}

	file, err := os.Create(c.dumpPath)
	if err != nil {
		return fmt.Errorf("create dump file: %w", err)
	}
	defer file.Close()

	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(data); err != nil {
		return fmt.Errorf("encode stats: %w", err)
	}

	logger.Info("stats dumped to %s", c.dumpPath)
	return nil
}

func (c *Collector) PrometheusHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !c.enableMetrics {
			http.Error(w, "metrics disabled", http.StatusNotFound)
			return
		}

		stats := c.GetStats()
		var sb strings.Builder

		sb.WriteString("# HELP ratelimiter_requests_total Total number of requests\n")
		sb.WriteString("# TYPE ratelimiter_requests_total counter\n")
		for _, s := range stats {
			fmt.Fprintf(&sb, "ratelimiter_requests_total{key=\"%s\",algorithm=\"%s\"} %d\n",
				s.Key, s.Algorithm, atomic.LoadInt64(&s.TotalRequests))
		}

		sb.WriteString("\n# HELP ratelimiter_requests_blocked_total Total number of blocked requests\n")
		sb.WriteString("# TYPE ratelimiter_requests_blocked_total counter\n")
		for _, s := range stats {
			fmt.Fprintf(&sb, "ratelimiter_requests_blocked_total{key=\"%s\",algorithm=\"%s\"} %d\n",
				s.Key, s.Algorithm, atomic.LoadInt64(&s.BlockedRequests))
		}

		sb.WriteString("\n# HELP ratelimiter_remaining_tokens Current remaining tokens\n")
		sb.WriteString("# TYPE ratelimiter_remaining_tokens gauge\n")
		for _, s := range stats {
			fmt.Fprintf(&sb, "ratelimiter_remaining_tokens{key=\"%s\",algorithm=\"%s\"} %d\n",
				s.Key, s.Algorithm, atomic.LoadInt64(&s.RemainingTokens))
		}

		sb.WriteString("\n# HELP ratelimiter_requests_last_min Requests in last minute\n")
		sb.WriteString("# TYPE ratelimiter_requests_last_min gauge\n")
		for _, s := range stats {
			fmt.Fprintf(&sb, "ratelimiter_requests_last_min{key=\"%s\",algorithm=\"%s\"} %d\n",
				s.Key, s.Algorithm, atomic.LoadInt64(&s.RequestsLastMin))
		}

		sb.WriteString("\n# HELP ratelimiter_block_rate Block rate percentage\n")
		sb.WriteString("# TYPE ratelimiter_block_rate gauge\n")
		for _, s := range stats {
			rate := float64(atomic.LoadInt64(&s.blockRateRaw)) / 10000.0
			fmt.Fprintf(&sb, "ratelimiter_block_rate{key=\"%s\",algorithm=\"%s\"} %.2f\n",
				s.Key, s.Algorithm, rate)
		}

		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		w.Write([]byte(sb.String()))
	}
}

func (c *Collector) EnableMetrics(enable bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.enableMetrics = enable
}
