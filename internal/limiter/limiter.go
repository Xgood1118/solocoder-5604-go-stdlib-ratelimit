package limiter

import (
	"fmt"
	"ratelimiter/internal/config"
	"sync"
)

type Limiter interface {
	Allow(key string) (bool, int64)
	Remaining(key string) int64
	Stop()
}

type Factory struct {
	mu        sync.RWMutex
	limiters  map[string]Limiter
	stopCh    chan struct{}
}

func NewFactory() *Factory {
	return &Factory{
		limiters: make(map[string]Limiter),
		stopCh:   make(chan struct{}),
	}
}

func (f *Factory) GetOrCreate(routeKey string, route config.RouteConfig) Limiter {
	f.mu.RLock()
	if limiter, ok := f.limiters[routeKey]; ok {
		f.mu.RUnlock()
		return limiter
	}
	f.mu.RUnlock()

	f.mu.Lock()
	defer f.mu.Unlock()

	if limiter, ok := f.limiters[routeKey]; ok {
		return limiter
	}

	var limiter Limiter
	switch route.Algorithm {
	case config.AlgorithmLeakyBucket:
		limiter = NewLeakyBucket(route.Rate, route.BucketSize, route.TimeoutMs)
	case config.AlgorithmSlidingWindow:
		limiter = NewSlidingWindow(route.Rate, route.WindowSec)
	case config.AlgorithmTokenBucket:
		fallthrough
	default:
		limiter = NewTokenBucket(route.Rate, route.BucketSize)
	}

	f.limiters[routeKey] = limiter
	return limiter
}

func (f *Factory) Update(routeKey string, route config.RouteConfig) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if oldLimiter, ok := f.limiters[routeKey]; ok {
		oldLimiter.Stop()
	}

	var limiter Limiter
	switch route.Algorithm {
	case config.AlgorithmLeakyBucket:
		limiter = NewLeakyBucket(route.Rate, route.BucketSize, route.TimeoutMs)
	case config.AlgorithmSlidingWindow:
		limiter = NewSlidingWindow(route.Rate, route.WindowSec)
	case config.AlgorithmTokenBucket:
		fallthrough
	default:
		limiter = NewTokenBucket(route.Rate, route.BucketSize)
	}

	f.limiters[routeKey] = limiter
}

func (f *Factory) Remove(routeKey string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if limiter, ok := f.limiters[routeKey]; ok {
		limiter.Stop()
		delete(f.limiters, routeKey)
	}
}

func (f *Factory) Stop() {
	close(f.stopCh)

	f.mu.Lock()
	defer f.mu.Unlock()

	for _, limiter := range f.limiters {
		limiter.Stop()
	}
}

func (f *Factory) GetLimiter(routeKey string) (Limiter, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()

	limiter, ok := f.limiters[routeKey]
	return limiter, ok
}

func makeKey(routeKey, key string) string {
	return fmt.Sprintf("%s:%s", routeKey, key)
}
