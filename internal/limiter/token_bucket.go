package limiter

import (
	"sync"
	"sync/atomic"
	"time"
)

type TokenBucket struct {
	mu          sync.RWMutex
	tokens      map[string]*int64
	capacity    int64
	rate        float64
	stopCh      chan struct{}
	once        sync.Once
}

func NewTokenBucket(rate float64, capacity int64) *TokenBucket {
	if rate <= 0 {
		rate = 1
	}
	if capacity <= 0 {
		capacity = int64(rate * 2)
	}
	if capacity < 1 {
		capacity = 1
	}

	tb := &TokenBucket{
		tokens:   make(map[string]*int64),
		capacity: capacity,
		rate:     rate,
		stopCh:   make(chan struct{}),
	}

	go tb.refillLoop()
	return tb
}

func (tb *TokenBucket) refillLoop() {
	interval := time.Second
	if tb.rate < 1 {
		interval = time.Duration(float64(time.Second) / tb.rate)
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-tb.stopCh:
			return
		case <-ticker.C:
			tb.refill()
		}
	}
}

func (tb *TokenBucket) refill() {
	tb.mu.RLock()
	keys := make([]string, 0, len(tb.tokens))
	for k := range tb.tokens {
		keys = append(keys, k)
	}
	tb.mu.RUnlock()

	addTokens := int64(1)
	if tb.rate >= 1 {
		addTokens = int64(tb.rate)
	}

	for _, key := range keys {
		tb.mu.RLock()
		tokenPtr, ok := tb.tokens[key]
		tb.mu.RUnlock()

		if !ok {
			continue
		}

		for {
			current := atomic.LoadInt64(tokenPtr)
			if current >= tb.capacity {
				break
			}
			newTokens := current + addTokens
			if newTokens > tb.capacity {
				newTokens = tb.capacity
			}
			if atomic.CompareAndSwapInt64(tokenPtr, current, newTokens) {
				break
			}
		}
	}
}

func (tb *TokenBucket) getOrCreateTokenPtr(key string) *int64 {
	tb.mu.RLock()
	if ptr, ok := tb.tokens[key]; ok {
		tb.mu.RUnlock()
		return ptr
	}
	tb.mu.RUnlock()

	tb.mu.Lock()
	defer tb.mu.Unlock()

	if ptr, ok := tb.tokens[key]; ok {
		return ptr
	}

	tokens := tb.capacity
	ptr := &tokens
	tb.tokens[key] = ptr
	return ptr
}

func (tb *TokenBucket) Allow(key string) (bool, int64) {
	fullKey := makeKey("tb", key)
	tokenPtr := tb.getOrCreateTokenPtr(fullKey)

	for {
		current := atomic.LoadInt64(tokenPtr)
		if current <= 0 {
			return false, current
		}
		if atomic.CompareAndSwapInt64(tokenPtr, current, current-1) {
			return true, current - 1
		}
	}
}

func (tb *TokenBucket) Remaining(key string) int64 {
	fullKey := makeKey("tb", key)
	tokenPtr := tb.getOrCreateTokenPtr(fullKey)
	return atomic.LoadInt64(tokenPtr)
}

func (tb *TokenBucket) Stop() {
	tb.once.Do(func() {
		close(tb.stopCh)
	})
}
