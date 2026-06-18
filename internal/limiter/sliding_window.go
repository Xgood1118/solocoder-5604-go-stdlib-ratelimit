package limiter

import (
	"sync"
	"sync/atomic"
	"time"
)

type SlidingWindow struct {
	mu          sync.RWMutex
	rate        float64
	windowSec   int64
	bucketSize  int64
	buckets     map[string]*windowBucket
	stopCh      chan struct{}
	once        sync.Once
}

type windowBucket struct {
	requests  []int64
	timestamps []int64
	head      int64
	tail      int64
	count     int64
}

func NewSlidingWindow(rate float64, windowSec int64) *SlidingWindow {
	if windowSec <= 0 {
		windowSec = 60
	}
	if rate <= 0 {
		rate = 10
	}

	bucketSize := int64(rate * float64(windowSec))
	if bucketSize < 10 {
		bucketSize = 10
	}

	sw := &SlidingWindow{
		rate:       rate,
		windowSec:  windowSec,
		bucketSize: bucketSize,
		buckets:    make(map[string]*windowBucket),
		stopCh:     make(chan struct{}),
	}

	go sw.cleanupLoop()
	return sw
}

func (sw *SlidingWindow) cleanupLoop() {
	ticker := time.NewTicker(time.Duration(sw.windowSec) * time.Second / 2)
	defer ticker.Stop()

	for {
		select {
		case <-sw.stopCh:
			return
		case <-ticker.C:
			sw.cleanup()
		}
	}
}

func (sw *SlidingWindow) cleanup() {
	now := time.Now().UnixNano()
	cutoff := now - sw.windowSec*int64(time.Second)

	sw.mu.RLock()
	keys := make([]string, 0, len(sw.buckets))
	for k := range sw.buckets {
		keys = append(keys, k)
	}
	sw.mu.RUnlock()

	for _, key := range keys {
		sw.mu.RLock()
		wb, ok := sw.buckets[key]
		sw.mu.RUnlock()

		if !ok {
			continue
		}

		for atomic.LoadInt64(&wb.count) > 0 {
			head := atomic.LoadInt64(&wb.head)
			if wb.timestamps[head] >= cutoff {
				break
			}

			newHead := (head + 1) % sw.bucketSize
			if atomic.CompareAndSwapInt64(&wb.head, head, newHead) {
				atomic.AddInt64(&wb.count, -1)
			}
		}
	}
}

func (sw *SlidingWindow) getOrCreateBucket(key string) *windowBucket {
	sw.mu.RLock()
	if wb, ok := sw.buckets[key]; ok {
		sw.mu.RUnlock()
		return wb
	}
	sw.mu.RUnlock()

	sw.mu.Lock()
	defer sw.mu.Unlock()

	if wb, ok := sw.buckets[key]; ok {
		return wb
	}

	wb := &windowBucket{
		requests:   make([]int64, sw.bucketSize),
		timestamps: make([]int64, sw.bucketSize),
	}
	sw.buckets[key] = wb
	return wb
}

func (sw *SlidingWindow) Allow(key string) (bool, int64) {
	fullKey := makeKey("sw", key)
	wb := sw.getOrCreateBucket(fullKey)

	now := time.Now().UnixNano()
	cutoff := now - sw.windowSec*int64(time.Second)
	threshold := int64(sw.rate * float64(sw.windowSec))

	for {
		currentCount := atomic.LoadInt64(&wb.count)

		head := atomic.LoadInt64(&wb.head)
		for currentCount > 0 && wb.timestamps[head] < cutoff {
			newHead := (head + 1) % sw.bucketSize
			if atomic.CompareAndSwapInt64(&wb.head, head, newHead) {
				atomic.AddInt64(&wb.count, -1)
				currentCount--
			}
			head = atomic.LoadInt64(&wb.head)
		}

		if currentCount >= threshold {
			return false, threshold - currentCount
		}

		tail := atomic.LoadInt64(&wb.tail)
		newTail := (tail + 1) % sw.bucketSize
		if atomic.CompareAndSwapInt64(&wb.tail, tail, newTail) {
			wb.requests[tail] = 1
			wb.timestamps[tail] = now
			atomic.AddInt64(&wb.count, 1)
			return true, threshold - (currentCount + 1)
		}
	}
}

func (sw *SlidingWindow) Remaining(key string) int64 {
	fullKey := makeKey("sw", key)
	wb := sw.getOrCreateBucket(fullKey)
	threshold := int64(sw.rate * float64(sw.windowSec))
	return threshold - atomic.LoadInt64(&wb.count)
}

func (sw *SlidingWindow) Stop() {
	sw.once.Do(func() {
		close(sw.stopCh)
	})
}
