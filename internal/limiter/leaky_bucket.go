package limiter

import (
	"sync"
	"time"
)

type LeakyBucket struct {
	mu         sync.Mutex
	capacity   int64
	rate       float64
	timeoutMs  int64
	stopCh     chan struct{}
	once       sync.Once
	queues     map[string]*bucketQueue
}

type bucketQueue struct {
	queue    chan struct{}
	lastLeak time.Time
}

func NewLeakyBucket(rate float64, capacity int64, timeoutMs int64) *LeakyBucket {
	if rate <= 0 {
		rate = 1
	}
	if capacity <= 0 {
		capacity = int64(rate * 2)
	}
	if capacity < 1 {
		capacity = 1
	}
	if timeoutMs <= 0 {
		timeoutMs = 100
	}

	lb := &LeakyBucket{
		capacity:  capacity,
		rate:      rate,
		timeoutMs: timeoutMs,
		stopCh:    make(chan struct{}),
		queues:    make(map[string]*bucketQueue),
	}

	go lb.leakLoop()
	return lb
}

func (lb *LeakyBucket) leakLoop() {
	leakInterval := time.Duration(float64(time.Second) / lb.rate)
	if leakInterval < time.Millisecond {
		leakInterval = time.Millisecond
	}

	ticker := time.NewTicker(leakInterval)
	defer ticker.Stop()

	for {
		select {
		case <-lb.stopCh:
			return
		case <-ticker.C:
			lb.leak()
		}
	}
}

func (lb *LeakyBucket) leak() {
	lb.mu.Lock()
	keys := make([]string, 0, len(lb.queues))
	for k := range lb.queues {
		keys = append(keys, k)
	}
	lb.mu.Unlock()

	for _, key := range keys {
		lb.mu.Lock()
		bq, ok := lb.queues[key]
		lb.mu.Unlock()

		if !ok {
			continue
		}

		select {
		case <-bq.queue:
		default:
		}
	}
}

func (lb *LeakyBucket) getOrCreateQueue(key string) *bucketQueue {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	if bq, ok := lb.queues[key]; ok {
		return bq
	}

	bq := &bucketQueue{
		queue:    make(chan struct{}, lb.capacity),
		lastLeak: time.Now(),
	}
	lb.queues[key] = bq
	return bq
}

func (lb *LeakyBucket) Allow(key string) (bool, int64) {
	fullKey := makeKey("lb", key)
	bq := lb.getOrCreateQueue(fullKey)

	timeout := time.Duration(lb.timeoutMs) * time.Millisecond

	select {
	case bq.queue <- struct{}{}:
		return true, int64(lb.capacity) - int64(len(bq.queue))
	case <-time.After(timeout):
		return false, int64(lb.capacity) - int64(len(bq.queue))
	}
}

func (lb *LeakyBucket) Remaining(key string) int64 {
	fullKey := makeKey("lb", key)
	bq := lb.getOrCreateQueue(fullKey)
	return int64(lb.capacity) - int64(len(bq.queue))
}

func (lb *LeakyBucket) Stop() {
	lb.once.Do(func() {
		close(lb.stopCh)
	})
}
