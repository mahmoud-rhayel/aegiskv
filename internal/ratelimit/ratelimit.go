// Package ratelimit provides bounded-memory, per-key token-bucket limiting.
//
// Keys are principals (token ids) for authenticated traffic and remote IPs
// for authentication failures, so a misbehaving client cannot starve others
// and credential stuffing is throttled per source.
package ratelimit

import (
	"sync"
	"time"

	"golang.org/x/time/rate"
)

// Limiter holds one token bucket per key. Idle buckets are evicted and the
// total number of buckets is capped so an attacker cycling keys cannot
// exhaust memory: when full, new keys share a single overflow bucket.
type Limiter struct {
	rate     rate.Limit
	burst    int
	maxKeys  int
	idleTTL  time.Duration
	mu       sync.Mutex
	buckets  map[string]*bucket
	overflow *rate.Limiter
	lastGC   time.Time
	now      func() time.Time
}

type bucket struct {
	lim  *rate.Limiter
	seen time.Time
}

// New creates a limiter allowing perSecond requests per key with the given
// burst. perSecond <= 0 disables limiting.
func New(perSecond float64, burst, maxKeys int) *Limiter {
	if burst <= 0 {
		burst = 1
	}
	if maxKeys <= 0 {
		maxKeys = 10000
	}
	l := &Limiter{
		rate: rate.Limit(perSecond), burst: burst, maxKeys: maxKeys, idleTTL: 10 * time.Minute,
		buckets: map[string]*bucket{}, now: time.Now,
	}
	l.overflow = rate.NewLimiter(l.rate, burst)
	if perSecond <= 0 {
		l.rate = rate.Inf
	}
	return l
}

// Allow reports whether a request for key may proceed now.
func (l *Limiter) Allow(key string) bool {
	if l == nil || l.rate == rate.Inf {
		return true
	}
	now := l.now()
	l.mu.Lock()
	if now.Sub(l.lastGC) > time.Minute {
		l.gc(now)
	}
	b, ok := l.buckets[key]
	if !ok {
		if len(l.buckets) >= l.maxKeys {
			l.mu.Unlock()
			return l.overflow.AllowN(now, 1)
		}
		b = &bucket{lim: rate.NewLimiter(l.rate, l.burst)}
		l.buckets[key] = b
	}
	b.seen = now
	l.mu.Unlock()
	return b.lim.AllowN(now, 1)
}

func (l *Limiter) gc(now time.Time) {
	l.lastGC = now
	for k, b := range l.buckets {
		if now.Sub(b.seen) > l.idleTTL {
			delete(l.buckets, k)
		}
	}
}

// Len returns the number of tracked keys.
func (l *Limiter) Len() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.buckets)
}
