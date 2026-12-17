package ratelimit

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestPerKeyIsolation(t *testing.T) {
	l := New(1, 5, 100)
	clock := time.Unix(1000, 0)
	l.now = func() time.Time { return clock }
	for i := 0; i < 5; i++ {
		if !l.Allow("noisy") {
			t.Fatalf("burst request %d denied", i)
		}
	}
	if l.Allow("noisy") {
		t.Fatal("burst exceeded but allowed")
	}
	if !l.Allow("quiet") {
		t.Fatal("independent key throttled by another key")
	}
	clock = clock.Add(time.Second)
	if !l.Allow("noisy") {
		t.Fatal("bucket did not refill")
	}
}

func TestBoundedMemory(t *testing.T) {
	l := New(1, 1, 10)
	clock := time.Unix(1000, 0)
	l.now = func() time.Time { return clock }
	for i := 0; i < 1000; i++ {
		l.Allow(fmt.Sprintf("k%d", i))
	}
	if l.Len() > 10 {
		t.Fatalf("tracked %d keys, cap is 10", l.Len())
	}
	// Overflow keys share one bucket, so cycling keys does not bypass limits.
	allowed := 0
	for i := 0; i < 100; i++ {
		if l.Allow(fmt.Sprintf("attacker-%d", i)) {
			allowed++
		}
	}
	if allowed > 1 {
		t.Fatalf("overflow bucket allowed %d requests", allowed)
	}
	clock = clock.Add(11 * time.Minute)
	l.Allow("fresh")
	if l.Len() != 1 {
		t.Fatalf("idle buckets not evicted: %d", l.Len())
	}
}

func TestDisabledAndConcurrent(t *testing.T) {
	var nilL *Limiter
	if !nilL.Allow("x") || !New(0, 0, 0).Allow("x") {
		t.Fatal("disabled limiter must allow")
	}
	l := New(1e6, 1000, 1000)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				l.Allow(fmt.Sprintf("g%d-%d", g, i%50))
			}
		}(g)
	}
	wg.Wait()
}
