package backoff

import (
	"testing"
	"time"
)

func TestDelay(t *testing.T) {
	p := Policy{Base: time.Second, Cap: 10 * time.Second}
	tests := []struct {
		attempt int
		r       float64
		want    time.Duration
	}{
		{attempt: 1, r: 0, want: 500 * time.Millisecond}, // half of 1 s
		{attempt: 1, r: 0.999999, want: 999999500 * time.Nanosecond},
		{attempt: 2, r: 0, want: time.Second},                        // half of 2 s
		{attempt: 3, r: 0.5, want: 3 * time.Second},                  // 2 s + 0.5 * 2 s
		{attempt: 4, r: 0, want: 4 * time.Second},                    // half of 8 s
		{attempt: 5, r: 0, want: 5 * time.Second},                    // 16 s capped to 10 s, half
		{attempt: 50, r: 0.999999, want: 9999995 * time.Microsecond}, // capped, no overflow
		{attempt: 0, r: 0, want: 500 * time.Millisecond},             // treated as 1
	}
	for _, tt := range tests {
		if got := p.Delay(tt.attempt, tt.r); got != tt.want {
			t.Errorf("Delay(%d, %v) = %v, want %v", tt.attempt, tt.r, got, tt.want)
		}
	}
}

func TestNextStaysInBounds(t *testing.T) {
	p := Policy{Base: 100 * time.Millisecond, Cap: time.Second}
	for attempt := 1; attempt <= 10; attempt++ {
		lo := p.Delay(attempt, 0)
		hi := p.Delay(attempt, 0.9999999)
		for range 100 {
			if d := p.Next(attempt); d < lo || d > hi {
				t.Fatalf("Next(%d) = %v, outside [%v, %v]", attempt, d, lo, hi)
			}
		}
	}
}
