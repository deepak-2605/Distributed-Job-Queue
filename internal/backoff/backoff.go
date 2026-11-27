// Package backoff computes retry delays: exponential growth with a cap, plus
// jitter so a burst of failures doesn't retry in lockstep.
package backoff

import (
	"math/rand/v2"
	"time"
)

// Policy is an exponential backoff with "equal jitter": the delay for a
// retry is half the exponential value plus a random part of the other half,
// so it never drops below half and never exceeds the cap.
type Policy struct {
	Base time.Duration // delay before the first retry, before jitter
	Cap  time.Duration // largest delay, before jitter
}

// Default is 1 s, 2 s, 4 s, ... up to 5 minutes.
var Default = Policy{Base: time.Second, Cap: 5 * time.Minute}

// Delay returns the delay after the given failed attempt (1 = first attempt).
// r must be in [0, 1); pass rand.Float64() in production and a fixed value in
// tests.
func (p Policy) Delay(attempt int, r float64) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	d := p.Base
	for i := 1; i < attempt && d < p.Cap; i++ {
		d *= 2
	}
	if d > p.Cap {
		d = p.Cap
	}
	half := d / 2
	return half + time.Duration(r*float64(d-half))
}

// Next returns Delay with a random jitter.
func (p Policy) Next(attempt int) time.Duration {
	return p.Delay(attempt, rand.Float64())
}
