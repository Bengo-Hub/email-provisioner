// Package backoff computes retry delays: exponential growth from a base, a hard cap, and jitter
// so that many failing items never retry in lockstep against a dependency that has just recovered.
package backoff

import (
	"math/rand/v2"
	"time"
)

// Delay returns the wait before retry number attempt (1-based). The step doubles from base per
// attempt up to maxDelay, and the result is drawn from [step/2, step] ("equal jitter"), so it is
// never below half the step and never above maxDelay. A non-positive base or maxDelay returns 0.
func Delay(attempt int, base, maxDelay time.Duration) time.Duration {
	if base <= 0 || maxDelay <= 0 {
		return 0
	}
	if attempt < 1 {
		attempt = 1
	}
	step := base
	for i := 1; i < attempt && step < maxDelay; i++ {
		step *= 2
	}
	if step > maxDelay {
		step = maxDelay
	}
	half := step / 2
	return half + time.Duration(rand.Int64N(int64(step-half)+1))
}
