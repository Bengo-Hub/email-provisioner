package backoff

import (
	"testing"
	"time"
)

func TestDelayGrowsAndStaysWithinBounds(t *testing.T) {
	base, maxDelay := 10*time.Second, 5*time.Minute
	for attempt := 1; attempt <= 12; attempt++ {
		step := base << (attempt - 1)
		if step > maxDelay || step <= 0 {
			step = maxDelay
		}
		for i := 0; i < 200; i++ {
			d := Delay(attempt, base, maxDelay)
			if d < step/2 || d > step {
				t.Fatalf("attempt %d: delay %v outside [%v, %v]", attempt, d, step/2, step)
			}
		}
	}
}

func TestDelayNeverExceedsCapForHugeAttempts(t *testing.T) {
	for i := 0; i < 100; i++ {
		if d := Delay(1000, time.Second, time.Minute); d > time.Minute || d < 30*time.Second {
			t.Fatalf("delay %v outside the capped range", d)
		}
	}
}

func TestDelayDegenerateInputs(t *testing.T) {
	if d := Delay(3, 0, time.Minute); d != 0 {
		t.Fatalf("zero base: got %v", d)
	}
	if d := Delay(0, 2*time.Second, time.Minute); d < time.Second || d > 2*time.Second {
		t.Fatalf("attempt 0 should behave as attempt 1, got %v", d)
	}
}
