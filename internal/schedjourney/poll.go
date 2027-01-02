package schedjourney

import (
	"fmt"
	"time"
)

// Clock is the part of time a poll needs. The journey passes the wall clock; a test passes one whose Sleep
// moves Now, so a poll is driven past its deadline in no time and never sleeps to prove anything.
type Clock interface {
	Now() time.Time
	Sleep(time.Duration)
}

// WallClock is the real clock.
type WallClock struct{}

// Now is time.Now.
func (WallClock) Now() time.Time { return time.Now() }

// Sleep is time.Sleep.
func (WallClock) Sleep(d time.Duration) { time.Sleep(d) }

// Eventually calls check until it returns nil or timeout has passed on the clock, pausing interval between
// calls. It checks once more AT the deadline (so a condition that becomes true as the time runs out is not
// reported as a timeout), then gives up with an error that names the timeout and carries the last observation.
// It never waits without a bound: an interval that is not positive is refused, because a zero pause would spin
// on the broker and a negative one would never reach the deadline.
func Eventually(c Clock, timeout, interval time.Duration, check func() error) error {
	if interval <= 0 {
		return fmt.Errorf("poll interval %s must be positive", interval)
	}
	deadline := c.Now().Add(timeout)
	for {
		err := check()
		if err == nil {
			return nil
		}
		now := c.Now()
		if !now.Before(deadline) {
			return fmt.Errorf("condition not met within %s: %w", timeout, err)
		}
		pause := interval
		if left := deadline.Sub(now); left < pause {
			pause = left
		}
		c.Sleep(pause)
	}
}
