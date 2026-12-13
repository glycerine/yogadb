package yogadb

import (
	"testing"
	"time"
)

// physNow stays within a few milliseconds of the wall clock, and, read
// again and again, never runs backwards by more than a recalibration can
// move it.
func TestPhysNowTracksWallClock(t *testing.T) {
	prev := physNow()
	deadline := time.Now().Add(50 * time.Millisecond)
	for n := 0; time.Now().Before(deadline); n++ {
		a := time.Now().UnixNano()
		p := physNow()
		b := time.Now().UnixNano()
		if p < a-int64(2*time.Millisecond) || p > b+int64(2*time.Millisecond) {
			t.Fatalf("physNow %d not within 2ms of the wall clock [%d, %d]", p, a, b)
		}
		if p < prev-int64(time.Millisecond) {
			t.Fatalf("physNow went back %v", time.Duration(prev-p))
		}
		prev = p
		if n%1000 == 0 {
			time.Sleep(100 * time.Microsecond)
		}
	}
}
