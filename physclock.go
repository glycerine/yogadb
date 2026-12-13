package yogadb

import (
	"sync/atomic"
	"time"
	_ "unsafe" // go:linkname
)

// The runtime keeps nanotime linkname-able (go.dev/issue/67401).
//
//go:linkname runtime_nanotime runtime.nanotime
func runtime_nanotime() int64

// physClock maps the monotonic clock to wall time: wall time is wall plus
// the monotonic time since mono.
type physClock struct {
	wall, mono int64
}

var physBase atomic.Pointer[physClock]

// physRecal is how often physNow reads the wall clock again, so that it
// follows the wall clock's steps within this much.
const physRecal = int64(time.Millisecond)

// physNow is time.Now().UnixNano(), read from the monotonic clock alone
// (one clock read, where time.Now makes two) and mapped to wall time by a
// base taken from time.Now at most physRecal ago. A new base may put it
// back a little; the HLC takes the larger of its last value and this.
func physNow() int64 {
	m := runtime_nanotime()
	b := physBase.Load()
	if b == nil || m-b.mono >= physRecal || m < b.mono {
		m0 := runtime_nanotime()
		w := time.Now().UnixNano()
		m1 := runtime_nanotime()
		b = &physClock{wall: w, mono: m0 + (m1-m0)/2}
		physBase.Store(b)
		return w
	}
	return b.wall + (m - b.mono)
}
