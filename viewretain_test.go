package yogadb

import (
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

// TestPublishDropsOldRows: once an interval-cache entry publishes rows in
// a new array, the old array is garbage when no reader holds it: the
// headers publish fills must not keep it live (a split's right side, and
// every insert that reallocates, would otherwise pin the array before).
func TestPublishDropsOldRows(t *testing.T) {
	var freed atomic.Bool
	fce := &intervalCacheEntry{}
	func() {
		old := make([]KV, 64)
		runtime.SetFinalizer(&old[0], func(*KV) { freed.Store(true) })
		fce.kvs, fce.count = old, len(old)
		fce.publish()
	}()
	for i := 0; i < 3; i++ { // later publishes, in new arrays
		fce.kvs = make([]KV, 64+i)
		fce.count = len(fce.kvs)
		fce.publish()
	}
	for i := 0; i < 20 && !freed.Load(); i++ {
		runtime.GC()
		time.Sleep(10 * time.Millisecond)
	}
	runtime.KeepAlive(fce)
	if !freed.Load() {
		t.Fatalf("the first rows array is still live after newer ones were published")
	}
}
