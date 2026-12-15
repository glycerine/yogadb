package yogadb

import (
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestLockingConvoyTable measures hot Puts against hot Gets: the table of
// NEW_LOCKING.md, sections 1 and 14. It is a measurement, not a check, so
// it runs only when asked:
//
//	YOGADB_CONVOY=1 go test -v -run TestLockingConvoyTable .
//
// YOGADB_CONVOY_CASE=writers,readers runs one row; YOGADB_CONVOY_KEYS and
// YOGADB_CONVOY_DUR change the key count (default 100000) and the length
// of each row (default 3s). With millions of keys and a duration over the
// 5s flush interval, the rows include large background flushes.
func TestLockingConvoyTable(t *testing.T) {
	if os.Getenv("YOGADB_CONVOY") == "" {
		t.Skip("set YOGADB_CONVOY=1 to run")
	}
	type row struct{ writers, readers int }
	rows := []row{{1, 0}, {1, 4}, {1, 47}, {8, 0}, {8, 4}, {8, 47}, {47, 0}, {24, 24}}
	if v := os.Getenv("YOGADB_CONVOY_CASE"); v != "" {
		var r row
		if _, err := fmt.Sscanf(v, "%d,%d", &r.writers, &r.readers); err != nil {
			t.Fatalf("YOGADB_CONVOY_CASE=%q: %v", v, err)
		}
		rows = []row{r}
	}
	nkeys := 100000
	if v := os.Getenv("YOGADB_CONVOY_KEYS"); v != "" {
		if _, err := fmt.Sscanf(v, "%d", &nkeys); err != nil {
			t.Fatalf("YOGADB_CONVOY_KEYS=%q: %v", v, err)
		}
	}
	dur := 3 * time.Second
	if v := os.Getenv("YOGADB_CONVOY_DUR"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			t.Fatalf("YOGADB_CONVOY_DUR=%q: %v", v, err)
		}
		dur = d
	}
	keys := make([]string, nkeys)
	for i := range keys {
		keys[i] = fmt.Sprintf("key%09d", i)
	}
	val := make([]byte, 32)

	for _, r := range rows {
		db, err := OpenFlexDB(t.TempDir(), nil)
		panicOn(err)
		db.AllowReads()
		for _, k := range keys {
			_, err := db.sess().Put(k, val, 0)
			panicOn(err)
		}
		panicOn(db.sess().Sync())

		var stop atomic.Bool
		var puts, gets atomic.Int64
		var wg sync.WaitGroup
		for w := 0; w < r.writers; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				n := int64(0)
				for i := w * 7919; !stop.Load(); i++ {
					_, err := db.sess().Put(keys[i%nkeys], val, 0)
					panicOn(err)
					n++
				}
				puts.Add(n)
			}(w)
		}
		for g := 0; g < r.readers; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				n := int64(0)
				for i := g * 104729; !stop.Load(); i++ {
					_, _, _, _, err := db.sess().Get(keys[i%nkeys])
					panicOn(err)
					n++
				}
				gets.Add(n)
			}(g)
		}
		time.Sleep(dur)
		stop.Store(true)
		wg.Wait()
		fmt.Printf("writers %2d readers %2d  puts/s %10.0f  gets/s %11.0f\n", r.writers, r.readers,
			float64(puts.Load())/dur.Seconds(), float64(gets.Load())/dur.Seconds())
		db.Close()
	}
}
