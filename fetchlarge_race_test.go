package yogadb

import (
	"bytes"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestFetchLargeDuringRotation: FetchLarge, and KVcloser.Fetch after an
// ordered Find, on the database and inside Views, while the background
// flusher rotates and installs the memtables. FetchLarge read the memtables (db.mt, db.frozen) to find
// the value's vtyp with no read stripe, racing the rotation that replaces
// them (found by TestYogaDBAPI under -race). Run with -race.
func TestFetchLargeDuringRotation(t *testing.T) {
	db, _ := openTestDB(t, &Config{BackgroundFlushInterval: time.Millisecond})
	defer db.Close()
	const n = 200
	key := func(i int) string { return fmt.Sprintf("k%04d", i) }
	val := func(i, r int) []byte { return bytes.Repeat([]byte(fmt.Sprintf("%d.%d,", i, r)), 40) }
	for i := 0; i < n; i++ {
		_, err := db.sess().Put(key(i), val(i, 0), 0)
		panicOn(err)
	}
	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { // keeps the flusher rotating
		defer wg.Done()
		for r := 1; !stop.Load(); r++ {
			for i := 0; i < n; i += 7 {
				_, err := db.sess().Put(key(i), val(i, r), 0)
				panicOn(err)
			}
		}
	}()
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for j := 0; !stop.Load(); j++ {
				k := key((j*13 + g) % n)
				kvc, _, err := db.sess().Find(GTE, k)
				panicOn(err)
				if kvc == nil {
					continue
				}
				kv := kvc.KV
				if kv.HasVPtr() {
					v, _, _, err := db.sess().FetchLarge(&kv)
					panicOn(err)
					if len(v) == 0 {
						panic("empty large value")
					}
				}
				panicOn(kvc.Fetch())
				kvc.Close()
			}
		}(g)
	}
	for g := 0; g < 2; g++ { // the same inside Views, which hold no read stripe
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for j := 0; !stop.Load(); j++ {
				ro := must(db.sess().BeginView())
				for q := 0; q < 20; q++ {
					kvc, _, err := ro.Find(GTE, key((j*17+q+g)%n))
					panicOn(err)
					if kvc == nil {
						continue
					}
					kv := kvc.KV
					if kv.HasVPtr() {
						v, _, _, err := ro.FetchLarge(&kv)
						panicOn(err)
						if len(v) == 0 {
							panic("empty large value")
						}
					}
					panicOn(kvc.Fetch())
					kvc.Close()
				}
				ro.Close()
			}
		}(g)
	}
	time.Sleep(2 * time.Second)
	stop.Store(true)
	wg.Wait()
}
