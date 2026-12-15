package yogadb

import (
	"fmt"
	"math/rand"
	"testing"
)

// checkIntervalViews: every cache entry's published view is its rows.
func checkIntervalViews(t *testing.T, db *FlexDB) int {
	t.Helper()
	n := 0
	for i := range db.cache.partitions {
		p := &db.cache.partitions[i]
		p.mu.Lock()
		if fce := p.tick; fce != nil {
			for {
				if !fce.loading.Load() {
					n++
					v, _ := fce.view()
					same := len(v) == fce.count && (len(v) == 0 || &v[0] == &fce.kvs[0])
					if !same {
						p.mu.Unlock()
						t.Fatalf("partition %d anchor %q: view has %d rows, entry %d", i, fce.anchor.key, len(v), fce.count)
					}
				}
				fce = fce.next
				if fce == p.tick {
					break
				}
			}
		}
		p.mu.Unlock()
	}
	return n
}

// TestIntervalViewsFollowRows: through flushes that insert into, append
// to, overwrite, delete from and split intervals, every cache entry's
// published view (what a lock-free reader reads) is its rows, and Gets
// (which read the views) see the newest values.
func TestIntervalViewsFollowRows(t *testing.T) {
	db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true})
	panicOn(err)
	defer db.Close()
	db.AllowReads()
	rng := rand.New(rand.NewSource(3))
	model := map[string]string{}
	for round := 0; round < 40; round++ {
		// Dense rounds go through the batch path; sparse ones (a key
		// or two per interval) through the single-key path.
		n := 3000
		if round%2 == 1 {
			n = 20
		}
		for i := 0; i < n; i++ {
			k := fmt.Sprintf("k%06d", rng.Intn(20000))
			if rng.Intn(5) == 0 {
				panicOn(db.sess().Delete(k))
				delete(model, k)
				continue
			}
			v := fmt.Sprintf("v%d-%d", round, i)
			_, err := db.sess().Put(k, []byte(v), 0)
			panicOn(err)
			model[k] = v
		}
		panicOn(db.sess().Sync())
		if n := checkIntervalViews(t, db); n == 0 {
			t.Fatalf("round %d: no cache entries", round)
		}
		for k, v := range model {
			got, ok, _, _, err := db.sess().Get(k)
			panicOn(err)
			if !ok || string(got) != v {
				t.Fatalf("round %d: Get(%s) = %q %v, want %q", round, k, got, ok, v)
			}
		}
	}
}
