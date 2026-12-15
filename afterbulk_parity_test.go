package yogadb

import (
	"testing"
	"time"
)

// TestAfterBulkLoadParityWithNormalLoad guards the intent of AllowReads():
// once the read-disabled bulk-load phase ends, the database must be in
// ordinary online mode. A bulk-loaded DB, given the same post-AllowReads
// workload (gets, new-key puts, overwrites, scan) as a DB loaded through the
// normal online path, must end with the same contents and must not use more
// space. Timings are logged only (not asserted) to avoid flakiness.
func TestAfterBulkLoadParityWithNormalLoad(t *testing.T) {
	all := generateBenchKeysNseed(100_000, 0)
	keys, newKeys := all[:50_000], all[50_000:]

	type result struct {
		liveAfterLoad, liveEnd int64
		ffEnd                  uint64
		count                  int
	}
	run := func(bulk bool) (r result) {
		label := "NORMAL"
		if bulk {
			label = "BULK"
		}
		dir := t.TempDir()
		db, err := OpenFlexDB(dir, &Config{DisableBackgroundFlush: true})
		panicOn(err)
		defer db.Close()
		if !bulk {
			db.AllowReads() // normal online mode for the load
		}
		t0 := time.Now()
		b := db.sess().NewBatch()
		for i, k := range keys {
			panicOn(b.SetBytes(k, k, 0))
			if (i+1)%10000 == 0 {
				_, err := b.Commit(false)
				panicOn(err)
				b = db.sess().NewBatch()
			}
		}
		_, err = b.Commit(false)
		panicOn(err)
		panicOn(db.sess().Sync())
		db.AllowReads()
		if !db.mt.empty.Load() || db.mt.bulk.count != 0 {
			t.Fatalf("%s: bulk state not cleared after AllowReads", label)
		}
		r.liveAfterLoad = must(db.sess().MetricsSinceOpen()).KVBlocksTotalLiveBytes
		t.Logf("%s load %v", label, time.Since(t0))

		t0 = time.Now()
		for _, k := range keys {
			v, found, _, _, err := db.sess().Get(string(k))
			panicOn(err)
			if !found || string(v) != string(k) {
				t.Fatalf("%s: bad get %q", label, k)
			}
		}
		t.Logf("%s gets %v", label, time.Since(t0))

		t0 = time.Now()
		for i, k := range newKeys {
			_, err := db.sess().Put(string(k), k, 0)
			panicOn(err)
			if (i+1)%10000 == 0 {
				panicOn(db.sess().Sync())
			}
		}
		for i := range keys {
			_, err := db.sess().Put(string(keys[i]), newKeys[i], 0)
			panicOn(err)
			if (i+1)%10000 == 0 {
				panicOn(db.sess().Sync())
			}
		}
		panicOn(db.sess().Sync())
		t.Logf("%s puts+overwrites %v", label, time.Since(t0))

		db.sess().View(func(ro *ReadOnlyTx) error {
			ro.Ascend("", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
				r.count++
				return true
			})
			return nil
		})
		m := must(db.sess().MetricsSinceOpen())
		r.liveEnd = m.KVBlocksTotalLiveBytes
		r.ffEnd = db.ff.Size()
		t.Logf("%s liveAfterLoad=%d liveEnd=%d ffEnd=%d count=%d", label, r.liveAfterLoad, r.liveEnd, r.ffEnd, r.count)
		return
	}

	normal := run(false)
	bulk := run(true)

	if bulk.count != normal.count || bulk.count != len(all) {
		t.Fatalf("count mismatch: bulk=%d normal=%d want=%d", bulk.count, normal.count, len(all))
	}
	// Allow 5% slack; in practice bulk is equal or smaller (tighter packing).
	if float64(bulk.liveAfterLoad) > 1.05*float64(normal.liveAfterLoad) {
		t.Fatalf("bulk-loaded DB larger after load: %d vs %d", bulk.liveAfterLoad, normal.liveAfterLoad)
	}
	if float64(bulk.liveEnd) > 1.05*float64(normal.liveEnd) {
		t.Fatalf("bulk-loaded DB larger after post-AllowReads workload: %d vs %d", bulk.liveEnd, normal.liveEnd)
	}
	if float64(bulk.ffEnd) > 1.05*float64(normal.ffEnd) {
		t.Fatalf("bulk-loaded FlexSpace larger after workload: %d vs %d", bulk.ffEnd, normal.ffEnd)
	}
}
