package bench

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"strconv"
	"testing"
	"time"

	"github.com/glycerine/yogadb"
	treedb "github.com/snissn/gomap/TreeDB"
)

// TestPutProfile profiles the OnlinePut phase (1M single-key overwrites
// after a 1M-key bulk load) for YogaDB and TreeDB, reporting wall time per
// Put (with and without the final sync), allocations, and CPU profiles.
// Opt-in; results are in perf.md:
//
//	PUT_PROFILE=1 PUT_VSIZE=256 PUT_OUT=/some/dir go test -run TestPutProfile -v -timeout 60m
//
// PUT_VSIZE=21 loads 21-byte values (the key bytes) and overwrites them with
// random 21-byte values; other sizes use random bytes for both. Writes
// cpu.<eng>.prof and allocs.<eng>.prof into PUT_OUT.
func TestPutProfile(t *testing.T) {
	if os.Getenv("PUT_PROFILE") == "" {
		t.Skip("set PUT_PROFILE=1")
	}
	outDir := os.Getenv("PUT_OUT")
	vsize, _ := strconv.Atoi(os.Getenv("PUT_VSIZE"))
	if vsize == 0 {
		vsize = 256
	}
	const n = 1_000_000
	keys := auditKeys(n, 0)
	var vals, newVals [][]byte
	if vsize == 21 {
		vals = keys
		newVals = auditRandomValues(n, 21, 2)
	} else {
		vals = auditRandomValues(n, vsize, 1)
		newVals = auditRandomValues(n, vsize, 2)
	}
	probe := func(i int) int { return int((uint64(i)*2654435761 + 12345) % uint64(n)) }

	profile := func(eng string, put func(k, v []byte), sync func()) {
		runtime.GC()
		cf, err := os.Create(filepath.Join(outDir, "cpu."+eng+".prof"))
		panicOn(err)
		runtime.MemProfileRate = 64 << 10
		var ms0, ms1 runtime.MemStats
		runtime.ReadMemStats(&ms0)
		panicOn(pprof.StartCPUProfile(cf))
		t0 := time.Now()
		for i := 0; i < n; i++ {
			j := probe(i + n/2)
			put(keys[j], newVals[j])
		}
		putEl := time.Since(t0)
		sync()
		el := time.Since(t0)
		pprof.StopCPUProfile()
		cf.Close()
		runtime.ReadMemStats(&ms1)
		af, err := os.Create(filepath.Join(outDir, "allocs."+eng+".prof"))
		panicOn(err)
		panicOn(pprof.Lookup("allocs").WriteTo(af, 0))
		af.Close()
		t.Logf("%s vsize=%d: %v/put (%v/put before final sync), %.0f allocs/put, %.0f B alloc/put, GCs=%d",
			eng, vsize, el/n, putEl/n,
			float64(ms1.Mallocs-ms0.Mallocs)/n, float64(ms1.TotalAlloc-ms0.TotalAlloc)/n, ms1.NumGC-ms0.NumGC)
	}

	{
		dir := t.TempDir()
		db, err := yogadb.OpenFlexDB(dir, &yogadb.Config{OmitMemWalFsync: true})
		panicOn(err)
		sess := db.NewSessionPerGoro()
		db.AllowReads()
		b := sess.NewBatch()
		for i, k := range keys {
			panicOn(b.SetBytes(k, vals[i], 0))
			if (i+1)%10000 == 0 {
				_, err := b.Commit(false)
				panicOn(err)
				b = sess.NewBatch()
			}
		}
		_, err = b.Commit(false)
		panicOn(err)
		panicOn(sess.Sync())
		profile("yogadb", func(k, v []byte) {
			_, err := sess.Put(string(k), v, 0)
			panicOn(err)
		}, func() { panicOn(sess.Sync()) })
		db.Close()
	}
	for _, p := range []struct {
		name string
		prof treedb.Profile
	}{{"treedb-fast", treedb.ProfileFast}, {"treedb-walonfast", treedb.ProfileWALOnFast}} {
		dir := t.TempDir()
		db, err := treedb.Open(treedb.OptionsFor(p.prof, dir))
		panicOn(err)
		b := db.NewBatch()
		for i, k := range keys {
			panicOn(b.Set(k, vals[i]))
			if (i+1)%10000 == 0 {
				panicOn(b.Write())
				panicOn(b.Close())
				b = db.NewBatch()
			}
		}
		panicOn(b.Write())
		panicOn(b.Close())
		panicOn(db.Checkpoint())
		profile(p.name, func(k, v []byte) { panicOn(db.Set(k, v)) }, func() { panicOn(db.Checkpoint()) })
		db.Close()
	}
	fmt.Println("profiles in", outDir)
}
