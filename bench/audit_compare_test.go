package bench

import (
	"context"
	"fmt"
	"io/fs"
	mathrand "math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/glycerine/yogadb"
	treedb "github.com/snissn/gomap/TreeDB"
)

// TestAuditCompare reproduces the external audit's million-key comparison
// (YogaDB vs TreeDB): Insert, Disk pre->post Compact, Compact time, ScanCnt
// (keys only), ScanKV (key+value), RandGet, OnlinePut (single-key
// overwrites with a new value). Opt-in:
//
//	AUDIT_COMPARE=1 go test -run TestAuditCompare -v -timeout 60m
//
// AUDIT_SETS=kk1m,json1m,kk2m selects datasets (default all).
func TestAuditCompare(t *testing.T) {
	if os.Getenv("AUDIT_COMPARE") == "" {
		t.Skip("set AUDIT_COMPARE=1 to run")
	}
	type dataset struct {
		name string
		n    int
		json bool
	}
	sets := []dataset{
		{"kk1m", 1_000_000, false},
		{"json1m", 1_000_000, true},
		{"kk2m", 2_000_000, false},
	}
	want := os.Getenv("AUDIT_SETS")

	var out strings.Builder
	for _, ds := range sets {
		if want != "" && !strings.Contains(want, ds.name) {
			continue
		}
		keys := auditKeys(ds.n, 0)
		vals := make([][]byte, len(keys))
		newVals := make([][]byte, len(keys))
		for i, k := range keys {
			if ds.json {
				vals[i] = auditJSON(k, i, 0)
				newVals[i] = auditJSON(k, i, 1)
			} else {
				vals[i] = k
				newVals[i] = []byte(strings.ToUpper(string(k))) // same 21B size, different bytes
			}
		}
		vdesc := "21B"
		if ds.json {
			vdesc = "256B JSON"
		}
		auditTable(t, &out, ds.name, vdesc, keys, vals, newVals)
	}
	t.Logf("\n%s", out.String())
}

// TestAuditCompareIncompressibleRandomLargeValues is the 256B-value
// comparison with values of uniformly random bytes. The JSON set favors
// TreeDB: its always-on compaction compresses the repetitive JSON, while
// YogaDB leaves compression to the user. Random values cannot be
// compressed, so this set shows what TreeDB's always-on compaction costs
// (time, CPU) when it buys no space. Opt-in:
//
//	AUDIT_COMPARE=1 go test -run TestAuditCompareIncompressibleRandomLargeValues -v -timeout 60m
func TestAuditCompareIncompressibleRandomLargeValues(t *testing.T) {
	if os.Getenv("AUDIT_COMPARE") == "" {
		t.Skip("set AUDIT_COMPARE=1 to run")
	}
	const n = 1_000_000
	keys := auditKeys(n, 0)
	vals := auditRandomValues(n, 256, 1)
	newVals := auditRandomValues(n, 256, 2) // overwrites: fresh random bytes
	var out strings.Builder
	auditTable(t, &out, "rand1m", "256B incompressible random", keys, vals, newVals)
	t.Logf("\n%s", out.String())
}

// auditRandomValues returns n values of size bytes each from a seeded
// ChaCha8 stream (incompressible, reproducible).
func auditRandomValues(n, size int, seed byte) [][]byte {
	var s [32]byte
	s[0] = seed
	r := mathrand.NewChaCha8(s)
	backing := make([]byte, n*size)
	r.Read(backing)
	vals := make([][]byte, n)
	for i := range vals {
		vals[i] = backing[i*size : (i+1)*size : (i+1)*size]
	}
	return vals
}

var auditEngines = []string{"YogaDB bulk-then-AllowReads", "YogaDB online RW nofsync", "TreeDB fast", "TreeDB wal_on_fast"}

func auditTable(t *testing.T, out *strings.Builder, name, vdesc string, keys, vals, newVals [][]byte) {
	fmt.Fprintf(out, "\n### %d keys x 21B/%s\n\n", len(keys), vdesc)
	fmt.Fprintf(out, "| Engine / Mode | Insert | Disk Pre -> Post | Compact | ScanCnt | ScanKV | RandGet | OnlinePut | Disk after Puts |\n")
	fmt.Fprintf(out, "|---|---|---|---|---|---|---|---|---|\n")
	for _, eng := range auditEngines {
		r := auditRun(t, eng, keys, vals, newVals)
		fmt.Fprintf(out, "| %s | %s | %.2fM -> %.2fM | %s | %.1f ns | %.1f ns | %s | %s | %.2fM |\n",
			eng, r.insert.Round(time.Millisecond), r.pre/(1<<20), r.post/(1<<20), r.compact.Round(time.Millisecond),
			r.scanCnt, r.scanKV, r.randGet.Round(time.Nanosecond), r.onlinePut.Round(time.Nanosecond), r.afterPuts/(1<<20))
		t.Logf("%s %s done", name, eng)
	}
}

type auditResult struct {
	insert, compact    time.Duration
	pre, post          float64
	scanCnt, scanKV    float64
	randGet, onlinePut time.Duration
	afterPuts          float64 // directory size after the OnlinePut phase
}

const auditOps = 100_000

// auditPutOps is the OnlinePut write count: at least 1M (and at least the
// key count), so the phase runs well past YogaDB's memtable and caches and
// into the regime of steady-state flushing and compaction.
func auditPutOps(n int) int { return max(1_000_000, n) }

func auditRun(t *testing.T, eng string, keys, vals, newVals [][]byte) (r auditResult) {
	dir := t.TempDir()
	n := len(keys)
	// Same pseudo-random probe order for every engine.
	probe := func(i int) int { return int((uint64(i)*2654435761 + 12345) % uint64(n)) }

	if strings.HasPrefix(eng, "YogaDB") {
		bulk := strings.Contains(eng, "bulk")
		db, err := yogadb.OpenFlexDB(dir, &yogadb.Config{OmitMemWalFsync: true})
		panicOn(err)
		sess := db.NewSessionPerGoro()
		defer db.Close()
		if !bulk {
			db.AllowReads()
		}
		t0 := time.Now()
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
		db.AllowReads()
		r.insert = time.Since(t0)
		r.pre = auditDirSize(dir)

		t0 = time.Now()
		_, err = sess.VacuumKV()
		panicOn(err)
		_, err = sess.VacuumVLOG()
		panicOn(err)
		r.compact = time.Since(t0)
		r.post = auditDirSize(dir)

		t0 = time.Now()
		cnt := 0
		sess.View(func(ro *yogadb.ReadOnlyTx) error {
			it := ro.NewIter()
			for it.SeekFirst(); it.Valid(); it.Next() {
				_ = it.Key()
				cnt++
			}
			it.Close()
			return nil
		})
		r.scanCnt = float64(time.Since(t0).Nanoseconds()) / float64(cnt)
		t0 = time.Now()
		cnt, sum := 0, 0
		sess.View(func(ro *yogadb.ReadOnlyTx) error {
			ro.Ascend("", func(key string, value []byte, vtyp uint64, hlc yogadb.HLC) bool {
				cnt++
				sum += len(value)
				return true
			})
			return nil
		})
		r.scanKV = float64(time.Since(t0).Nanoseconds()) / float64(cnt)
		if cnt != n {
			t.Fatalf("%s: scanned %d keys, want %d", eng, cnt, n)
		}

		t0 = time.Now()
		for i := 0; i < auditOps; i++ {
			j := probe(i)
			v, found, _, _, err := sess.Get(string(keys[j]))
			panicOn(err)
			if !found || len(v) != len(vals[j]) {
				t.Fatalf("%s: bad get", eng)
			}
		}
		r.randGet = time.Since(t0) / auditOps

		puts := auditPutOps(n)
		t0 = time.Now()
		for i := 0; i < puts; i++ {
			j := probe(i + n/2)
			_, err := sess.Put(string(keys[j]), newVals[j], 0)
			panicOn(err)
		}
		panicOn(sess.Sync()) // count the deferred flush work
		r.onlinePut = time.Since(t0) / time.Duration(puts)
		r.afterPuts = auditDirSize(dir)
		return
	}

	profile := treedb.ProfileFast
	if strings.Contains(eng, "wal_on_fast") {
		profile = treedb.ProfileWALOnFast
	}
	db, err := treedb.Open(treedb.OptionsFor(profile, dir))
	panicOn(err)
	defer db.Close()
	t0 := time.Now()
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
	r.insert = time.Since(t0)
	r.pre = auditDirSize(dir)

	t0 = time.Now()
	_, err = db.CompactStorage(context.Background(), treedb.CompactStorageOptions{})
	panicOn(err)
	r.compact = time.Since(t0)
	r.post = auditDirSize(dir)

	t0 = time.Now()
	it, err := db.Iterator(nil, nil)
	panicOn(err)
	cnt := 0
	for ; it.Valid(); it.Next() {
		_ = it.Key()
		cnt++
	}
	panicOn(it.Close())
	r.scanCnt = float64(time.Since(t0).Nanoseconds()) / float64(cnt)
	t0 = time.Now()
	it, err = db.Iterator(nil, nil)
	panicOn(err)
	cnt, sum := 0, 0
	for ; it.Valid(); it.Next() {
		_ = it.Key()
		sum += len(it.Value())
		cnt++
	}
	panicOn(it.Close())
	r.scanKV = float64(time.Since(t0).Nanoseconds()) / float64(cnt)
	if cnt != n {
		t.Fatalf("%s: scanned %d keys, want %d", eng, cnt, n)
	}

	t0 = time.Now()
	for i := 0; i < auditOps; i++ {
		j := probe(i)
		v, err := db.Get(keys[j])
		panicOn(err)
		if len(v) != len(vals[j]) {
			t.Fatalf("%s: bad get", eng)
		}
	}
	r.randGet = time.Since(t0) / auditOps

	t0 = time.Now()
	puts := auditPutOps(n)
	for i := 0; i < puts; i++ {
		j := probe(i + n/2)
		panicOn(db.Set(keys[j], newVals[j]))
	}
	panicOn(db.Checkpoint()) // count the deferred flush work
	r.onlinePut = time.Since(t0) / time.Duration(puts)
	r.afterPuts = auditDirSize(dir)
	return
}

func auditKeys(n int, seed0 byte) [][]byte {
	var seed [32]byte
	seed[0] = seed0
	prng := newPRNG(seed)
	keys := make([][]byte, 0, n)
	dup := make(map[string]bool, n)
	for len(keys) < n {
		cid := prng.NewCallID()
		if dup[cid] {
			continue
		}
		dup[cid] = true
		keys = append(keys, []byte(cid))
	}
	return keys
}

// auditJSON makes a 256-byte JSON-ish document with realistic repetition.
func auditJSON(k []byte, i, gen int) []byte {
	v := fmt.Sprintf(`{"id":"%s","gen":%d,"seq":%d,"user":"user%07d","status":"active","tags":["alpha","beta","gamma"],"score":%d.%03d,"region":"us-east-%d","note":"lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor"}`,
		k, gen, i, (i*7919)%9999991, i%1000, (i+gen)%997, i%4)
	for len(v) < 256 {
		v += " "
	}
	return []byte(v[:256])
}

func auditDirSize(dir string) float64 {
	var n int64
	filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			if fi, err := d.Info(); err == nil {
				n += fi.Size()
			}
		}
		return nil
	})
	return float64(n)
}
