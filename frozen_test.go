package yogadb

import (
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glycerine/vfs"
)

// Tests for the frozen memtable and the chunked background flush
// (memtable_frozen.go, NEW_LOCKING.md).

// frozenModel is what the database should hold: key -> value, absent if
// deleted.
type frozenModel map[string]string

func frozenBigValue(tag string, i int) string {
	// over vlogInlineThreshold, so it is stored in the VLOG
	return fmt.Sprintf("%s-%06d-%s", tag, i, "0123456789012345678901234567890123456789012345678901234567890123456789")
}

func frozenPut(t *testing.T, db *FlexDB, model frozenModel, key, val string) {
	t.Helper()
	if _, err := db.Put(key, []byte(val), 0); err != nil {
		t.Fatalf("Put %q: %v", key, err)
	}
	model[key] = val
}

func frozenDel(t *testing.T, db *FlexDB, model frozenModel, key string) {
	t.Helper()
	if err := db.Delete(key); err != nil {
		t.Fatalf("Delete %q: %v", key, err)
	}
	delete(model, key)
}

// frozenVerify checks point reads, both scan directions, seeks and the
// live-key counters against the model.
func frozenVerify(t *testing.T, db *FlexDB, model frozenModel, gone []string, phase string) {
	t.Helper()
	keys := make([]string, 0, len(model))
	var wantBig, wantSmall int64
	for k, v := range model {
		keys = append(keys, k)
		if len(v) > vlogInlineThreshold {
			wantBig++
		} else {
			wantSmall++
		}
	}
	sort.Strings(keys)

	for _, k := range keys {
		got, found, _, _, err := db.Get(k)
		if err != nil {
			t.Fatalf("%s: Get %q: %v", phase, k, err)
		}
		if !found || string(got) != model[k] {
			t.Fatalf("%s: Get %q = (%q, %v), want %q", phase, k, got, found, model[k])
		}
	}
	for _, k := range gone {
		if _, ok := model[k]; ok {
			continue
		}
		got, found, _, _, err := db.Get(k)
		if err != nil {
			t.Fatalf("%s: Get %q: %v", phase, k, err)
		}
		if found {
			t.Fatalf("%s: Get of deleted key %q found %q", phase, k, got)
		}
	}

	if got := db.LenExact(); got != int64(len(model)) {
		t.Fatalf("%s: Len = %d, want %d", phase, got, len(model))
	}
	if big, small := db.LenBigSmallExact(); big != wantBig || small != wantSmall {
		t.Fatalf("%s: LenBigSmall = (%d, %d), want (%d, %d)", phase, big, small, wantBig, wantSmall)
	}

	err := db.View(func(ro *ReadOnlyTx) error {
		i := 0
		ro.Ascend("", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
			if i >= len(keys) || key != keys[i] {
				t.Fatalf("%s: ascend position %d: got key %q, want %q", phase, i, key, keys[min(i, len(keys)-1)])
			}
			if len(model[key]) <= vlogInlineThreshold && string(value) != model[key] {
				t.Fatalf("%s: ascend %q: got value %q, want %q", phase, key, value, model[key])
			}
			i++
			return true
		})
		if i != len(keys) {
			t.Fatalf("%s: ascend saw %d keys, want %d", phase, i, len(keys))
		}
		i = len(keys) - 1
		ro.Descend("", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
			if i < 0 || key != keys[i] {
				t.Fatalf("%s: descend position %d: got key %q", phase, i, key)
			}
			i--
			return true
		})
		if i != -1 {
			t.Fatalf("%s: descend stopped with %d keys unseen", phase, i+1)
		}
		if n := ro.LenExact(); n != int64(len(model)) {
			t.Fatalf("%s: View Len = %d, want %d", phase, n, len(model))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("%s: View: %v", phase, err)
	}

	// Ordered Find outside a View.
	for i := 0; i < len(keys); i += max(1, len(keys)/50) {
		kvc, exact, err := db.Find(GTE, keys[i])
		if err != nil || kvc == nil || !exact || kvc.Key != keys[i] {
			t.Fatalf("%s: Find(GTE, %q) = (%v, exact=%v, err=%v)", phase, keys[i], kvc, exact, err)
		}
		kvc.Close()
		kvc, _, err = db.Find(GT, keys[i])
		if err != nil {
			t.Fatalf("%s: Find(GT, %q): %v", phase, keys[i], err)
		}
		if i+1 < len(keys) {
			if kvc == nil || kvc.Key != keys[i+1] {
				t.Fatalf("%s: Find(GT, %q) = %v, want %q", phase, keys[i], kvc, keys[i+1])
			}
		} else if kvc != nil {
			t.Fatalf("%s: Find(GT, last key) = %q, want nothing", phase, kvc.Key)
		}
		if kvc != nil {
			kvc.Close()
		}
	}
}

// frozenRotateAndInstallSome rotates the active memtable and installs
// about nGroups anchor groups of it, leaving the rest frozen.
func frozenRotateAndInstallSome(t *testing.T, db *FlexDB, nGroups int) {
	t.Helper()
	db.topMutRW.Lock()
	defer db.topMutRW.Unlock()
	if db.frozen == nil {
		if !db.canRotateXLocked() {
			t.Fatalf("cannot rotate")
		}
		if err := db.rotateXLocked(); err != nil {
			t.Fatalf("rotate: %v", err)
		}
	}
	for i := 0; i < nGroups && db.frozen != nil; i++ {
		done, err := db.flushMemtableChunk(db.frozen, true, time.Nanosecond)
		if err != nil {
			t.Fatalf("flush chunk: %v", err)
		}
		if done {
			t.Fatalf("the frozen memtable was fully installed after %d chunks; the test needs it part way", i+1)
		}
	}
}

func TestFrozen_ReadsAndCountsDuringChunkedFlush(t *testing.T) {
	for _, kind := range []MemtableKind{MemtableKeyStable, MemtableWormhole} {
		t.Run(kind.String(), func(t *testing.T) {
			dir := "test_frozen_reads_" + kind.String()
			fs := vfs.NewCrashableMem()
			panicOn(fs.MkdirAll(dir, 0755))
			cfg := func(f vfs.FS) *Config {
				return &Config{FS: f, DisableBackgroundFlush: true, MemtableKind: kind}
			}
			db, err := OpenFlexDB(dir, cfg(fs))
			if err != nil {
				t.Fatalf("OpenFlexDB: %v", err)
			}
			db.AllowReads()
			model := frozenModel{}
			var all []string
			key := func(prefix string, i int) string { return fmt.Sprintf("%s%05d", prefix, i) }

			// Generation 0, synced into FlexSpace.
			const n = 3000
			for i := 0; i < n; i++ {
				k := key("k", i)
				all = append(all, k)
				if i%10 == 0 {
					frozenPut(t, db, model, k, frozenBigValue("g0", i))
				} else {
					frozenPut(t, db, model, k, fmt.Sprintf("g0-%d", i))
				}
			}
			if err := db.Sync(); err != nil {
				t.Fatal(err)
			}
			frozenVerify(t, db, model, all, "generation 0 synced")

			// Generation 1: overwrites, deletes and new keys. It becomes
			// the frozen memtable.
			for i := 0; i < n; i++ {
				k := key("k", i)
				switch {
				case i%7 == 0:
					frozenDel(t, db, model, k)
				case i%2 == 0:
					frozenPut(t, db, model, k, fmt.Sprintf("g1-%d", i))
				case i%15 == 1:
					frozenPut(t, db, model, k, frozenBigValue("g1", i))
				}
			}
			for i := 0; i < n/2; i++ {
				k := key("n", i)
				all = append(all, k)
				frozenPut(t, db, model, k, fmt.Sprintf("g1new-%d", i))
			}
			frozenVerify(t, db, model, all, "generation 1 active")

			frozenRotateAndInstallSome(t, db, 3)
			if db.frozen == nil || !db.mt.empty.Load() {
				t.Fatalf("expected a frozen memtable and an empty active one")
			}
			frozenVerify(t, db, model, all, "generation 1 frozen, part installed")

			// Generation 2, written over a part-installed frozen memtable:
			// keys that are in the frozen memtable (installed or not),
			// keys only in FlexSpace, deleted keys, and new keys.
			for i := 0; i < n; i++ {
				k := key("k", i)
				switch {
				case i%5 == 0:
					frozenDel(t, db, model, k)
				case i%3 == 0:
					frozenPut(t, db, model, k, fmt.Sprintf("g2-%d", i))
				case i%7 == 0:
					frozenPut(t, db, model, k, frozenBigValue("g2", i)) // resurrect
				}
			}
			for i := 0; i < n/2; i += 3 {
				frozenDel(t, db, model, key("n", i))
			}
			for i := 0; i < n/3; i++ {
				k := key("m", i)
				all = append(all, k)
				frozenPut(t, db, model, k, fmt.Sprintf("g2new-%d", i))
			}
			frozenVerify(t, db, model, all, "generation 2 active over part-installed frozen")

			frozenRotateAndInstallSome(t, db, 5)
			frozenVerify(t, db, model, all, "more of the frozen memtable installed")

			// Crash here, with the active MEMWAL made durable: recovery
			// must replay the frozen generation and then the active one.
			if err := db.mt.logSync(); err != nil {
				t.Fatal(err)
			}
			if !fileExists(fs, dir+"/"+memWalFrozenName) {
				t.Fatalf("no %s during the flush", memWalFrozenName)
			}
			crashed := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})
			db2, err := OpenFlexDB(dir, cfg(crashed))
			if err != nil {
				t.Fatalf("OpenFlexDB after crash: %v", err)
			}
			db2.AllowReads()
			frozenVerify(t, db2, model, all, "recovered from a crash mid-flush")
			if fileExists(crashed, dir+"/"+memWalFrozenName) {
				t.Fatalf("%s still exists after recovery", memWalFrozenName)
			}
			db2.Close()

			// Back in the original: finish the flush the way the flush
			// worker does.
			if err := db.doFlush(); err != nil {
				t.Fatal(err)
			}
			if db.frozen != nil {
				t.Fatalf("frozen memtable still present after doFlush")
			}
			if fileExists(fs, dir+"/"+memWalFrozenName) {
				t.Fatalf("%s still exists after the flush", memWalFrozenName)
			}
			frozenVerify(t, db, model, all, "frozen memtable dropped")

			// A second flush moves generation 2; then a third generation
			// is drained by Sync while frozen.
			if err := db.doFlush(); err != nil {
				t.Fatal(err)
			}
			frozenVerify(t, db, model, all, "generation 2 flushed")
			for i := 0; i < n; i += 4 {
				frozenPut(t, db, model, key("k", i), fmt.Sprintf("g3-%d", i))
			}
			frozenRotateAndInstallSome(t, db, 2)
			frozenPut(t, db, model, key("k", 1), "g4")
			if err := db.Sync(); err != nil {
				t.Fatal(err)
			}
			if db.frozen != nil || !db.mt.empty.Load() {
				t.Fatalf("Sync left data in a memtable")
			}
			frozenVerify(t, db, model, all, "after Sync")
			db.Close()

			db3, err := OpenFlexDB(dir, cfg(fs))
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			db3.AllowReads()
			frozenVerify(t, db3, model, all, "reopened")
			db3.Close()
		})
	}
}

// Readers and writers run while the flush worker rotates and installs
// continuously. Each key holds a counter that only grows; no reader may see
// it go backwards, whichever layer the answer comes from.
func TestFrozen_ConcurrentWithBackgroundFlush(t *testing.T) {
	dir := "test_frozen_concurrent"
	fs := vfs.NewMem()
	panicOn(fs.MkdirAll(dir, 0755))
	db, err := OpenFlexDB(dir, &Config{FS: fs, BackgroundFlushInterval: time.Millisecond})
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	db.AllowReads()

	const nKeys = 4000
	const nWriters = 4
	const nReaders = 4
	key := func(i int) string { return fmt.Sprintf("key%06d", i) }
	val := func(v int64) []byte { return []byte(fmt.Sprintf("%012d", v)) }
	parse := func(b []byte) int64 {
		var v int64
		fmt.Sscanf(string(b), "%d", &v)
		return v
	}
	// latest[i] is the newest value whose Put has returned.
	latest := make([]atomic.Int64, nKeys)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	fail := make(chan string, 16)
	report := func(format string, args ...any) {
		select {
		case fail <- fmt.Sprintf(format, args...):
		default:
		}
	}
	for w := 0; w < nWriters; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			// Writer w owns the keys i with i % nWriters == w.
			v := int64(0)
			for {
				for i := w; i < nKeys; i += nWriters {
					select {
					case <-stop:
						return
					default:
					}
					v++
					if _, err := db.Put(key(i), val(v), 0); err != nil {
						report("Put: %v", err)
						return
					}
					latest[i].Store(v)
				}
			}
		}(w)
	}
	for r := 0; r < nReaders; r++ {
		wg.Add(1)
		go func(r int) {
			defer wg.Done()
			seen := make([]int64, nKeys)
			for round := 0; ; round++ {
				for i := r; i < nKeys; i += 7 {
					select {
					case <-stop:
						return
					default:
					}
					floor := latest[i].Load()
					got, found, _, _, err := db.Get(key(i))
					if err != nil {
						report("Get: %v", err)
						return
					}
					var v int64
					if found {
						v = parse(got)
					}
					if v < floor || v < seen[i] {
						report("Get(%s) = %d, but %d was already written and %d already seen", key(i), v, floor, seen[i])
						return
					}
					seen[i] = v
				}
				if round%3 == r%3 {
					// A scan sees every key at or above what it was
					// before the scan began.
					floors := make([]int64, nKeys)
					for i := range floors {
						floors[i] = latest[i].Load()
					}
					err := db.View(func(ro *ReadOnlyTx) error {
						prev := ""
						ro.Ascend("", func(k string, value []byte, vtyp uint64, hlc HLC) bool {
							if k <= prev {
								report("scan out of order: %q after %q", k, prev)
								return false
							}
							prev = k
							var i int
							fmt.Sscanf(k, "key%d", &i)
							if v := parse(value); v < floors[i] {
								report("scan %s = %d, but %d was written before the scan", k, v, floors[i])
								return false
							}
							return true
						})
						return nil
					})
					if err != nil {
						report("View: %v", err)
						return
					}
				}
			}
		}(r)
	}

	select {
	case msg := <-fail:
		close(stop)
		wg.Wait()
		t.Fatal(msg)
	case <-time.After(1500 * time.Millisecond):
	}
	close(stop)
	wg.Wait()
	select {
	case msg := <-fail:
		t.Fatal(msg)
	default:
	}

	check := func(db *FlexDB, phase string) {
		var live int64
		for i := 0; i < nKeys; i++ {
			want := latest[i].Load()
			got, found, _, _, err := db.Get(key(i))
			if err != nil {
				t.Fatalf("%s: Get: %v", phase, err)
			}
			if want == 0 {
				if found {
					t.Fatalf("%s: %s found but never written", phase, key(i))
				}
				continue
			}
			live++
			if !found || parse(got) != want {
				t.Fatalf("%s: Get(%s) = (%q, %v), want %d", phase, key(i), got, found, want)
			}
		}
		if n := db.LenExact(); n != live {
			t.Fatalf("%s: Len = %d, want %d", phase, n, live)
		}
	}
	check(db, "after the run")
	if err := db.Sync(); err != nil {
		t.Fatal(err)
	}
	check(db, "after Sync")
	db.Close()

	db2, err := OpenFlexDB(dir, &Config{FS: fs})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	db2.AllowReads()
	check(db2, "reopened")
	db2.Close()
}
