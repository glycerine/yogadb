package yogadb

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"

	"github.com/glycerine/vfs"
)

// A record encoded for the concurrent writers' MEMWAL append is the same
// bytes the buffered append writes.
func TestWalRecordMatchesBufferedAppend(t *testing.T) {
	for _, n := range []int{0, 1, 60, 200, 300, 70000} {
		kv := KV{Key: "k" + string(bytes.Repeat([]byte("x"), n)), Value: bytes.Repeat([]byte("v"), n), Hlc: 12345678901234}
		kv.Vptr.Length = uint64(len(kv.Value))
		kv.Vptr.Offset = 7
		m := &memtable{}
		m.memWalSeed.Store(memWalSeedOf(424242))
		if err := m.logAppendKVLocked(kv); err != nil {
			t.Fatal(err)
		}
		rec, _ := appendWalRecord(nil, &kv, m.memWalSeed.Load())
		if !bytes.Equal(rec, m.memWalBuf) {
			t.Fatalf("n=%d: record differs from the buffered append", n)
		}
	}
}

// Concurrent writers overwrite a small set of keys until the MEMWAL buffer
// has filled and spilled several times. Replaying the MEMWAL must give
// each key the value the memtable ended with: the per-key order of the
// records is the order of the inserts (rule O1), through the lock-free
// append, the spill and the write-outs.
func TestSharedWAL_ReplayMatchesMemtable(t *testing.T) {
	for _, kind := range []MemtableKind{MemtableKeyStable, MemtableWormhole} {
		t.Run(kind.String(), func(t *testing.T) {
			dir := "test_shared_wal_" + kind.String()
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

			const writers, perWriter, nkeys = 8, 30000, 500
			keys := make([]string, nkeys)
			for i := range keys {
				keys[i] = fmt.Sprintf("key%04d", i)
			}
			pad := bytes.Repeat([]byte("p"), 40) // inline; about 100 bytes a record
			before := db.MemWALBytesWritten
			var wg sync.WaitGroup
			for w := 0; w < writers; w++ {
				wg.Add(1)
				go func(w int) {
					defer wg.Done()
					for i := 0; i < perWriter; i++ {
						k := keys[(i*7+w*131)%nkeys]
						switch {
						case i%50 == 49:
							panicOn(db.Delete(k))
						case i%10 == 9:
							panicOn(db.Merge(k, func(old []byte, exists bool, _ uint64) ([]byte, bool, bool, uint64) {
								return append([]byte(fmt.Sprintf("m%d.%06d.", w, i)), pad[:20]...), true, false, 0
							}))
						default:
							_, err := db.Put(k, append([]byte(fmt.Sprintf("w%d.%06d.", w, i)), pad...), 0)
							panicOn(err)
						}
					}
				}(w)
			}
			wg.Wait()
			if wrote := db.MemWALBytesWritten - before; wrote < 2*memtableWalBufCap {
				t.Fatalf("only %d MEMWAL bytes written out; the buffer did not fill and spill", wrote)
			}

			type state struct {
				val   string
				found bool
			}
			want := make([]state, nkeys)
			for i, k := range keys {
				v, found, _, _, err := db.Get(k)
				panicOn(err)
				want[i] = state{string(v), found}
			}
			wantLen := db.LenExact()
			panicOn(db.flushMemWal())

			crashed := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 100, RNG: rand.New(rand.NewPCG(1, 2))})
			db2, err := OpenFlexDB(dir, cfg(crashed))
			if err != nil {
				t.Fatalf("OpenFlexDB after crash: %v", err)
			}
			db2.AllowReads()
			for i, k := range keys {
				v, found, _, _, err := db2.Get(k)
				panicOn(err)
				if found != want[i].found || string(v) != want[i].val {
					t.Fatalf("key %s: replay gave (%q, %v), the memtable had (%q, %v)", k, v, found, want[i].val, want[i].found)
				}
			}
			if got := db2.LenExact(); got != wantLen {
				t.Fatalf("Len after replay = %d, want %d", got, wantLen)
			}
			db2.Close()
			db.Close()
		})
	}
}
