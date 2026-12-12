package yogadb

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/glycerine/vfs"
)

// TestBatch_LargeIsAtomicAcrossCrash: a batch commit whose MEMWAL record
// would pass the 8 MB buffer was written as one record per key, and the
// buffer goes to the file each time it fills. A crash after some of those
// write-outs left part of the batch in the WAL, and recovery replayed it:
// a batch that was neither applied nor not. The records are bracketed
// as a transaction, which recovery replays whole or not at all.
func TestBatch_LargeIsAtomicAcrossCrash(t *testing.T) {
	for _, kind := range []MemtableKind{MemtableKeyStable, MemtableWormhole} {
		t.Run(kind.String(), func(t *testing.T) {
			dir := "test_batch_atomic_" + kind.String()
			fs := vfs.NewCrashableMem()
			panicOn(fs.MkdirAll(dir, 0755))
			cfg := func(f vfs.FS) *Config {
				return &Config{FS: f, DisableBackgroundFlush: true, MemtableKind: kind}
			}
			db, err := OpenFlexDB(dir, cfg(fs))
			if err != nil {
				t.Fatal(err)
			}
			db.AllowReads()
			b := db.NewBatch()
			panicOn(b.Set("before", []byte("x"), 0))
			_, err = b.Commit(true)
			panicOn(err)

			// about 100 bytes a key, inline: some 15 MB of records
			const n = 150000
			pad := bytes.Repeat([]byte("v"), 48)
			b = db.NewBatch()
			for i := 0; i < n; i++ {
				panicOn(b.Set(fmt.Sprintf("big%07d", i), pad, 0))
			}
			_, err = b.Commit(false) // written out as the buffer fills; the tail is not
			panicOn(err)
			if db.MemWALBytesWritten < memtableWalBufCap {
				t.Fatalf("MEMWAL wrote %d bytes; the batch did not spill the buffer", db.MemWALBytesWritten)
			}

			crashed := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 100, RNG: rand.New(rand.NewPCG(1, 2))})
			db2, err := OpenFlexDB(dir, cfg(crashed))
			if err != nil {
				t.Fatalf("OpenFlexDB after crash: %v", err)
			}
			db2.AllowReads()
			if _, found, _, _, err := db2.Get("before"); err != nil || !found {
				t.Fatalf("the synced key before the batch: found %v, %v", found, err)
			}
			have := 0
			for i := 0; i < n; i++ {
				if _, found, _, _, err := db2.Get(fmt.Sprintf("big%07d", i)); err != nil {
					t.Fatal(err)
				} else if found {
					have++
				}
			}
			if have != 0 && have != n {
				t.Fatalf("after a crash during a batch commit, %d of its %d keys are in the store; want all or none", have, n)
			}
			db2.Close()
			db.Close()
		})
	}
}
