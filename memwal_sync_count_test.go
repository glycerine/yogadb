package yogadb

import (
	"sync/atomic"
	"testing"

	"github.com/glycerine/vfs"
)

// memwalUpdateA sets "a" = v in a write transaction, whose commit syncs
// the MEMWAL.
func memwalUpdateA(t *testing.T, db *FlexDB, v string) {
	t.Helper()
	if err := db.sess().Update(func(tx *WriteTx) error {
		_, err := tx.Put("a", []byte(v), 0)
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

// A rotation fsyncs the outgoing MEMWAL only if something was written to
// it since its last fsync (rule W2), and takes the file retired before it
// with the header it was given then, already synced: a durable write
// transaction and the Sync after it cost one MEMWAL fsync each, as
// Tube's application batches commit (TestPar_application_batch_sync_count
// in rpc_hybrid: 6 before, the commit's not counted). Unsynced writes
// still make the rotation fsync the MEMWAL they are in.
func TestMEMWAL_RotationFsyncsOnlyWhatIsNotSynced(t *testing.T) {
	fs := vfs.NewCrashableMem()
	dir := "test_memwal_sync_count"
	panicOn(fs.MkdirAll(dir, 0755))
	db := memwalReuseOpen(t, fs, dir)
	defer db.Close()
	fsyncs := func(f func()) int64 {
		before := atomic.LoadInt64(&db.MemWALFsyncs)
		f()
		return atomic.LoadInt64(&db.MemWALFsyncs) - before
	}
	sync := func() { panicOn(db.sess().Sync()) }
	// The first two rotations make the files that later ones recycle.
	for i := 0; i < 2; i++ {
		memwalUpdateA(t, db, "warm")
		sync()
	}
	for i := 0; i < 3; i++ {
		if n := fsyncs(func() { memwalUpdateA(t, db, "u") }); n != 1 {
			t.Fatalf("a write transaction's commit: %d MEMWAL fsyncs, want 1", n)
		}
		// The recycle of the retired file is the one fsync left.
		if n := fsyncs(sync); n != 1 {
			t.Fatalf("Sync after a synced commit: %d MEMWAL fsyncs, want 1 (the retired file's recycle)", n)
		}
	}
	if n := fsyncs(func() {
		if _, err := db.sess().Put("b", []byte("v"), 0); err != nil {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Fatalf("an unsynced Put: %d MEMWAL fsyncs, want 0", n)
	}
	if n := fsyncs(sync); n != 2 {
		t.Fatalf("Sync after an unsynced Put: %d MEMWAL fsyncs, want 2 (the outgoing MEMWAL, rule W2, and the recycle)", n)
	}
	if n := fsyncs(sync); n != 0 {
		t.Fatalf("Sync with nothing written: %d MEMWAL fsyncs, want 0", n)
	}
	memwalReuseCheckAfterCrash(t, fs, dir, "u")
}

// After a rotation that adopted a recycled file's header, with no write
// and no fsync, a crash keeps every durable write: those before the
// rotation (in the files flushed and checkpointed) and those after it,
// in the adopted generation; no record of the file's earlier use is
// replayed.
func TestMEMWAL_AdoptedHeaderRecoversAfterCrash(t *testing.T) {
	type step struct {
		update bool // a write transaction, else a durable batch
		v      string
		sync   bool
	}
	cases := []struct {
		name  string
		steps []step
		want  string
	}{
		{"crash right after the adopting rotation", []step{{false, "v1", true}, {false, "v2", true}, {false, "v3", true}}, "v3"},
		{"batch into the adopted generation", []step{{false, "v1", true}, {false, "v2", true}, {false, "v3", true}, {false, "v4", false}}, "v4"},
		{"transactions, rotation skips its fsync", []step{{true, "u1", true}, {true, "u2", true}, {true, "u3", true}, {true, "u4", true}}, "u4"},
		{"transaction into the adopted generation", []step{{true, "u1", true}, {true, "u2", true}, {true, "u3", true}, {true, "u4", false}}, "u4"},
		{"short record after a long one", []step{{false, "a-long-value-1", true}, {false, "a-long-value-2", true}, {false, "x", true}, {false, "y", false}}, "y"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fs := vfs.NewCrashableMem()
			dir := "test_memwal_adopt"
			panicOn(fs.MkdirAll(dir, 0755))
			db := memwalReuseOpen(t, fs, dir)
			defer db.Close()
			for _, s := range c.steps {
				if s.update {
					memwalUpdateA(t, db, s.v)
				} else {
					memwalReuseSetA(t, db, s.v)
				}
				if s.sync {
					panicOn(db.sess().Sync())
				}
			}
			memwalReuseCheckAfterCrash(t, fs, dir, c.want)
		})
	}
}
