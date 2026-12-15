package yogadb

import (
	"path/filepath"
	"testing"

	"github.com/glycerine/vfs"
)

// memwalReuseOpen opens a database on fs with no background flush.
func memwalReuseOpen(t *testing.T, fs vfs.FS, dir string) *FlexDB {
	t.Helper()
	db, err := OpenFlexDB(dir, &Config{FS: fs, DisableBackgroundFlush: true})
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	db.AllowReads()
	return db
}

// memwalReuseSetA durably commits "a" = v. Every such commit writes a
// MEMWAL record of the same size, so a later generation's record lies
// exactly over an earlier one's, and the earlier generation's next record
// starts right where the later generation's records end: replaying it
// would set "a" back.
func memwalReuseSetA(t *testing.T, db *FlexDB, v string) {
	t.Helper()
	b := db.sess().NewBatch()
	panicOn(b.Set("a", []byte(v), 0))
	if _, err := b.Commit(true); err != nil {
		t.Fatal(err)
	}
}

func memwalReuseSize(t *testing.T, fs vfs.FS, path string) int64 {
	t.Helper()
	fi, err := fs.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	return fi.Size()
}

// memwalReuseCheckAfterCrash reopens a crash clone, keeping only synced
// data, and checks "a" = want.
func memwalReuseCheckAfterCrash(t *testing.T, fs *vfs.MemFS, dir, want string) {
	t.Helper()
	crashed := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})
	db2 := memwalReuseOpen(t, crashed, dir)
	defer db2.Close()
	v, found, _, _, err := db2.sess().Get("a")
	if err != nil || !found || string(v) != want {
		t.Fatalf(`after the crash, "a" = %q (found=%v, err=%v), want %q: a stale MEMWAL record was replayed`, v, found, err, want)
	}
}

// After a checkpoint (Sync), the MEMWAL is not truncated: the next
// generation overwrites it in place, so its fdatasyncs need not allocate.
// Its records after a crash are replayed, and the earlier generation's,
// still in the file after them, are not. A Sync that runs with readers
// going on rotates the memtable, and with it the MEMWAL: the active file
// becomes the frozen one, and the new memtable takes the file retired by
// the rotation before (a new one on the first rotation). So the file
// written in place after the second Sync is the one of the first.
func TestMEMWAL_ReusedInPlaceAfterCheckpoint(t *testing.T) {
	fs := vfs.NewCrashableMem()
	dir := "test_memwal_reuse_inplace"
	panicOn(fs.MkdirAll(dir, 0755))
	db := memwalReuseOpen(t, fs, dir)
	defer db.Close()
	walPath := filepath.Join(dir, memWalName)

	memwalReuseSetA(t, db, "v1")
	memwalReuseSetA(t, db, "v2")
	before := memwalReuseSize(t, fs, walPath)
	if err := db.sess().Sync(); err != nil {
		t.Fatal(err)
	}
	memwalReuseSetA(t, db, "v1b")
	memwalReuseSetA(t, db, "v2b")
	if err := db.sess().Sync(); err != nil {
		t.Fatal(err)
	}
	if after := memwalReuseSize(t, fs, walPath); after < before {
		t.Fatalf("checkpoint truncated the MEMWAL from %d to %d bytes; want it kept for reuse", before, after)
	}
	memwalReuseSetA(t, db, "v3")
	if after := memwalReuseSize(t, fs, walPath); after != before {
		t.Fatalf("a commit after the checkpoint changed the MEMWAL size %d -> %d; want it written in place", before, after)
	}
	memwalReuseCheckAfterCrash(t, fs, dir, "v3")
}

// A rotation reuses the MEMWAL file of the frozen memtable retired before
// it, and recovery does not replay what that file held before.
func TestMEMWAL_RotationRecyclesRetiredFile(t *testing.T) {
	fs := vfs.NewCrashableMem()
	dir := "test_memwal_reuse_rotate"
	panicOn(fs.MkdirAll(dir, 0755))
	db := memwalReuseOpen(t, fs, dir)
	defer db.Close()
	recyclePath := filepath.Join(dir, memWalRecycleName)

	memwalReuseSetA(t, db, "v1") // file 1
	memwalReuseSetA(t, db, "v2")
	if err := db.doFlush(); err != nil {
		t.Fatal(err)
	}
	if !fileExists(fs, recyclePath) {
		t.Fatalf("after a rotation and flush, no %s: the retired MEMWAL was not kept", memWalRecycleName)
	}
	memwalReuseSetA(t, db, "v2")         // file 2
	if err := db.doFlush(); err != nil { // file 1 is the active MEMWAL again
		t.Fatal(err)
	}
	memwalReuseSetA(t, db, "v3")
	memwalReuseCheckAfterCrash(t, fs, dir, "v3")
}
