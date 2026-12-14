package yogadb

import (
	"fmt"
	"testing"

	"github.com/glycerine/vfs"
)

// A crash after a vacuum. Two things were lost in one, with the vacuum
// itself long finished.
//
// TestRecovery_VacuumKVSurvivesCrash: VacuumKV writes the live extents to
// a new file, renames it over FLEXSPACE.KV.SLOT_BLOCKS and checkpoints the
// FlexTree, which then describes the new file. The checkpoint is synced;
// the rename was left for the next Sync to make durable (dirSyncNeeded).
// A crash before that Sync found the new tree over the old file, and not
// one key could be read. With the redo log on, the database did not open.
//
// TestRecovery_CommitAfterVacuumSurvivesCrash: with
// OmitFlexSpaceOpsRedoLog, recovery skips the active MEMWAL if the
// FlexTree checkpoint is newer than the tree version in the MEMWAL's
// header: its records are then taken to be in that checkpoint. That holds
// only if the header is stamped again after every checkpoint taken while
// the MEMWAL is in use. Sync does it. A vacuum checkpoints the tree after
// the Sync it starts with, and left the header as that Sync wrote it. So
// every write from then until the next rotation went into a MEMWAL that
// recovery would skip: synced, acknowledged, and lost in a crash.

func vacuumCrashFill(t *testing.T, omit bool) (db *FlexDB, fs *vfs.MemFS, dir string) {
	fs = vfs.NewCrashableMem()
	dir = "test_vacuum_crash"
	panicOn(fs.MkdirAll(dir, 0755))
	db, err := OpenFlexDB(dir, &Config{FS: fs, OmitFlexSpaceOpsRedoLog: omit, DisableBackgroundFlush: true})
	panicOn(err)
	db.AllowReads()
	t.Cleanup(func() { db.Close() })
	big := make([]byte, 4096) // a large value, for the VLOG
	for i := 0; i < 200; i++ {
		_, err := db.Put(fmt.Sprintf("a%03d", i), []byte("1"), 0)
		panicOn(err)
		_, err = db.Put(fmt.Sprintf("b%03d", i), big, 0)
		panicOn(err)
	}
	panicOn(db.Sync())
	for i := 0; i < 200; i += 2 {
		panicOn(db.Delete(fmt.Sprintf("a%03d", i)))
		panicOn(db.Delete(fmt.Sprintf("b%03d", i)))
	}
	return db, fs, dir
}

// vacuumCrashCheck crashes, reopens, and checks the 100 small and 100
// large keys that were not deleted, and the 100 small ones that were.
func vacuumCrashCheck(t *testing.T, fs *vfs.MemFS, dir string, omit bool) *FlexDB {
	t.Helper()
	crashed := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})
	db2, err := OpenFlexDB(dir, &Config{FS: crashed, OmitFlexSpaceOpsRedoLog: omit, DisableBackgroundFlush: true})
	if err != nil {
		t.Fatalf("the database does not open after the crash: %v", err)
	}
	t.Cleanup(func() { db2.Close() })
	db2.AllowReads()
	a, b, back, errs := 0, 0, 0, 0
	for i := 0; i < 200; i++ {
		va, okA, _, _, errA := db2.Get(fmt.Sprintf("a%03d", i))
		vb, okB, _, _, errB := db2.Get(fmt.Sprintf("b%03d", i))
		if errA != nil || errB != nil {
			errs++
			continue
		}
		if i%2 == 0 {
			if okA || okB {
				back++
			}
			continue
		}
		if okA && string(va) == "1" {
			a++
		}
		if okB && len(vb) == 4096 {
			b++
		}
	}
	if a != 100 || b != 100 || back != 0 || errs != 0 {
		t.Errorf("after the crash: %d of 100 small keys and %d of 100 large keys read back, %d deleted keys are back, %d reads failed", a, b, back, errs)
	}
	return db2
}

var vacuumCrashCases = []struct {
	name string
	f    func(db *FlexDB) error
}{
	{"VacuumKV", func(db *FlexDB) error { _, err := db.VacuumKV(); return err }},
	{"VacuumVLOG", func(db *FlexDB) error { _, err := db.VacuumVLOG(); return err }},
	{"both", func(db *FlexDB) error {
		if _, err := db.VacuumVLOG(); err != nil {
			return err
		}
		_, err := db.VacuumKV()
		return err
	}},
}

func TestRecovery_VacuumKVSurvivesCrash(t *testing.T) {
	for _, omit := range []bool{false, true} {
		for _, vac := range vacuumCrashCases {
			t.Run(fmt.Sprintf("%s/omitRedoLog=%v", vac.name, omit), func(t *testing.T) {
				db, fs, dir := vacuumCrashFill(t, omit)
				panicOn(vac.f(db))
				vacuumCrashCheck(t, fs, dir, omit)
			})
		}
	}
}

func TestRecovery_CommitAfterVacuumSurvivesCrash(t *testing.T) {
	for _, omit := range []bool{false, true} {
		for _, vac := range vacuumCrashCases {
			for _, syncAfter := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/omitRedoLog=%v/sync=%v", vac.name, omit, syncAfter), func(t *testing.T) {
					db, fs, dir := vacuumCrashFill(t, omit)
					panicOn(vac.f(db))
					if syncAfter {
						panicOn(db.Sync()) // nothing to flush
					}
					// Written and synced after the vacuum.
					b := db.NewBatch()
					panicOn(b.Set("k", []byte("v"), 0))
					_, err := b.Commit(true)
					panicOn(err)
					b.Close()

					db2 := vacuumCrashCheck(t, fs, dir, omit)
					if v, ok, _, _, err := db2.Get("k"); err != nil || !ok || string(v) != "v" {
						t.Errorf("after the crash k = %q (found %v, err %v), want v: a write synced after %s was lost", v, ok, err, vac.name)
					}
				})
			}
		}
	}
}
