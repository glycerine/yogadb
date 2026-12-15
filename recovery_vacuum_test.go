package yogadb

import (
	"bytes"
	"fmt"
	"math/rand/v2"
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
		_, err := db.sess().Put(fmt.Sprintf("a%03d", i), []byte("1"), 0)
		panicOn(err)
		_, err = db.sess().Put(fmt.Sprintf("b%03d", i), big, 0)
		panicOn(err)
	}
	panicOn(db.sess().Sync())
	for i := 0; i < 200; i += 2 {
		panicOn(db.sess().Delete(fmt.Sprintf("a%03d", i)))
		panicOn(db.sess().Delete(fmt.Sprintf("b%03d", i)))
	}
	return db, fs, dir
}

// vacuumCrashCheck crashes, reopens, and checks the 100 small and 100
// large keys that were not deleted, and the 100 small ones that were.
func vacuumCrashCheck(t *testing.T, fs *vfs.MemFS, dir string, omit bool) *FlexDB {
	t.Helper()
	return vacuumCrashCheckClone(t, fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0}), dir, omit)
}

// vacuumCrashCheckClone does it for a crash that has happened already.
func vacuumCrashCheckClone(t *testing.T, crashed *vfs.MemFS, dir string, omit bool) *FlexDB {
	t.Helper()
	db2, err := OpenFlexDB(dir, &Config{FS: crashed, OmitFlexSpaceOpsRedoLog: omit, DisableBackgroundFlush: true})
	if err != nil {
		t.Fatalf("the database does not open after the crash: %v", err)
	}
	t.Cleanup(func() { db2.Close() })
	db2.AllowReads()
	a, b, back, errs := 0, 0, 0, 0
	for i := 0; i < 200; i++ {
		va, okA, _, _, errA := db2.sess().Get(fmt.Sprintf("a%03d", i))
		vb, okB, _, _, errB := db2.sess().Get(fmt.Sprintf("b%03d", i))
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
	{"VacuumKV", func(db *FlexDB) error { _, err := db.sess().VacuumKV(); return err }},
	{"VacuumVLOG", func(db *FlexDB) error { _, err := db.sess().VacuumVLOG(); return err }},
	{"both", func(db *FlexDB) error {
		if _, err := db.sess().VacuumVLOG(); err != nil {
			return err
		}
		_, err := db.sess().VacuumKV()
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
						panicOn(db.sess().Sync()) // nothing to flush
					}
					// Written and synced after the vacuum.
					b := db.sess().NewBatch()
					panicOn(b.Set("k", []byte("v"), 0))
					_, err := b.Commit(true)
					panicOn(err)
					b.Close()

					db2 := vacuumCrashCheck(t, fs, dir, omit)
					if v, ok, _, _, err := db2.sess().Get("k"); err != nil || !ok || string(v) != "v" {
						t.Errorf("after the crash k = %q (found %v, err %v), want v: a write synced after %s was lost", v, ok, err, vac.name)
					}
				})
			}
		}
	}
}

// A crash in the middle of VacuumKV. It replaces two things that must
// change together: the file of intervals (by a rename) and the FlexTree
// that says where in the file each one is (by a checkpoint). After
// TestRecovery_VacuumKVSurvivesCrash the rename was made durable first,
// and a crash before the checkpoint left the old tree over the new file.
//
// And the new tree's pages were written from slot 0 of FLEXTREE.PAGES, over
// the old tree's, before the commit record: a crash between the two left
// the old commit record over the new tree's pages (step "pages").
//
// The test crashes at each step VacuumKV reports, three ways: nothing
// that was not synced survives, all of it does, and some of it (which
// directory entries and which blocks, by a seeded coin).
func TestRecovery_CrashInsideVacuumKV(t *testing.T) {
	for _, omit := range []bool{false, true} {
		t.Run(fmt.Sprintf("omitRedoLog=%v", omit), func(t *testing.T) {
			db, fs, dir := vacuumCrashFill(t, omit)
			type crash struct {
				name string
				fs   *vfs.MemFS
			}
			var crashes []crash
			testHookVacuumKV = func(step string) {
				crashes = append(crashes,
					crash{step + "/unsynced=0%", fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})},
					crash{step + "/unsynced=100%", fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 100, RNG: rand.New(rand.NewPCG(1, 1))})})
				for seed := uint64(1); seed <= 6; seed++ {
					crashes = append(crashes, crash{fmt.Sprintf("%s/unsynced=50%%/seed=%d", step, seed),
						fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 50, RNG: rand.New(rand.NewPCG(seed, 7))})})
				}
			}
			// And with the new tree's pages written, its commit record not.
			testHookSyncCoWBeforeCommit = func() { testHookVacuumKV("pages") }
			defer func() { testHookVacuumKV, testHookSyncCoWBeforeCommit = nil, nil }()
			_, err := db.sess().VacuumKV()
			testHookVacuumKV, testHookSyncCoWBeforeCommit = nil, nil
			panicOn(err)
			if len(crashes) == 0 {
				t.Fatalf("VacuumKV reported no step")
			}
			for _, c := range crashes {
				t.Run(c.name, func(t *testing.T) {
					db2 := vacuumCrashCheckClone(t, c.fs, dir, omit)
					// And it is whole: it takes a write, a vacuum and another crash.
					b := db2.sess().NewBatch()
					panicOn(b.Set("k", []byte("v"), 0))
					_, err := b.Commit(true)
					panicOn(err)
					b.Close()
					if _, err := db2.sess().VacuumKV(); err != nil {
						t.Fatalf("VacuumKV after the recovery: %v", err)
					}
					db3 := vacuumCrashCheckClone(t, c.fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0}), dir, omit)
					if v, ok, _, _, err := db3.sess().Get("k"); err != nil || !ok || string(v) != "v" {
						t.Errorf("after the second crash k = %q (found %v, err %v), want v", v, ok, err)
					}
				})
			}
		})
	}
}

// A passive open (a snapshot's) changes no file. After a crash between
// the new tree's checkpoint and the rename it reads the new file where it
// lies, and leaves the rename to the next open that may write.
func TestRecovery_PassiveOpenAfterCrashInsideVacuumKV(t *testing.T) {
	for _, omit := range []bool{false, true} {
		t.Run(fmt.Sprintf("omitRedoLog=%v", omit), func(t *testing.T) {
			db, fs, dir := vacuumCrashFill(t, omit)
			var crashed *vfs.MemFS
			testHookVacuumKV = func(step string) {
				if step == "checkpointed" {
					crashed = fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})
				}
			}
			defer func() { testHookVacuumKV = nil }()
			_, err := db.sess().VacuumKV()
			testHookVacuumKV = nil
			panicOn(err)
			if crashed == nil {
				t.Fatalf("VacuumKV did not report its checkpoint")
			}
			path := crashed.PathJoin("/", dir)
			newFile := crashed.PathJoin(path, "FLEXSPACE.KV.SLOT_BLOCKS"+vacuumKVSuffix)
			marker := crashed.PathJoin(path, "FLEXSPACE.KV.SLOT_BLOCKS"+vacuumKVReadySuffix)
			if !fileExists(crashed, newFile) || !fileExists(crashed, marker) {
				t.Fatalf("the crash left no new file or no marker")
			}
			// Every interval, as the tree of the crash has it.
			readAll := func(passive bool) []byte {
				ff, err := openFlexSpaceMode(path, omit, crashed, passive)
				if err != nil {
					t.Fatalf("open (passive %v): %v", passive, err)
				}
				defer ff.closeWithoutCheckpoint()
				buf := make([]byte, ff.Size())
				n, err := ff.Read(buf, 0, uint64(len(buf)))
				if err != nil || n != len(buf) {
					t.Fatalf("read (passive %v): %d of %d bytes: %v", passive, n, len(buf), err)
				}
				return buf
			}
			got := readAll(true)
			if !fileExists(crashed, newFile) || !fileExists(crashed, marker) {
				t.Errorf("the passive open changed the files")
			}
			// An open that may write does the rename; the same bytes.
			want := readAll(false)
			if len(want) == 0 || !bytes.Equal(got, want) {
				t.Errorf("the passive open read %d bytes, and they are not the %d the tree describes", len(got), len(want))
			}
			// The next open that may write finishes the vacuum.
			vacuumCrashCheckClone(t, crashed, dir, omit)
			if fileExists(crashed, newFile) || fileExists(crashed, marker) {
				t.Errorf("the open left the new file or the marker")
			}
		})
	}
}
