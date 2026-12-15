package yogadb

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glycerine/vfs"
)

// A write to the disk that fails inside a flush panics: the database
// stops there (fail-stop). A caller may recover that panic, to save what
// it can before it exits, and then Close. Close must not hang.

var errTestIO = errors.New("injected disk failure")

// faultFS fails the writes to the file named file, once armed.
type faultFS struct {
	vfs.FS
	file  string
	armed atomic.Bool
	fired atomic.Int64
}

func (s *faultFS) wrap(fd vfs.File, err error) (vfs.File, error) {
	if err != nil {
		return nil, err
	}
	return &faultFile{File: fd, fs: s}, nil
}

func (s *faultFS) Create(path string, category vfs.DiskWriteCategory) (vfs.File, error) {
	return s.wrap(s.FS.Create(path, category))
}
func (s *faultFS) Open(path string, opts ...vfs.OpenOption) (vfs.File, error) {
	return s.wrap(s.FS.Open(path, opts...))
}
func (s *faultFS) OpenReadWrite(path string, category vfs.DiskWriteCategory, opts ...vfs.OpenOption) (vfs.File, error) {
	return s.wrap(s.FS.OpenReadWrite(path, category, opts...))
}

type faultFile struct {
	vfs.File
	fs *faultFS
}

func (f *faultFile) fail() bool {
	if f.fs.armed.Load() && filepath.Base(f.Name()) == f.fs.file {
		f.fs.fired.Add(1)
		return true
	}
	return false
}

func (f *faultFile) Write(p []byte) (int, error) {
	if f.fail() {
		return 0, errTestIO
	}
	return f.File.Write(p)
}

func (f *faultFile) WriteAt(p []byte, off int64) (int, error) {
	if f.fail() {
		return 0, errTestIO
	}
	return f.File.WriteAt(p, off)
}

// closesIn runs db.Close and fails the test if it has not returned in
// 20s; it returns what Close panicked with, if it did.
func closesIn(t *testing.T, db *FlexDB, what string) any {
	t.Helper()
	closed := make(chan any, 1)
	go func() {
		defer func() { closed <- recover() }()
		db.Close()
	}()
	select {
	case v := <-closed:
		return v
	case <-time.After(20 * time.Second):
		L := &db.topMutRW
		held := func(tryLock func() bool, unlock func()) bool {
			if tryLock() {
				unlock()
				return false
			}
			return true
		}
		t.Fatalf("%v: Close hung: flushMu held %v, writeMu held %v, sweepGate held %v, wsweepGate held %v",
			what, held(L.flushMu.TryLock, L.flushMu.Unlock), held(L.writeMu.TryLock, L.writeMu.Unlock),
			held(L.sweepGate.TryLock, L.sweepGate.Unlock), held(L.wsweepGate.TryLock, L.wsweepGate.Unlock))
	}
	return nil
}

// A write to one of the database's files fails in a Sync's flush, which
// holds flushMu (and, in a chunk, the read stripes). Whether the Sync
// then panics or returns the error, Close returns; and the directory
// opens again with every key that had been written, as after a crash:
// the Close of a stopped database wrote nothing over it. (Tube's fault
// matrix, which recovers the panic and closes the store, hung in Close
// for an hour on the block file: flushMu was still locked, by no one.)
func TestCloseAfterFlushPanic(t *testing.T) {
	const keys = 5000
	val := []byte(strings.Repeat("v", 512))
	for _, file := range []string{"FLEXSPACE.KV.SLOT_BLOCKS", "FLEXTREE.PAGES", "FLEXTREE.COMMIT", "FLEXSPACE.REDO.LOG", "FLEXDB.MEMWAL", "LARGE.VLOG"} {
		t.Run(file, func(t *testing.T) {
			inner, dir := newTestFS(t)
			fs := &faultFS{FS: inner, file: file}
			db, err := OpenFlexDB(dir, &Config{FS: fs, BackgroundFlushInterval: time.Hour})
			panicOn(err)
			db.AllowReads()
			sess := db.NewSessionPerGoro()
			for i := 0; i < keys; i++ {
				_, err := sess.Put(fmt.Sprintf("key%07d", i), val, 0)
				panicOn(err)
			}
			fs.armed.Store(true)
			var failed any
			panicked := false
			func() {
				defer func() {
					if v := recover(); v != nil {
						failed, panicked = v, true
					}
				}()
				failed = sess.Sync()
			}()
			fs.armed.Store(false)
			if fs.fired.Load() == 0 {
				t.Skipf("the Sync wrote nothing to %v", file)
			}
			if failed == nil {
				t.Fatalf("the Sync reported success though its write to %v failed", file)
			}
			t.Logf("the Sync, its write to %v failing: panicked %v: %v", file, panicked, failed)
			if panicked {
				f := db.failed.Load()
				if f == nil {
					t.Fatalf("the flush panicked and the database has not stopped")
				}
				// Every call is refused with the failure from now on.
				_, err := sess.Put("late", val, 0)
				if !errors.Is(err, ErrFailStop) {
					t.Errorf("Put on a stopped database: %v, want ErrFailStop", err)
				}
				if _, _, _, _, err := sess.Get("key0000001"); !errors.Is(err, ErrFailStop) {
					t.Errorf("Get on a stopped database: %v, want ErrFailStop", err)
				}
				if err := sess.Sync(); !errors.Is(err, ErrFailStop) {
					t.Errorf("Sync on a stopped database: %v, want ErrFailStop", err)
				}
				if err := sess.View(func(ro *ReadOnlyTx) error { return nil }); !errors.Is(err, ErrFailStop) {
					t.Errorf("View on a stopped database: %v, want ErrFailStop", err)
				}
				if err := sess.Update(func(rw *WriteTx) error { return nil }); !errors.Is(err, ErrFailStop) {
					t.Errorf("Update on a stopped database: %v, want ErrFailStop", err)
				}
				var fse *FailStopError
				if !errors.As(err, &fse) || fse.Cause == nil {
					t.Errorf("the refusal does not carry what stopped the database: %v", err)
				}
				// The flusher, asked to flush, does nothing, and does
				// not bring the process down.
				if err := db.doFlush(); !errors.Is(err, ErrFailStop) {
					t.Errorf("a flush on a stopped database: %v, want ErrFailStop", err)
				}
				db.safeDoFlush()
			}
			func() { defer func() { _ = recover() }(); sess.Close() }()
			if v := closesIn(t, db, "after the failed flush"); v != nil {
				t.Logf("Close after the failed flush panicked: %v", v)
			}

			// As after a crash at the failed write: everything written
			// is there.
			db2, err := OpenFlexDB(dir, &Config{FS: inner, BackgroundFlushInterval: time.Hour})
			if err != nil {
				t.Fatalf("reopening after the failed flush: %v", err)
			}
			db2.AllowReads()
			defer db2.Close()
			sess2 := db2.NewSessionPerGoro()
			defer sess2.Close()
			for i := 0; i < keys; i++ {
				k := fmt.Sprintf("key%07d", i)
				v, found, _, _, err := sess2.Get(k)
				if err != nil || !found || string(v) != string(val) {
					t.Fatalf("after reopening, %v: found %v, %v bytes, err %v", k, found, len(v), err)
				}
			}
			if _, found, _, _, _ := sess2.Get("late"); found {
				t.Errorf("a Put refused by the stopped database is there after reopening")
			}
		})
	}
}

// The flusher's own flush on a database that a caller's flush stopped:
// asked to flush, it does nothing, and Close, which waits for it, returns.
// (Had the write failed in the flusher's own goroutine, the panic would
// have ended the process: there is no one to recover it.)
func TestFlusherQuietAfterFailStop(t *testing.T) {
	inner, dir := newTestFS(t)
	fs := &faultFS{FS: inner, file: "FLEXSPACE.KV.SLOT_BLOCKS"}
	db, err := OpenFlexDB(dir, &Config{FS: fs, BackgroundFlushInterval: time.Hour})
	panicOn(err)
	db.AllowReads()
	sess := db.NewSessionPerGoro()
	val := []byte(strings.Repeat("v", 512))
	for i := 0; i < 2000; i++ {
		_, err := sess.Put(fmt.Sprintf("key%07d", i), val, 0)
		panicOn(err)
	}
	fs.armed.Store(true)
	func() {
		defer func() { _ = recover() }()
		_ = sess.Sync()
	}()
	fs.armed.Store(false)
	if db.failed.Load() == nil {
		t.Fatalf("the Sync's flush did not stop the database")
	}
	for i := 0; i < 50; i++ { // the flusher, woken, on a stopped database
		db.kickFlush()
		time.Sleep(time.Millisecond)
	}
	func() { defer func() { _ = recover() }(); sess.Close() }()
	closesIn(t, db, "with the flusher woken on a stopped database")
}

// What the holder of flushMu took, it lets go when its work panics, in
// whatever state: everyone else can then take every lock.
func TestReleaseFlushAfterPanic(t *testing.T) {
	for _, tc := range []struct {
		name string
		take func(l *dbLocks)
	}{
		{"flushMu alone", func(l *dbLocks) {}},
		{"the writers stopped", func(l *dbLocks) { l.flusherStopWriters() }},
		{"the read stripes swept", func(l *dbLocks) { l.sweepR() }},
		{"a chunk's sweep", func(l *dbLocks) { l.sweepRSawReaders() }},
		{"the writers stopped and the read stripes swept", func(l *dbLocks) { l.flusherStopWriters(); l.sweepR() }},
		{"swept and let go again", func(l *dbLocks) {
			l.flusherStopWriters()
			l.sweepR()
			l.unsweepR()
			l.flusherResumeWriters()
		}},
	} {
		l := newTestLocks()
		l.lockFlush()
		tc.take(l)
		l.releaseFlushAfterPanic()
		done := make(chan struct{})
		go func() {
			defer close(done)
			l.unlockRead(l.lockRead())
			l.unlockWrite(l.lockWrite())
			l.unlockStopWriters(l.lockStopWriters())
			l.lockView()
			l.unlockView()
			l.lockFlush()
			l.flusherStopWriters()
			l.sweepR()
			l.unsweepR()
			l.flusherResumeWriters()
			l.unlockFlush()
			l.Lock()
			l.Unlock()
		}()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatalf("%v: a lock was left held after releaseFlushAfterPanic", tc.name)
		}
		if l.heldR || l.heldW {
			t.Fatalf("%v: heldR %v heldW %v with nothing held", tc.name, l.heldR, l.heldW)
		}
	}
}

// failStopPut writes n keys; failStopCheck reopens dir with no faults and
// fails the test unless every one is there.
func failStopPut(sess *SessionPerGoro, n int, val []byte) {
	for i := 0; i < n; i++ {
		_, err := sess.Put(fmt.Sprintf("key%07d", i), val, 0)
		panicOn(err)
	}
}

func failStopCheck(t *testing.T, inner vfs.FS, dir string, n int, val []byte) {
	t.Helper()
	db, err := OpenFlexDB(dir, &Config{FS: inner, BackgroundFlushInterval: time.Hour})
	if err != nil {
		t.Fatalf("reopening: %v", err)
	}
	db.AllowReads()
	defer db.Close()
	sess := db.NewSessionPerGoro()
	defer sess.Close()
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("key%07d", i)
		v, found, _, _, err := sess.Get(k)
		if err != nil || !found || string(v) != string(val) {
			t.Fatalf("after reopening, %v: found %v, %v bytes, err %v", k, found, len(v), err)
		}
	}
}

// panicOf runs f and returns what it panicked with.
func panicOf(f func()) (v any) {
	defer func() { v = recover() }()
	f()
	return nil
}

// A maintenance call takes the exclusive lock and, before its own defer
// of the unlock is in place, finishes the flush that is under way
// (lockMaint). A write of that flush fails: the lock is let go, the
// database stops, Close returns, and the directory reopens with every key.
func TestLockMaintPanicLetsGo(t *testing.T) {
	const keys = 3000
	val := []byte(strings.Repeat("v", 512))
	for _, call := range []string{"VacuumKV", "VacuumVLOG", "makeRoom", "Close"} {
		t.Run(call, func(t *testing.T) {
			inner, dir := newTestFS(t)
			fs := &faultFS{FS: inner, file: "FLEXSPACE.KV.SLOT_BLOCKS"}
			db, err := OpenFlexDB(dir, &Config{FS: fs, DisableBackgroundFlush: true})
			panicOn(err)
			db.AllowReads()
			sess := db.NewSessionPerGoro()
			failStopPut(sess, keys, val)
			freezeForTest(db)
			L := &db.topMutRW

			fs.armed.Store(true)
			var v any
			switch call {
			case "VacuumKV":
				v = panicOf(func() { _, _ = sess.VacuumKV() })
			case "VacuumVLOG":
				v = panicOf(func() { _, _ = sess.VacuumVLOG() })
			case "makeRoom":
				v = panicOf(func() { _ = db.makeRoom() })
			case "Close":
				_ = sess.Close()
				v = closesIn(t, db, "its own finishing of the flush failing")
			}
			fs.armed.Store(false)
			if fs.fired.Load() == 0 {
				t.Fatalf("%v wrote nothing to the block file", call)
			}
			if v == nil {
				t.Fatalf("%v did not panic though the write failed", call)
			}
			if !L.tryLockExclusiveForTest() {
				t.Fatalf("%v panicked (%v) and left a lock held", call, v)
			}
			if db.failed.Load() == nil {
				t.Fatalf("%v panicked (%v) and the database has not stopped", call, v)
			}
			if call != "Close" {
				if _, err := sess.Put("late", val, 0); !errors.Is(err, ErrFailStop) {
					t.Errorf("Put on a stopped database: %v, want ErrFailStop", err)
				}
				_ = sess.Close()
			}
			if v := closesIn(t, db, "after "+call+" panicked"); v != nil {
				t.Errorf("Close after %v panicked: %v", call, v)
			}
			failStopCheck(t, inner, dir, keys, val)
		})
	}
}

// A Sync, and a Close, that flush under the exclusive lock (a Sync does
// with PiggybackGC_on_SyncOrFlush; a Close always) and whose write fails: the database stops,
// no auto-vacuum is started by the panicking call, the lock is let go,
// Close returns, and the directory reopens with every key.
func TestCloseAfterExclusivePanic(t *testing.T) {
	const keys = 3000
	val := []byte(strings.Repeat("v", 512))
	for _, call := range []string{"Sync", "Close"} {
		t.Run(call, func(t *testing.T) {
			inner, dir := newTestFS(t)
			fs := &faultFS{FS: inner, file: "FLEXSPACE.KV.SLOT_BLOCKS"}
			db, err := OpenFlexDB(dir, &Config{FS: fs, DisableBackgroundFlush: true, PiggybackGC_on_SyncOrFlush: true})
			panicOn(err)
			db.AllowReads()
			sess := db.NewSessionPerGoro()
			failStopPut(sess, keys, val)
			fs.armed.Store(true)
			var v any
			if call == "Sync" {
				v = panicOf(func() {
					if err := sess.Sync(); err != nil {
						panic(err)
					}
				})
				_ = sess.Close()
			} else {
				_ = sess.Close()
				v = closesIn(t, db, "its own flush failing")
			}
			fs.armed.Store(false)
			if fs.fired.Load() == 0 {
				t.Skipf("%v wrote nothing to the block file", call)
			}
			if v == nil {
				t.Fatalf("%v reported success though its write failed", call)
			}
			t.Logf("%v, its write failing: %v", call, v)
			if db.failed.Load() == nil {
				t.Fatalf("%v failed (%v) and the database has not stopped", call, v)
			}
			if !db.topMutRW.tryLockExclusiveForTest() {
				t.Fatalf("%v failed and left a lock held", call)
			}
			if v := closesIn(t, db, "after "+call+" failed"); v != nil {
				t.Errorf("Close after %v failed panicked: %v", call, v)
			}
			failStopCheck(t, inner, dir, keys, val)
		})
	}
}

// freezeForTest rotates the active memtable into the frozen position and
// leaves it there, uninstalled.
func freezeForTest(db *FlexDB) {
	L := &db.topMutRW
	L.lockFlush()
	L.flusherStopWriters()
	nm, err := db.rotatePrepare()
	panicOn(err)
	L.sweepR()
	db.rotateSwap(nm)
	L.unsweepR()
	L.flusherResumeWriters()
	L.unlockFlush()
}

// The calls that take the exclusive lock themselves and finish the flush
// under way before their own defer of the unlock is in place: an Update
// and a BeginUpdate on the exclusive path (here: auto-vacuum configured),
// DeleteRange, Clear. A write of that flush fails: the lock is let go,
// the database stops, Close returns, the directory reopens with every key
// (the range delete and the Clear never began).
func TestExclusiveBeginPanicLetsGo(t *testing.T) {
	const keys = 3000
	val := []byte(strings.Repeat("v", 512))
	for _, call := range []string{"Update", "BeginUpdate", "DeleteRange", "Clear"} {
		t.Run(call, func(t *testing.T) {
			inner, dir := newTestFS(t)
			fs := &faultFS{FS: inner, file: "FLEXSPACE.KV.SLOT_BLOCKS"}
			db, err := OpenFlexDB(dir, &Config{FS: fs, DisableBackgroundFlush: true, AutoVacuumPct: 0.5})
			panicOn(err)
			db.AllowReads()
			sess := db.NewSessionPerGoro()
			failStopPut(sess, keys, val)
			freezeForTest(db)

			fs.armed.Store(true)
			var v any
			switch call {
			case "Update":
				v = panicOf(func() { _ = sess.Update(func(rw *WriteTx) error { return nil }) })
			case "BeginUpdate":
				v = panicOf(func() {
					if tx, err := sess.BeginUpdate(); err == nil {
						tx.Rollback()
					}
				})
			case "DeleteRange":
				v = panicOf(func() { _, _, _ = sess.DeleteRange(true, "", "", true, true) })
			case "Clear":
				v = panicOf(func() { _, _ = sess.Clear(true) })
			}
			fs.armed.Store(false)
			if fs.fired.Load() == 0 {
				t.Fatalf("%v wrote nothing to the block file", call)
			}
			if v == nil {
				t.Fatalf("%v did not panic though the write failed", call)
			}
			if !db.topMutRW.tryLockExclusiveForTest() {
				t.Fatalf("%v panicked (%v) and left a lock held", call, v)
			}
			if db.failed.Load() == nil {
				t.Fatalf("%v panicked (%v) and the database has not stopped", call, v)
			}
			if _, err := sess.Put("late", val, 0); !errors.Is(err, ErrFailStop) {
				t.Errorf("Put on a stopped database: %v, want ErrFailStop", err)
			}
			func() { defer func() { _ = recover() }(); sess.Close() }()
			if v := closesIn(t, db, "after "+call+" panicked"); v != nil {
				t.Errorf("Close after %v panicked: %v", call, v)
			}
			failStopCheck(t, inner, dir, keys, val)
		})
	}
}

// An Update begun beside another goroutine's View, over a frozen
// memtable whose grace period has ended and an active one with writes in
// it: its begin installs the frozen one itself, holding flushMu with the
// writers stopped, to make room to rotate (beginSharedTx). A write of
// that install fails: the locks are let go, the database stops, the
// View's goroutine closes it, Close returns, and the directory reopens
// with every key of the frozen memtable, whose MEMWAL the rotation wrote
// out. (The Puts after it were in the MEMWAL's buffer, with no Sync: a
// stopped database writes nothing more, that buffer included, as a crash
// would not have.)
func TestSharedTxBeginPanicLetsGo(t *testing.T) {
	const keys = 3000
	val := []byte(strings.Repeat("v", 512))
	inner, dir := newTestFS(t)
	fs := &faultFS{FS: inner, file: "FLEXSPACE.KV.SLOT_BLOCKS"}
	db, err := OpenFlexDB(dir, &Config{FS: fs, DisableBackgroundFlush: true})
	panicOn(err)
	db.AllowReads()
	sess := db.NewSessionPerGoro()
	failStopPut(sess, keys, val)
	freezeForTest(db)
	db.mvcc.flushGrace() // a grace period begun after the freeze has ended

	opened, shut, viewDone := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		vs := db.NewSessionPerGoro()
		defer vs.Close()
		viewDone <- vs.View(func(ro *ReadOnlyTx) error {
			close(opened)
			<-shut
			return nil
		})
	}()
	<-opened
	for i := keys; i < keys+100; i++ { // the active memtable is not empty
		_, err := sess.Put(fmt.Sprintf("key%07d", i), val, 0)
		panicOn(err)
	}

	fs.armed.Store(true)
	ran := false
	v := panicOf(func() {
		if err := sess.Update(func(rw *WriteTx) error { ran = true; return nil }); err != nil {
			panic(err)
		}
	})
	fs.armed.Store(false)
	close(shut)
	if err := <-viewDone; err != nil {
		t.Errorf("the View beside the failed Update: %v", err)
	}
	if fs.fired.Load() == 0 {
		t.Fatalf("the Update's begin wrote nothing to the block file (ran %v, failed with %v)", ran, v)
	}
	if v == nil || ran {
		t.Fatalf("the Update ran (%v) though its begin's write failed: %v", ran, v)
	}
	t.Logf("the Update, its begin's write failing: %v", v)
	if !db.topMutRW.tryLockExclusiveForTest() {
		t.Fatalf("the Update's begin failed (%v) and left a lock held", v)
	}
	if db.failed.Load() == nil {
		t.Fatalf("the Update's begin failed (%v) and the database has not stopped", v)
	}
	func() { defer func() { _ = recover() }(); sess.Close() }()
	if v := closesIn(t, db, "after the Update's begin failed"); v != nil {
		t.Errorf("Close after the Update's begin failed panicked: %v", v)
	}
	failStopCheck(t, inner, dir, keys, val)
}

// tryLockExclusiveForTest reports whether flushMu and writeMu are free.
func (l *dbLocks) tryLockExclusiveForTest() bool {
	if !l.flushMu.TryLock() {
		return false
	}
	defer l.flushMu.Unlock()
	if !l.writeMu.TryLock() {
		return false
	}
	l.writeMu.Unlock()
	return true
}
