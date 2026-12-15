package yogadb

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/glycerine/vfs"
)

// The frozen memtable. See NEW_LOCKING.md.
//
// A background flush does not write the active memtable into FlexSpace
// while holding everyone else out. It first rotates: the active memtable
// becomes the frozen one, and a new, empty active memtable takes its place.
// The frozen memtable is never modified again. The flush then installs it
// into FlexSpace a chunk at a time, and drops it when every entry is
// installed and FlexSpace has been synced.
//
// So there are three layers, searched top-down; the first that has the key
// wins:
//
//	active memtable  ->  frozen memtable (if any)  ->  FlexSpace
//
// An entry installed into FlexSpace is identical to the frozen entry it
// came from, so a reader gets the same answer however much of the frozen
// memtable has been installed.

// memEmpty reports that neither memtable holds any data.
func (db *FlexDB) memEmpty() bool {
	return db.mt.empty.Load() && db.frozen == nil
}

// belowMayExist reports whether anything may exist below the active
// memtable, in the frozen memtable or in FlexSpace.
// refreshBelowMaybe sets belowMaybe from the layers. It runs whenever the
// exclusive lock is released (dbLocks.beforeUnlock) and at a rotation; a
// flush that ends leaves it true, since FlexSpace then has data.
func (db *FlexDB) refreshBelowMaybe() {
	db.belowMaybe.Store(db.frozen != nil || (db.ff != nil && db.ff.Size() != 0))
}

func (db *FlexDB) belowMayExist() bool {
	return db.frozen != nil || db.ff.Size() != 0
}

// memGet returns key's entry in the active memtable, or else in the frozen
// one.
func (db *FlexDB) memGet(key string, x bool) (KV, bool) {
	if !db.mt.empty.Load() {
		if kv, ok := db.mt.get(key, x); ok {
			return kv, true
		}
	}
	if fz := db.frozen; fz != nil {
		return fz.get(key, x)
	}
	return KV{}, false
}

// memView is the memtables a reader reads: the active one, and the frozen
// one (nil if none). A View loads it once, after taking its snapshot, and
// reads it for its lifetime (MVCC.md, step 3c; rVer in the Lean model);
// other readers read the current one (curMem), under a read stripe.
type memView struct{ a, f *memtable }

func (db *FlexDB) curMem() memView { return memView{a: db.mt, f: db.frozen} }

// empty reports that the memtables hold nothing.
func (v memView) empty() bool {
	return v.a.empty.Load() && (v.f == nil || v.f.empty.Load())
}

// memGetAt is memGet for a reader with snapshot S: in each memtable,
// key's newest version at or below S. A memtable whose versions of key are
// all above S is passed over.
func (db *FlexDB) memGetAt(key string, S HLC, x bool) (KV, bool) {
	return db.curMem().getAt(key, S, x)
}

func (v memView) getAt(key string, S HLC, x bool) (KV, bool) {
	if !v.a.empty.Load() {
		if kv, ok := v.a.getAt(key, S, x); ok {
			return kv, true
		}
	}
	if fz := v.f; fz != nil {
		return fz.getAt(key, S, x)
	}
	return KV{}, false
}

// memSeekGE returns the entry with the smallest key >= target (> target if
// strict) in the two memtables, among the keys with a version at or below
// S, at that version. If both hold that key so, the active memtable's
// entry is returned.
func (db *FlexDB) memSeekGE(target string, strict bool, x bool, S HLC) (KV, bool) {
	return db.curMem().seekGE(target, strict, x, S)
}

func (v memView) seekGE(target string, strict bool, x bool, S HLC) (KV, bool) {
	fz := v.f
	if fz == nil {
		return v.a.seekGE(target, strict, x, S)
	}
	a, okA := v.a.seekGE(target, strict, x, S)
	f, okF := fz.seekGE(target, strict, x, S)
	if !okF || (okA && a.Key <= f.Key) {
		return a, okA
	}
	return f, true
}

// memSeekLE returns the entry with the largest key <= target (< target if
// strict) in the two memtables. An empty target means the largest key. If
// both hold that key, the active memtable's entry is returned.
func (db *FlexDB) memSeekLE(target string, strict bool, x bool, S HLC) (KV, bool) {
	return db.curMem().seekLE(target, strict, x, S)
}

func (v memView) seekLE(target string, strict bool, x bool, S HLC) (KV, bool) {
	fz := v.f
	if fz == nil {
		return v.a.seekLE(target, strict, x, S)
	}
	a, okA := v.a.seekLE(target, strict, x, S)
	f, okF := fz.seekLE(target, strict, x, S)
	if !okF || (okA && a.Key >= f.Key) {
		return a, okA
	}
	return f, true
}

const (
	memWalName       = "FLEXDB.MEMWAL"
	memWalFrozenName = "FLEXDB.MEMWAL.FROZEN"
	// memWalRecycleName is a retired MEMWAL kept for the next rotation
	// to write over: its header names a generation no record in it has,
	// so recovery never replays it.
	memWalRecycleName = "FLEXDB.MEMWAL.RECYCLE"
)

// flushChunkBudget is how long a chunk of a background flush goes on
// starting new intervals. A chunk writes at least one interval, of up to
// flexdbSparseIntervalCount keys, and that takes a millisecond or two; so
// a chunk is one interval, and that is how long it holds the readers out.
const flushChunkBudget = 500 * time.Microsecond

// flushPauseMax bounds the turn that a background flush leaves readers
// between two chunks (dbLocks.flusherMayPause). The turn is as long as
// the chunk took, however long that is on this machine, so that readers
// have half the time; the bound is only for a chunk that stalled.
const flushPauseMax = 100 * time.Millisecond

// lockMaint takes the exclusive lock for an operation that works on
// FlexSpace directly, and finishes any background flush first. Such an
// operation then finds the two layers it has always had: one memtable and
// FlexSpace.
//
// It returns with the lock held, or panics with it let go: a caller's
// defer of the unlock is not in place yet when finishing the flush fails.
func (db *FlexDB) lockMaint() {
	db.topMutRW.Lock()
	if f := db.failed.Load(); f != nil {
		// Stopped (failStop) since this call began: it writes nothing.
		db.topMutRW.Unlock()
		panic(f)
	}
	db.drainFrozenOrLetGo()
}

func (db *FlexDB) mustDrainFrozenXLocked() {
	if err := db.drainFrozenXLocked(); err != nil {
		panicf("flexdb: finishing the background flush: %v", err)
	}
}

// canRotateXLocked reports whether the active memtable can become the
// frozen one. Caller holds flushMu and has stopped the writers.
func (db *FlexDB) canRotateXLocked() bool {
	m := db.mt
	return db.frozen == nil && !db.closed && db.allowReads.Load() &&
		db.snap == nil && db.restoreID == "" && db.snapshotFault == nil &&
		m.snapshot == nil && m.bulk.count == 0 && !m.empty.Load()
}

// rotateXLocked makes the active memtable the frozen one and installs an
// empty active memtable with a new MEMWAL file. Caller holds every lock,
// and canRotateXLocked is true.
func (db *FlexDB) rotateXLocked() error {
	nm, err := db.rotatePrepare()
	if err != nil {
		return err
	}
	db.rotateSwap(nm)
	return nil
}

// rotatePrepare does the file work of a rotation and returns the next
// active memtable. Caller holds flushMu and has stopped the writers; point
// reads may be running.
//
// Each memtable generation has its own MEMWAL file (rule W1). The active
// one is always FLEXDB.MEMWAL; at rotation that file is renamed to
// FLEXDB.MEMWAL.FROZEN and a new FLEXDB.MEMWAL is created. Recovery replays
// the frozen file, if there is one, and then the active one (rule W4).
func (db *FlexDB) rotatePrepare() (*memtable, error) {
	old := db.mt

	// Rule W2: the outgoing MEMWAL is completely durable before any write
	// goes to the next one. Otherwise a crash could keep a later write and
	// lose an earlier one. It is already, with no fsync to do, if nothing
	// was written to it since its last one: a WriteTx's commit syncs it,
	// and the Sync or the next WriteTx's begin that follows rotates it.
	if err := old.logFlush(); err != nil {
		return nil, fmt.Errorf("flush memwal: %w", err)
	}
	if !old.walIsSynced() {
		mark := old.walMark()
		if err := old.memWalFD.Sync(); err != nil {
			return nil, fmt.Errorf("sync memwal: %w", err)
		}
		old.walSyncedTo(mark)
		atomic.AddInt64(&db.MemWALFsyncs, 1)
	}

	walPath := filepath.Join(db.Path, memWalName)
	frozenPath := filepath.Join(db.Path, memWalFrozenName)
	recyclePath := filepath.Join(db.Path, memWalRecycleName)
	if err := db.vfs.Rename(walPath, frozenPath); err != nil {
		return nil, fmt.Errorf("rename memwal: %w", err)
	}
	// The MEMWAL retired at the last rotation, if kept, becomes the new
	// one: its records are written over its old ones, in place.
	recycled := false
	if fileExists(db.vfs, recyclePath) {
		if err := db.vfs.Rename(recyclePath, walPath); err == nil {
			recycled = true
		}
	}
	// putBack restores the names; the old memtable stays active.
	putBack := func() {
		if recycled {
			_ = db.vfs.Rename(walPath, recyclePath)
		}
		_ = db.vfs.Rename(frozenPath, walPath)
	}
	fd, err := db.vfs.OpenReadWrite(walPath, vfs.WriteCategoryUnspecified)
	if err != nil {
		putBack()
		return nil, fmt.Errorf("create memwal: %w", err)
	}
	nm := db.takeSpare()
	if nm == nil {
		nm = db.newMemtable(fd)
	} else {
		nm.memWalFD = fd
	}
	nm.walWrote() // another file: nothing is known of it yet
	nm.beforeWALWrite = db.flushVLOGBuf
	nm.memWalBytesWritten = &db.MemWALBytesWritten
	nm.memWalFsyncs = &db.MemWALFsyncs
	// A recycled file has the header of a new generation already,
	// written and synced when it was retired, tree version 0, and no
	// record of that generation: it is used as it is, with no write and
	// no fsync here (logAdoptGeneration).
	//
	// Otherwise a new generation is started in it. Its timestamp must be
	// later than the file's own, which is later than any record in it.
	nm.memWalTS = 0
	adopted := false
	if recycled {
		if adopted, err = nm.logAdoptGeneration(); err != nil {
			err = fmt.Errorf("read recycled memwal header: %w", err)
		} else if !adopted {
			if nm.memWalTS, err = nm.logTimestamp(); err != nil {
				err = fmt.Errorf("read recycled memwal header: %w", err)
			}
		}
	}

	// Tree version 0 in the header: recovery always replays this MEMWAL.
	// FlexSpace checkpoints taken while it fills (the frozen memtable's
	// flush ends with one) do not contain its entries.
	ts := uint64(time.Now().UnixNano())
	if err == nil && !adopted {
		err = nm.logRestartSyncWithVersion(ts, 0)
	}
	if err == nil {
		err = syncDir(db.vfs, db.Path)
	}
	if err != nil {
		fd.Close()
		nm.memWalFD = nil
		db.spare, db.spareDropE, db.spareFresh = nm, 0, true // no reader had it
		putBack()
		return nil, fmt.Errorf("start memwal: %w", err)
	}
	return nm, nil
}

// rotateSwap makes the active memtable the frozen one and nm the active
// one. Caller holds every lock.
func (db *FlexDB) rotateSwap(nm *memtable) {
	old := db.mt
	old.immutable.Store(true)
	db.frozen = old
	// G2 is for what the install changes under a reader in FlexSpace. An
	// empty memtable (swapToSpare's rotation) changes nothing there: its
	// drop waits for no reader (TestSyncDoesNotWaitForLaterView).
	db.frozenGraced = old.empty.Load()
	db.mt = nm
	db.publishMemSet()
	db.frozenE = db.mvcc.epoch.Load()
	db.rotations++
	db.belowMaybe.Store(true)
}

// drainFrozenXLocked installs what is left of the frozen memtable, syncs
// FlexSpace and drops the frozen memtable. Caller holds the exclusive lock.
func (db *FlexDB) drainFrozenXLocked() error {
	fz := db.frozen
	if fz == nil {
		return nil
	}
	if _, err := db.flushMemtableChunk(fz, true, 0); err != nil {
		return fmt.Errorf("flush frozen memtable: %w", err)
	}
	return db.finishFrozenFlushXLocked()
}

// finishFrozenFlushXLocked makes the fully installed frozen memtable
// durable in FlexSpace and drops it. Caller holds every lock.
func (db *FlexDB) finishFrozenFlushXLocked() error {
	if err := db.cache.flushDirtyPages(); err != nil {
		return fmt.Errorf("flush dirty pages: %w", err)
	}
	db.persistCounters()
	db.ff.Sync()
	fz := db.frozen
	db.frozen = nil
	db.publishMemSet()
	db.flushSeq++
	return db.retireFrozen(fz)
}

// finishFrozenFlush is finishFrozenFlushXLocked for the flusher, which
// holds flushMu and stops the point reads only while it changes what they
// read.
func (db *FlexDB) finishFrozenFlush() error {
	L := &db.topMutRW
	// The page writes run with the readers going; the sweep below
	// finishes what they read.
	if err := db.cache.writeDirtyPagesInPlace(); err != nil {
		return fmt.Errorf("flush dirty pages: %w", err)
	}
	// What is left moves pages and changes the FlexTree: in chunks,
	// readers going on between them.
	var pos *dirtyPagesPos
	for {
		L.sweepR()
		var err error
		db.ff.bm.deferWrite = true // as in installChunkDeferred
		pos, err = db.cache.flushDirtyPagesFrom(pos, time.Now().Add(flushChunkBudget))
		db.ff.bm.deferWrite = false
		if err != nil {
			L.unsweepR()
			db.ff.finishDeferred()
			return fmt.Errorf("flush dirty pages: %w", err)
		}
		if pos == nil {
			break // still swept; syncIO below does what was put off
		}
		L.unsweepR()
		db.ff.finishDeferred()
	}
	db.persistCounters()
	L.unsweepR()
	// The fsyncs run with the readers going (FlexSpace.syncIO); the
	// frozen memtable stays until they are done, as its entries are
	// durable only then.
	db.ff.syncDue = false // this is that sync
	db.ff.syncIO(false, false)
	L.sweepR()
	db.ff.truncateTrailingBlocks()
	fz := db.frozen
	db.frozen = nil
	db.publishMemSet()
	db.flushSeq++
	L.unsweepR()
	return db.retireFrozen(fz)
}

// retireFrozen keeps the MEMWAL of a dropped frozen memtable for the next
// rotation to write over, and the memtable too. Nobody else can reach fz
// any more. Caller holds flushMu.
func (db *FlexDB) retireFrozen(fz *memtable) error {
	// Rule W3: only now, with every entry in synced FlexSpace, may the
	// frozen MEMWAL go.
	if err := db.recycleFrozenMemWAL(fz); err != nil {
		return err
	}
	fz.memWalFD = nil
	// A View that loaded fz may still read it: it is emptied when it is
	// reused (takeSpare). The epoch is read after the drop is published.
	db.spare, db.spareDropE, db.spareFresh = fz, db.mvcc.epoch.Load(), false
	return nil
}

// swapToSpare rotates an empty active memtable out for the spare, if the
// spare has room for many more keys: a Sync's rotation leaves the next
// writes a fresh memtable, which grows its arrays and index as they come,
// while the memtable it flushed, already grown, waits as the spare. The
// rotation reuses the spare only once its grace period has ended. That
// is waited for briefly, for the point reads under way, and never for a
// View: one still open, which may have opened during the install Sync
// has just finished, would keep Sync, holding flushMu, until it closed
// (TestSyncDoesNotWaitForLaterView). Then there is no swap. It returns
// the memtable it rotated out, now frozen and empty, for the caller to
// drop (doFlushHeld), or nil. It takes flushMu as Sync does, counted: a
// flusher waiting out a View lets it go.
func (db *FlexDB) swapToSpare() *memtable {
	L := &db.topMutRW
	L.lockFlushAhead()
	defer L.unlockFlush()
	m, sp := db.mt, db.spare
	ok := func() bool {
		return db.frozen == nil && db.mt == m && db.spare == sp && sp != nil &&
			!db.closed && db.allowReads.Load() && db.snap == nil &&
			db.restoreID == "" && db.snapshotFault == nil &&
			m.snapshot == nil && m.bulk.count == 0 && m.empty.Load()
	}
	if !ok() {
		return nil
	}
	c, cs := m.slotCap(), sp.slotCap()
	if cs < swapToSpareMin || cs < 4*c {
		return nil
	}
	if !db.spareFresh && !db.mvcc.graceWaitReads(db.spareDropE) {
		return nil
	}
	L.flusherStopWriters()
	defer L.flusherResumeWriters()
	if !ok() {
		return nil
	}
	nm, err := db.rotatePrepare()
	if err != nil {
		return nil
	}
	L.sweepR()
	db.rotateSwap(nm)
	L.unsweepR()
	return m
}

// swapToSpareMin is the fewest slots a spare must have room for to be
// swapped in.
const swapToSpareMin = 1 << 14

// takeSpare returns the spare memtable, emptied, if no reader can have it
// any more; otherwise nil, and the spare is left to the GC. Caller holds
// flushMu.
func (db *FlexDB) takeSpare() *memtable {
	fz := db.spare
	db.spare = nil
	if fz == nil || (!db.spareFresh && !db.mvcc.graceEndedSince(db.spareDropE)) {
		return nil
	}
	fz.immutable.Store(false)
	fz.rolledBack.Store(false)
	// The ordered index's array is kept too: no reader has it, the
	// grace period being over. Emptied, so that it holds no old keys.
	ord := fz.ord
	clear(ord)
	fz.clearData(true)
	fz.ord = ord[:0]
	fz.memWalBuf = fz.memWalBuf[:0]
	fz.memWalWriteOffset = memWalHeaderSize
	return fz
}

// recycleFrozenMemWAL renames fz's MEMWAL, FLEXDB.MEMWAL.FROZEN, to
// FLEXDB.MEMWAL.RECYCLE, after giving it the header of a new generation
// and syncing it: none of its records is of that generation, so if a
// crash loses the rename, recovery replays nothing from it (and then
// removes it) rather than a stale generation over newer data.
func (db *FlexDB) recycleFrozenMemWAL(fz *memtable) error {
	ts := uint64(time.Now().UnixNano())
	err := fz.logRestartSyncWithVersion(ts, 0)
	err = errors.Join(err, fz.memWalFD.Close())
	if err == nil {
		err = db.vfs.Rename(filepath.Join(db.Path, memWalFrozenName), filepath.Join(db.Path, memWalRecycleName))
	}
	if err != nil {
		// The generation was retired; it just cannot be reused.
		_ = db.vfs.Remove(filepath.Join(db.Path, memWalRecycleName))
		return errors.Join(fmt.Errorf("recycle frozen memwal: %w", err), db.removeFrozenMemWAL(nil))
	}
	return nil
}

// removeFrozenMemWAL empties and removes FLEXDB.MEMWAL.FROZEN. fd is the
// open file, or nil to open it by name. The file is emptied and synced
// before it is unlinked, so a crash that loses the unlink leaves an empty
// file and not a stale generation that recovery would replay over newer
// data.
func (db *FlexDB) removeFrozenMemWAL(fd vfs.File) error {
	frozenPath := filepath.Join(db.Path, memWalFrozenName)
	if fd == nil {
		if !fileExists(db.vfs, frozenPath) {
			return nil
		}
		var err error
		fd, err = db.vfs.OpenReadWrite(frozenPath, vfs.WriteCategoryUnspecified)
		if err != nil {
			return fmt.Errorf("open frozen memwal: %w", err)
		}
	}
	err := fd.Truncate(0)
	if err == nil {
		err = fd.Sync()
	}
	err = errors.Join(err, fd.Close())
	if err != nil {
		return fmt.Errorf("empty frozen memwal: %w", err)
	}
	if err := db.vfs.Remove(frozenPath); err != nil {
		return fmt.Errorf("remove frozen memwal: %w", err)
	}
	return nil
}

// recoverFrozenMemWAL replays FLEXDB.MEMWAL.FROZEN into FlexSpace, if the
// file exists and holds records. The file is removed later, once FlexSpace
// has been synced.
func (db *FlexDB) recoverFrozenMemWAL() (replayed bool, err error) {
	frozenPath := filepath.Join(db.Path, memWalFrozenName)
	if !fileExists(db.vfs, frozenPath) {
		return false, nil
	}
	fd, err := db.vfs.OpenReadWrite(frozenPath, vfs.WriteCategoryUnspecified)
	if err != nil {
		return false, fmt.Errorf("flexdb: recovery open frozen memwal: %w", err)
	}
	defer fd.Close()
	fi, err := fd.Stat()
	if err != nil {
		return false, fmt.Errorf("flexdb: recovery inspect frozen memwal: %w", err)
	}
	if fi.Size() <= memWalHeaderSize {
		return false, nil
	}
	if err := db.logRedo(fd, fi.Size()); err != nil {
		return false, fmt.Errorf("flexdb: recovery frozen memwal: %w", err)
	}
	if err := db.cache.flushDirtyPages(); err != nil {
		return false, fmt.Errorf("flexdb: recovery flush dirty pages: %w", err)
	}
	return true, nil
}
