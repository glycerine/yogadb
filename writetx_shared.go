package yogadb

import (
	"fmt"
	"sync/atomic"
	"time"
)

// A WriteTx that runs with readers going on (MVCC.md, section 4.3). It
// holds flushMu and stops the writers from begin to end, writes into an
// active memtable that held nothing when it began, and keeps a reservation
// on stripe 0's slot, so none of its versions is visible until the writers
// resume after Commit. Rollback swaps that memtable for an empty one
// (wAbort, inv_wAbort in formal/lean/NewLocking/MVCC.lean).

// sharedTxOK reports whether a WriteTx may run with readers going on: not
// in a state that needs the database to itself. With auto-vacuum on, a
// WriteTx keeps the exclusive path: its Commit hands the lock straight to
// the vacuum when the trigger fires, ahead of the writers queued behind it.
func (db *FlexDB) sharedTxOK() bool {
	return !db.exclusiveTx && db.cfg.AutoVacuumPct <= 0 && db.sharedSyncOK()
}

// sharedSyncOK reports whether Sync may run with readers going on.
func (db *FlexDB) sharedSyncOK() bool {
	return !db.topMutRW.viewStopsWriters &&
		db.allowReads.Load() && !db.closed && db.snap == nil && db.restoreID == "" &&
		db.snapshotFault == nil && db.cfg.MemtableKind == MemtableKeyStable
}

// beginSharedTx starts a shared WriteTx, or returns nil if the state needs
// the exclusive path; then it holds nothing.
func (db *FlexDB) beginSharedTx(managedByUpdate bool) (*WriteTx, error) {
	L := &db.topMutRW
	// With a View open, which may be the caller's own, flushMu is taken
	// as a waiter, which a flusher waiting out that View lets in.
	lock := L.lockFlush
	if db.viewsOpen() {
		lock = L.lockFlushWaiter
	}
	// The memtables change only under flushMu.
	lock()
	ok := db.sharedTxOK()
	busy := !db.mt.empty.Load() || db.frozen != nil
	L.unlockFlush()
	if !ok {
		return nil, nil
	}
	// With a View open, which may be the caller's own, the transaction
	// does not install a frozen memtable it can leave for later: that
	// waits for every View open before the rotation (its grace period).
	// The transaction needs only an empty active memtable, which a
	// rotation gives it with no wait. Without one, flush most of the
	// memtable with the writers running.
	views := db.viewsOpen()
	if views {
		lock = L.lockFlushWaiter
	}
	if busy && !views {
		if err := db.doFlush(); err != nil {
			return nil, fmt.Errorf("flexdb: begin write transaction flush: %w", err)
		}
	}
	lock()
	L.flusherStopWriters()
	release := func() {
		L.flusherResumeWriters()
		L.unlockFlush()
	}
	if !db.sharedTxOK() {
		release()
		return nil, nil
	}
	// What came in meanwhile, with the writers stopped. With a View open,
	// a frozen memtable stays frozen if the active one is empty, or is
	// installed (waiting for the Views) only to make room to rotate.
	if db.frozen != nil && (!views || !db.mt.empty.Load()) {
		// To rotate, the frozen memtable goes first; with a View open,
		// only if its grace period has ended, else the transaction fails
		// rather than wait for a View (GraceYield.tla, TFail; as a Put
		// at the hard cap does).
		if views && !db.frozenGraced {
			if !db.mvcc.graceEndedSince(db.frozenE) {
				release()
				return nil, fmt.Errorf("flexdb: begin write transaction: a frozen memtable waits for an open View: %w", ErrMemoryFull)
			}
			db.frozenGraced = true
		}
		if err := db.installFrozenHeld(); err != nil {
			release()
			return nil, err
		}
	}
	if !db.mt.empty.Load() {
		if !db.canRotateXLocked() {
			release()
			return nil, nil
		}
		nm, err := db.rotatePrepare()
		if err != nil {
			release()
			return nil, fmt.Errorf("flexdb: begin write transaction rotate: %w", err)
		}
		L.sweepR()
		db.rotateSwap(nm)
		L.unsweepR()
		if !views {
			if err := db.installFrozenHeld(); err != nil {
				release()
				return nil, err
			}
		}
	}
	// Rule V1: reserve below every HLC the transaction will take.
	db.mvcc.reserve(0, db.hlc.Aload())
	db.sharedTx = true
	tx := &WriteTx{
		txBase:          txBase{db: db, S: hlcLatest},
		x:               false,
		shared:          true,
		managedByUpdate: managedByUpdate,
		beginLiveKeys:   db.liveKeys.Load(),
		beginBigKeys:    db.liveBigKeys.Load(),
		beginSmallKeys:  db.liveSmallKeys.Load(),
		beginAutoDel:    atomic.LoadInt64(&db.autoVacuumDeletedBytes),
		beginAutoVLOG:   atomic.LoadInt64(&db.autoVacuumVLOGDeletedBytes),
	}
	return tx, nil
}

// installFrozenHeld installs the frozen memtable and drops it, as the
// flusher does (grace period, then chunks under read sweeps). The caller
// holds flushMu and has stopped the writers.
func (db *FlexDB) installFrozenHeld() error {
	L := &db.topMutRW
	fz := db.frozen
	if !db.frozenGraced {
		db.mvcc.flushGrace()
		db.frozenGraced = true
	}
	fz.ensureOrdered(false) // with the readers going, as in doFlush
	for {
		t0 := time.Now()
		sawReaders := L.sweepRSawReaders()
		done, err := db.installChunkDeferred(fz)
		pause := L.flusherMayPause(sawReaders)
		L.unsweepR()
		db.ff.finishDeferred() // with the readers going
		if err != nil {
			return fmt.Errorf("flexdb: write transaction flush: %w", err)
		}
		if done {
			break
		}
		if pause {
			L.flusherPause(min(time.Since(t0), flushPauseMax))
		}
	}
	return db.finishFrozenFlush()
}

// endSharedTx lets the writers and the flusher go on. Resuming the writers
// raises the watermark to the clock (beforeWritersResume): what the
// transaction committed is visible to every reader that starts afterwards.
func (tx *WriteTx) endSharedTx() {
	db := tx.db
	db.sharedTx = false
	db.mvcc.clear(0)
	db.topMutRW.flusherResumeWriters()
	db.topMutRW.unlockFlush()
}

// commitShared makes the transaction durable: its MEMWAL records, ended by
// the COMMIT record, synced.
func (tx *WriteTx) commitShared() error {
	if err := tx.commitWalTxn(); err != nil {
		return err
	}
	mt := tx.db.mt
	if err := mt.logFlush(); err != nil {
		return fmt.Errorf("flexdb: write transaction commit: %w", err)
	}
	if !tx.db.cfg.OmitMemWalFsync {
		if err := mt.memWalFD.Sync(); err != nil {
			return fmt.Errorf("flexdb: write transaction commit sync: %w", err)
		}
	}
	return nil
}

// rollbackShared discards the transaction: the active memtable, which
// holds only its versions, gives way to an empty one, which takes over its
// MEMWAL file, restarted. The old one is the spare, emptied only when
// reused after a grace period begun after this (reuse_safe): a View that
// loaded it reads it intact meanwhile, and finds nothing in it at its
// snapshot, taken before it loaded it. A Get takes its snapshot after,
// perhaps above the transaction's versions: it is told by rolledBack
// (RollbackRead.tla).
func (tx *WriteTx) rollbackShared() error {
	db := tx.db
	old := db.mt
	nm := db.takeSpare()
	if nm == nil {
		nm = newMemtableWithKind(old.memWalFD, db.cfg.MemtableKind)
		nm.setMV(&db.mvcc)
		nm.deferredOut = &db.autoVacuumDeferred
	} else {
		nm.memWalFD = old.memWalFD
	}
	nm.beforeWALWrite = db.flushVLOGBuf
	nm.memWalBytesWritten = &db.MemWALBytesWritten
	nm.memWalFsyncs = &db.MemWALFsyncs
	nm.memWalTS = old.memWalTS
	ts := uint64(time.Now().UnixNano())
	if ts <= nm.memWalTS {
		ts = nm.memWalTS + 1
	}
	err := nm.logRestartSyncWithVersion(ts, 0)

	L := &db.topMutRW
	// Before the transaction ends and the watermark rises above its
	// versions: a Get takes its snapshot after it has loaded the
	// memtables (memGetIn).
	old.rolledBack.Store(true)
	L.sweepR()
	db.mt = nm
	db.publishMemSet()
	db.flushSeq++
	L.unsweepR()
	old.memWalFD = nil
	old.immutable.Store(true)
	db.spare, db.spareDropE = old, db.mvcc.epoch.Load()

	db.liveKeys.Store(tx.beginLiveKeys)
	db.liveBigKeys.Store(tx.beginBigKeys)
	db.liveSmallKeys.Store(tx.beginSmallKeys)
	atomic.StoreInt64(&db.autoVacuumDeletedBytes, tx.beginAutoDel)
	atomic.StoreInt64(&db.autoVacuumVLOGDeletedBytes, tx.beginAutoVLOG)
	tx.walTxnBegun = false
	if err != nil {
		return fmt.Errorf("flexdb: rollback restart memwal: %w", err)
	}
	return nil
}

// syncShared is Sync with readers going on: the memtable it starts with is
// rotated and installed as the flusher does it, and then FlexSpace, the
// VLOG and the directory are synced. It reports false, holding nothing,
// for a state that needs the database to itself; Sync then takes the
// exclusive path.
func (db *FlexDB) syncShared() (ok bool, err error) {
	L := &db.topMutRW
	L.lockFlush()
	if !db.sharedSyncOK() || db.cfg.PiggybackGC_on_SyncOrFlush {
		L.unlockFlush()
		return false, nil
	}
	// The writes before this call are in the active memtable or the
	// frozen one: wait for the next rotation and the install after it.
	target := db.rotations + 1
	needRot := !db.mt.empty.Load()
	L.unlockFlush()
	for {
		L.lockFlush()
		done := db.frozen == nil && (!needRot || db.rotations >= target)
		L.unlockFlush()
		if done {
			break
		}
		if err := db.doFlush(); err != nil {
			return true, err
		}
	}
	if db.swapToSpare() {
		for {
			L.lockFlush()
			done := db.frozen == nil
			L.unlockFlush()
			if done {
				break
			}
			if err := db.doFlush(); err != nil {
				return true, err
			}
		}
	}
	L.lockFlush()
	defer L.unlockFlush()
	if !needRot && db.cache != nil && db.cache.hasDirtyPages() {
		L.sweepR()
		err := db.cache.flushDirtyPages()
		if err == nil {
			db.persistCounters()
			db.ff.Sync()
		}
		L.unsweepR()
		if err != nil {
			return true, fmt.Errorf("flexdb: Sync flush dirty pages: %w", err)
		}
	}
	if db.cfg.OmitMemWalFsync {
		if err := db.vlog.sync(); err != nil {
			return true, fmt.Errorf("flexdb: Sync VLOG: %w", err)
		}
	}
	if db.dirSyncNeeded {
		if err := syncDir(db.vfs, db.Path); err != nil {
			return true, fmt.Errorf("flexdb: sync dir: %w", err)
		}
		db.dirSyncNeeded = false
	}
	return true, nil
}
