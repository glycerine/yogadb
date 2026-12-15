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
	return db.allowReads.Load() && !db.closed && db.snap == nil && db.restoreID == "" &&
		db.snapshotFault == nil
}

// beginSharedTx starts a shared WriteTx, or returns nil if the state needs
// the exclusive path; then it holds nothing.
//
// It needs an empty active memtable, with the writers stopped, and it
// never waits for a reader while it holds them stopped: a View may stay
// open as long as its caller likes, and its caller may be waiting for a
// writer. (Its own session's View it never meets: an Update inside one
// returns ErrNestedTx, SESSIONS.md.) So what it finds frozen it
// installs only if that memtable's grace period has ended, or ends when
// the point reads under way have finished and any View in its way has
// closed, which it gives a moment and no more (graceWaitReads); otherwise
// it leaves it frozen and runs over it.
// A View is a reader the grace period waits for whenever it opened; asking
// whether one is open (viewsOpen) says only what was so at that moment
// (TestUpdateBeginDoesNotWaitForView; ViewGate.tla, WritersRun).
//
// A panic in it (a write to the disk that failed, installing what was
// frozen) stops the database and lets go what it holds before it goes on.
func (db *FlexDB) beginSharedTx(managedByUpdate bool) (*WriteTx, error) {
	L := &db.topMutRW
	held := false // this goroutine holds flushMu
	defer func() {
		if r := recover(); r != nil {
			db.failStop(r)
			if held {
				L.releaseFlushAfterPanic()
			}
			panic(r)
		}
	}()
	for {
		// With a View open, another goroutine's, which may stay open as
		// long as its caller likes, flushMu is taken as a waiter, which a
		// flusher waiting out that View lets in: writers do not wait for
		// readers (MVCC.md). SESSIONS.md, step 7: this was kept.
		lock := L.lockFlush
		if db.viewsOpen() {
			lock = L.lockFlushWaiter
		}
		// The memtables change only under flushMu.
		lock()
		held = true
		ok := db.sharedTxOK()
		busy := !db.mt.empty.Load() || db.frozen != nil
		held = false
		L.unlockFlush()
		if !ok {
			return nil, nil
		}
		// With a View open, the transaction does not install a frozen
		// memtable it can leave for later, and does not flush first: that
		// waits for every View open before the rotation (its grace
		// period). A rotation gives it an empty active memtable with no
		// wait. Without one, flush most of the memtable with the writers
		// running.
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
		held = true
		L.flusherStopWriters()
		release := func() {
			L.flusherResumeWriters()
			held = false
			L.unlockFlush()
		}
		if !db.sharedTxOK() {
			release()
			return nil, nil
		}
		// graced: the frozen memtable can be installed with no wait.
		graced := func() bool {
			if !db.frozenGraced && db.mvcc.graceWaitReads(db.frozenE) {
				db.frozenGraced = true
			}
			return db.frozenGraced
		}
		// What came in meanwhile, with the writers stopped. A frozen
		// memtable is installed to make room to rotate; with no View
		// seen, also so that the transaction has one layer less to read.
		if db.frozen != nil && (!views || !db.mt.empty.Load()) {
			switch {
			case graced():
				if err := db.installFrozenHeld(); err != nil {
					release()
					return nil, err
				}
			case db.mt.empty.Load():
				// It stays frozen: a reader is in the way.
			case views:
				// No room to rotate, and a View open: the transaction
				// fails rather than wait for it, as long as it may stay
				// open (GraceYield.tla, TFail; as a Put at the hard cap
				// does).
				release()
				return nil, fmt.Errorf("flexdb: begin write transaction: a frozen memtable waits for an open View: %w", ErrMemoryFull)
			default:
				// No room to rotate, and a reader in the way though no
				// View was seen: one has opened since. Start again, with
				// the writers going.
				release()
				continue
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
			if !views && graced() {
				if err := db.installFrozenHeld(); err != nil {
					release()
					return nil, err
				}
			}
		}
		break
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
// flusher does (chunks under read sweeps). The caller holds flushMu, has
// stopped the writers, and has seen the memtable's grace period ended
// (frozenGraced): with the writers stopped it is not waited for here.
func (db *FlexDB) installFrozenHeld() error {
	L := &db.topMutRW
	fz := db.frozen
	if !db.frozenGraced {
		panicf("flexdb: installFrozenHeld before the frozen memtable's grace period ended")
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
		mark := mt.walMark()
		if err := mt.memWalFD.Sync(); err != nil {
			return fmt.Errorf("flexdb: write transaction commit sync: %w", err)
		}
		mt.walSyncedTo(mark)
		atomic.AddInt64(&tx.db.MemWALFsyncs, 1)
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
		nm = db.newMemtable(old.memWalFD)
	} else {
		nm.memWalFD = old.memWalFD
	}
	nm.walWrote() // another file to nm: nothing is known of it yet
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
	db.spare, db.spareDropE, db.spareFresh = old, db.mvcc.epoch.Load(), false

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
	// flushMu counted as a waiter is, here and below: a flusher that
	// waits out a View before an install lets it go to one, and to no
	// other. And ahead of the waiters, as that flusher takes it.
	L.lockFlushAhead()
	if !db.sharedSyncOK() || db.cfg.PiggybackGC_on_SyncOrFlush {
		L.unlockFlush()
		return false, nil
	}
	// The writes before this call are in the active memtable or the
	// frozen one. Sync returns when they are in neither: by a rotation
	// and the install after it, or flushed where they are by an
	// exclusive holder (a vacuum, makeRoom; TestSyncReturnsAfterFlushInPlace).
	// A memtable is named by its identity and its clearGen: it is used
	// again, emptied, after its install. What is written after this
	// call, and rotated after it, is not waited for: its install may
	// wait for a View that these writes' install did not
	// (TestSyncDoesNotWaitForLaterRotation; ViewGate.tla,
	// SyncReturnsWhenDone). "Nothing frozen" was the test before.
	needRot := !db.mt.empty.Load()
	m0, g0 := db.mt, db.mt.clearGen
	var gz uint64
	fz0 := db.frozen
	if fz0 != nil {
		gz = fz0.clearGen
	}
	L.unlockFlush()
	// With flushMu held: m, as it was filled then, is still a memtable.
	holds := func(m *memtable, g uint64) bool {
		return m != nil && m.clearGen == g && (db.mt == m || db.frozen == m)
	}
	done := func() bool {
		if db.frozen == nil && db.mt.empty.Load() {
			return true // nothing is in a memtable
		}
		return !(needRot && holds(m0, g0)) && !holds(fz0, gz)
	}
	// flushUntil flushes until done.
	flushUntil := func(done func() bool) error {
		for {
			L.lockFlushAhead()
			d := done()
			L.unlockFlush()
			if d {
				return nil
			}
			if testHookSyncBeforeFlush != nil {
				testHookSyncBeforeFlush()
			}
			L.lockFlushAhead()
			if err := db.doFlushHeld(done); err != nil {
				return err
			}
		}
	}
	if err := flushUntil(done); err != nil {
		return true, err
	}
	if em := db.swapToSpare(); em != nil {
		// The empty memtable it rotated out is dropped.
		ge := em.clearGen
		if err := flushUntil(func() bool { return !holds(em, ge) }); err != nil {
			return true, err
		}
	}
	L.lockFlushAhead()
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
