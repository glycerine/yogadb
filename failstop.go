package yogadb

import (
	"errors"
	"fmt"
)

// Fail-stop. A write to the disk that fails inside the database panics:
// the database cannot say what its files hold any more, and does not go
// on as if it could. What is on the disk at that moment is what a restart
// recovers from.
//
// A caller may recover that panic, to save what it can before it exits,
// and then Close. For that the database, as the panic leaves it:
//
//   - holds no lock (the flush that panicked lets go flushMu, the read
//     stripes and the writers before the panic goes on:
//     dbLocks.releaseFlushAfterPanic), so no call waits for a lock that
//     nobody holds;
//   - writes nothing more: a session's calls are refused with the
//     FailStopError, the flusher does nothing, a call already under way
//     that comes to a flush gets the error or panics with it, and Close
//     closes the files without flushing what a failed flush left half
//     done over an image that a restart can still recover.
//
// It covers a panic in a flush (doFlushHeld: the flusher's, a Sync's, a
// full memtable's; TestCloseAfterFlushPanic), in the begin of a WriteTx
// (beginSharedTx, beginExclusiveTx), and one under the exclusive lock in
// a Sync, a flush, a vacuum, a Delete, DeleteRange, Clear, AllowReads or
// Close: stopOnPanic where a defer lets the lock go, unlockOnPanic where
// none is in place yet (lockMaint and the others that finish the flush
// under way first). TestLockMaintPanicLetsGo, TestCloseAfterExclusivePanic,
// TestExclusiveBeginPanicLetsGo, TestSharedTxBeginPanicLetsGo.
//
// A read that fails panics too, with an iterIOErr, which its caller
// turns into an error (recoverIterIOErr): that stops nothing.

// ErrFailStop is what errors.Is finds in a FailStopError.
var ErrFailStop = errors.New("yogadb: the database has stopped after an internal failure")

// FailStopError is returned by every call on a database that has stopped:
// Cause is the value of the panic that stopped it.
type FailStopError struct {
	Cause any
}

func (e *FailStopError) Error() string {
	return fmt.Sprintf("%v: %v", ErrFailStop, e.Cause)
}

func (e *FailStopError) Unwrap() error { return ErrFailStop }

// stopOnPanic is deferred by what writes under the exclusive lock, after
// the defer that lets the lock go, so that it runs first: a panic stops
// the database before anyone else can take the lock, and goes on.
func (db *FlexDB) stopOnPanic() {
	if r := recover(); r != nil {
		db.failStopUnlessRead(r)
		panic(r)
	}
}

// unlockOnPanic is deferred by a holder of the exclusive lock around
// what it does before its own defer of the unlock is in place (finishing
// the flush under way, first of all): a panic stops the database and
// lets the lock go, and goes on. A panic that left the lock held would
// leave everyone who came after waiting for a lock that nobody holds.
func (db *FlexDB) unlockOnPanic() {
	if r := recover(); r != nil {
		db.failStopUnlessRead(r)
		db.topMutRW.Unlock()
		panic(r)
	}
}

// drainFrozenOrLetGo is mustDrainFrozenXLocked for a caller that has
// just taken the exclusive lock and has not deferred its unlock yet.
func (db *FlexDB) drainFrozenOrLetGo() {
	defer db.unlockOnPanic()
	db.mustDrainFrozenXLocked()
}

// failStopUnlessRead is failStop, but for a read that failed (iterIOErr):
// its caller returns that as an error, and nothing was written.
func (db *FlexDB) failStopUnlessRead(cause any) {
	if _, ok := cause.(iterIOErr); ok {
		return
	}
	db.failStop(cause)
}

// failStop stops the database: cause is the panic under way. The first
// one is kept.
func (db *FlexDB) failStop(cause any) {
	if f, ok := cause.(*FailStopError); ok {
		// A call that found the database stopped already.
		db.failed.CompareAndSwap(nil, f)
		return
	}
	db.failed.CompareAndSwap(nil, &FailStopError{Cause: cause})
}
