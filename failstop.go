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
// full memtable's). TestCloseAfterFlushPanic.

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
