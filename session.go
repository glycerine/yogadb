package yogadb

import (
	"errors"
	"fmt"
	"strings"
)

// SessionPerGoro is one goroutine's handle on the database. Every read,
// write, transaction and maintenance call is a method on it. Make one
// with FlexDB.NewSessionPerGoro.
//
// EACH GOROUTINE MUST USE ITS OWN SESSION. Never share a SessionPerGoro
// between goroutines, never hand one to another goroutine, and never use
// two of them in one goroutine to get around the nesting rules. If you
// do, you will get deadlocks: the database learns from the session what
// its goroutine already holds (an open View, an open WriteTx, a running
// Merge callback), and with a borrowed session it cannot know, and will
// wait for you. Set YOGADB_SESSION_DEBUG=1 (or SessionDebug = true) to
// check this at run time.
//
// Inside a transaction, do not wait for another goroutine's database
// call either: that goroutine may be waiting for your transaction to end.
//
// What a session allows while it holds something (SESSIONS.md, 4.1):
//
//   - A View open (View, BeginView): reads, ordered Finds, nested Views,
//     Put, Delete, Merge and Batch.Commit. A call that would wait for
//     the View to close returns ErrNestedTx: Update, BeginUpdate, Sync,
//     CommitGetMetrics, MetricsSinceOpen, CheckIntegrity, DeleteRange,
//     Clear, the vacuums, the snapshot calls, MergeFrom, and a write that
//     needs the whole database (one made while a snapshot is active).
//   - A WriteTx open (Update, BeginUpdate): the session's calls go to the
//     WriteTx, as on a database connection with an open transaction:
//     its reads see the transaction's writes, its writes are part of it.
//     View and BeginView give a read-only face of the WriteTx. Update,
//     BeginUpdate, Batch commits, Sync, the metrics, CheckIntegrity, the
//     vacuums, the snapshot calls and MergeFrom return ErrNestedTx.
//   - Inside a Merge callback: every call returns ErrNestedTx. The
//     callback is a function of the old value.
type SessionPerGoro struct {
	db *FlexDB
	// open counts what the session has open, by kind: Views (any number,
	// nested to any depth, as helper functions open them), a WriteTx,
	// Merge callbacks. In debug mode dbg.ops also keeps them in order,
	// with where each began.
	open [opKinds]int32
	// wtx is the WriteTx this session has open, if any. tx() clears it
	// once it is done.
	wtx    *WriteTx
	closed bool
	// dbg is set when SessionDebug was on at NewSessionPerGoro.
	dbg *sessionDebug
}

// sessOp is a kind of thing a session can have open.
type sessOp uint8

const (
	opView        sessOp = iota + 1 // View
	opBeginView                     // BeginView, until Close
	opFind                          // an ordered Find's internal View
	opTxView                        // a View or BeginView backed by the open WriteTx
	opUpdate                        // Update
	opBeginUpdate                   // BeginUpdate, until Commit or Rollback
	opMerge                         // a Merge callback
	opKinds
)

func (o sessOp) String() string {
	switch o {
	case opView:
		return "View"
	case opBeginView:
		return "BeginView"
	case opFind:
		return "Find"
	case opTxView:
		return "View of the WriteTx"
	case opUpdate:
		return "Update"
	case opBeginUpdate:
		return "BeginUpdate"
	case opMerge:
		return "Merge callback"
	}
	return "?"
}

// pushOp records that op is open.
func (s *SessionPerGoro) pushOp(op sessOp) {
	s.open[op]++
	s.dbg.push(op)
}

// popOp records that op has ended. Entries made by View, Update, Merge
// and an ordered Find end in LIFO order; a BeginView or BeginUpdate ends
// when its handle is closed, which may be out of order.
func (s *SessionPerGoro) popOp(op sessOp) {
	if s.open[op] > 0 {
		s.open[op]--
		s.dbg.pop(op)
	}
}

// holds reports whether the session has anything open.
func (s *SessionPerGoro) holds() bool {
	s.tx()
	return s.open != [opKinds]int32{}
}

// inMerge reports whether a Merge callback of the session is running.
func (s *SessionPerGoro) inMerge() bool { return s.open[opMerge] > 0 }

// viewsOpen is the number of the session's real Views: those in the view
// group, which a View opened now rejoins (SESSIONS.md 4.4).
func (s *SessionPerGoro) viewsOpen() int32 {
	return s.open[opView] + s.open[opBeginView] + s.open[opFind]
}

// ErrNestedTx is returned by a call that would wait for its own
// session's open View, WriteTx or Merge callback, and so for ever. It is
// wrapped with what was called and what was open.
var ErrNestedTx = errors.New("yogadb: call would wait for this session's own open transaction")

// ErrTxClosed is returned by a call on a View (ReadOnlyTx), or a value
// found through one, after the View has ended.
var ErrTxClosed = errors.New("yogadb: transaction is closed")

// ErrClosed is returned by a call on a closed session, or on a session of
// a closed database.
var ErrClosed = errors.New("yogadb: database or session is closed")

// NewSessionPerGoro returns a new session for the calling goroutine. It
// is cheap. Give each goroutine its own (see SessionPerGoro).
func (db *FlexDB) NewSessionPerGoro() *SessionPerGoro {
	s := &SessionPerGoro{db: db}
	if SessionDebug {
		s.dbg = newSessionDebug(s)
	}
	return s
}

// Close ends the session: later calls return ErrClosed. It returns an
// error, and closes nothing, if the session still has a View or a
// WriteTx open. Closing a closed session returns nil.
func (s *SessionPerGoro) Close() error {
	if s.closed {
		return nil
	}
	s.checkOwner()
	if h := s.holding(); h != "" {
		return fmt.Errorf("yogadb: SessionPerGoro.Close with %s still open%s", h, s.openedAt())
	}
	s.closed = true
	s.dbg.unregister()
	return nil
}

// tx is the session's open WriteTx, or nil.
func (s *SessionPerGoro) tx() *WriteTx {
	if s.wtx != nil && s.wtx.done {
		s.wtx = nil
		// Its Views ended with it, closed or not.
		for s.open[opTxView] > 0 {
			s.popOp(opTxView)
		}
		s.popOp(opBeginUpdate)
	}
	return s.wtx
}

// holding names what the session has open, or is "" if nothing: in
// debug mode in order, outermost first ("View > Update > Merge
// callback"), otherwise by kind ("2 View, 1 Merge callback").
func (s *SessionPerGoro) holding() string {
	if !s.holds() {
		return ""
	}
	if s.dbg != nil {
		return s.dbg.chain()
	}
	var b strings.Builder
	for op := sessOp(1); op < opKinds; op++ {
		if n := s.open[op]; n > 0 {
			if b.Len() > 0 {
				b.WriteString(", ")
			}
			fmt.Fprintf(&b, "%d %v", n, op)
		}
	}
	return b.String()
}

// ready returns ErrClosed if the session or its database is closed.
func (s *SessionPerGoro) ready() error {
	s.checkOwner()
	if s.closed || s.db.closedA.Load() {
		return ErrClosed
	}
	if f := s.db.failed.Load(); f != nil {
		return f
	}
	return nil
}

// nested is the ErrNestedTx for op, called while the session holds
// something.
func (s *SessionPerGoro) nested(op string) error {
	if h := s.holding(); h != "" {
		return fmt.Errorf("%w: %s inside %s%s", ErrNestedTx, op, h, s.openedAt())
	}
	return fmt.Errorf("%w: %s inside %s", ErrNestedTx, op, s.dbg.othersHolding())
}

// refuse is for a call that waits for Views or for writers: it returns
// ErrClosed or ErrNestedTx, or nil if the session holds nothing.
func (s *SessionPerGoro) refuse(op string) error {
	if err := s.ready(); err != nil {
		return err
	}
	if s.holds() || s.dbg.othersHolding() != "" {
		return s.nested(op)
	}
	return nil
}

// mayWaitForViews is called where a write decides it needs the whole
// database, just before it waits for every View to close. s may be nil
// (an internal caller, which never holds a View).
func (s *SessionPerGoro) mayWaitForViews(op string) error {
	if s == nil {
		return nil
	}
	if s.holds() || s.dbg.othersHolding() != "" {
		return s.nested(op)
	}
	return nil
}

// inMergeErr returns ErrClosed, or ErrNestedTx inside a Merge callback.
func (s *SessionPerGoro) inMergeErr(op string) error {
	if err := s.ready(); err != nil {
		return err
	}
	if s.inMerge() {
		return s.nested(op)
	}
	return nil
}

// mergeFn wraps a Merge callback so the session knows it is inside one.
func (s *SessionPerGoro) mergeFn(fn func(oldVal []byte, exists bool, oldVtyp uint64) (newVal []byte, write bool, doDelete bool, newVtyp uint64)) func(oldVal []byte, exists bool, oldVtyp uint64) (newVal []byte, write bool, doDelete bool, newVtyp uint64) {
	return func(oldVal []byte, exists bool, oldVtyp uint64) ([]byte, bool, bool, uint64) {
		s.pushOp(opMerge)
		defer s.popOp(opMerge)
		return fn(oldVal, exists, oldVtyp)
	}
}

// Get retrieves the value for key. Returns nil, false if not found.
// Get returns nil, true for a live key with zero value bytes.
// Get is value size agnostic. It returns large and small values
// immediately. This is tested at, for example, gc_test.go
// Test_GC1K_write_1k_keys_with_large_values.
func (s *SessionPerGoro) Get(key string) (value []byte, found bool, vtyp uint64, hlc HLC, err error) {
	if err = s.inMergeErr("Get"); err != nil {
		return
	}
	if tx := s.tx(); tx != nil {
		return tx.Get(key)
	}
	return s.db.get(key)
}

// GetKV is like Get but allows lazy loading of Large values;
// they are not fetched automatically. If the user sees kv.Large() true,
// then db.FetchLarge(kv) will return the large value.
// GetKV is equivalent to db.Find(Exact, key).
func (s *SessionPerGoro) GetKV(key string) (kv *KVcloser, err error) {
	if err = s.inMergeErr("GetKV"); err != nil {
		return
	}
	if tx := s.tx(); tx != nil {
		return tx.GetKV(key)
	}
	return s.db.getKV(key)
}

// Find allows GTE, GT, LTE, LT, and Exact searches.
//
// GTE: find the smallest key greater-than-or-equal to key.
//
// GT: find the smallest key strictly greater-than key.
//
// LTE: find the largest key less-than-or-equal to key.
//
// LT: find the largest key strictly less-than key.
//
// Exact: find a matching key exactly.
//
// If key is the empty string, then GTE and GT return the first key
// in the tree, while LTE and LT return the last key.
//
// Any of the LAZY* set of flag can be bitwise-OR-ed with the smod
// to request that large/small/all values not be returned unless
// and until we decide we want them with an explicit
// FetchLarge() call. For example: Find(Exact|LAZY, "needle")
//
// The returned *KVcloser contains the found key and its value;
// unless laziness was requested.
//
// The returned bool, 'exact', indicates an exact match to the query key.
//
// If the returned kvc *KVcloser is nil, this means that
// the key was not found, or there was an I/O error. The
// caller should always check the returned error (err) first rule out
// I/O error before concluding the key was not found
// from a nil kvc.
//
// A typical call sequence would be:
//
//	kvc, _, err := dbHaystack.Find(Exact, "needle")
//
//	if err != nil {
//	   return err
//	}
//
//	if kvc != nil {
//	  // found exact match! (we know, because Exact was
//	  // requested; if this was a GTE search we would need
//	  // to check the 'exact' bool return to know if we found
//	  // our "needle", or went past it).
//
//	  // Here all value sizes are automatically pulled in, since
//	  // none of the (LAZY_SMALL, LAZY_LARGE, LAZY) smod were requested
//
//	  // For performance, we do not copy kvc.Value for you.
//	  // So you must copy kvc.Value, if you need it later,
//	  // before doing kvc.Close().
//	  processKeyAndValueAtHlcTimestamp(kvc.Key, kvc.Value, kvc.Hlc)
//
//	  kvc.Close() // unpin from internal caches. Allows zero-copy reads.
//	}
//
// Find looks up the first key matching the SearchModifier and returns
// an owned copy of the KV (safe to retain indefinitely). For scanning
// beyond the found key, use Find inside a View or Update transaction.
//
// Warning: if kvc != nil, the user must call Close() on the
// returned kvc *KVcloser when done copying any Value out, or
// else memory and resource leaks will ensue.
//
// The kvc.Close() can be skipped if kvc is nil (key not found).
// However it is always fine to do the Close() even then, as
// kvc.Close() is a no-op if kvc is nil.
func (s *SessionPerGoro) Find(smod SearchModifier, key string) (kvc *KVcloser, exact bool, err error) {
	if err = s.inMergeErr("Find"); err != nil {
		return
	}
	if tx := s.tx(); tx != nil {
		return tx.Find(smod, key)
	}
	return s.db.find(s, smod, key)
}

// FetchLarge retrieves the value bytes for a KV whose value
// is stored in the VLOG (kv.Large() returns true). For inline
// values, it simply returns kv.Value. The returned bytes are
// a fresh copy safe to retain.
func (s *SessionPerGoro) FetchLarge(kv *KV) (val []byte, vtyp uint64, hlc HLC, err error) {
	if err = s.inMergeErr("FetchLarge"); err != nil {
		return
	}
	if tx := s.tx(); tx != nil {
		return tx.FetchLarge(kv)
	}
	return s.db.fetchLarge(kv, true)
}

// LenApprox returns an estimate of the number of live (non-tombstone)
// keys in the database: never below the true count, and over it by at
// most the keys overwritten or deleted since the last flush whose older
// version is below the active memtable (a write does not look below it;
// the flush settles the count). Exact after a flush with no writes since.
// O(1): it reads the counters with no lock, so it never waits for a
// writer. LenExact gives the exact count.
func (s *SessionPerGoro) LenApprox() int64 {
	s.checkOwner()
	if tx := s.tx(); tx != nil {
		return tx.LenApprox()
	}
	return s.db.lenApprox()
}

// LenApproxBigSmall returns LenApprox's estimate partitioned by storage
// location.
// big: keys whose values are stored in the VLOG (> 64 bytes).
// small: keys whose values are stored inline.
// O(1), with no lock.
func (s *SessionPerGoro) LenApproxBigSmall() (big int64, small int64) {
	s.checkOwner()
	if tx := s.tx(); tx != nil {
		return tx.LenApproxBigSmall()
	}
	return s.db.lenApproxBigSmall()
}

// LenExact returns the exact number of live (non-tombstone) keys in the
// database. It stops the writers to read the counters and their pending
// corrections together, so it waits for writes in flight (a large Batch,
// an open WriteTx), and writers wait for it; the corrections may need
// lookups in the lower layer. LenApprox estimates with no wait.
func (s *SessionPerGoro) LenExact() (int64, error) {
	if err := s.inMergeErr("LenExact"); err != nil {
		return 0, err
	}
	if tx := s.tx(); tx != nil {
		return tx.LenExact(), nil
	}
	return s.db.lenExact(), nil
}

// LenBigSmallExact returns LenExact's count partitioned by storage
// location (see LenApproxBigSmall).
func (s *SessionPerGoro) LenBigSmallExact() (big int64, small int64, err error) {
	if err = s.inMergeErr("LenBigSmallExact"); err != nil {
		return
	}
	if tx := s.tx(); tx != nil {
		big, small = tx.LenBigSmallExact()
		return
	}
	big, small = s.db.lenBigSmallExact()
	return
}

// Put writes key -> value. len(value) == 0 is fine, if desired.
// Call Delete instead of Put to delete a key and any associated value.
//
// Values of any size are accepted. Values > vlogInlineThreshold (64 bytes) are
// stored in the VLOG file; smaller values are stored inline in
// the FLEXSPACE.KV.SLOT_BLOCKS file with the keys.
//
// Large values are written exactly once: to the VLOG. The WAL stores only
// the VPtr (16 bytes), not the full value.
//
// Puts are not durably on disk until after the user has also
// completed a db.Sync() call. This allows the user to control
// the rate of fsyncs and trade that against their durability
// requirements.
//
// Put requires AllowReads. Before AllowReads, load data through Batch.Set,
// Batch.SetBytes, and Batch.Delete only.
func (s *SessionPerGoro) Put(key string, value []byte, vtyp uint64) (hlc HLC, err error) {
	if err = s.inMergeErr("Put"); err != nil {
		return
	}
	if tx := s.tx(); tx != nil {
		return tx.Put(key, value, vtyp)
	}
	return s.db.put(s, key, value, vtyp)
}

// Delete removes key from the store. Delete requires AllowReads.
func (s *SessionPerGoro) Delete(key string) error {
	if err := s.inMergeErr("Delete"); err != nil {
		return err
	}
	if tx := s.tx(); tx != nil {
		return tx.Delete(key)
	}
	return s.db.delete(s, key)
}

// Merge performs an atomic read-modify-write on key. fn is always
// called: when the key exists, oldVal is its current value and
// exists=true; when the key is absent or deleted, oldVal=nil and
// exists=false (allowing conditional creation). Return write=false
// to skip the write, or doDelete=true to delete the key.
//
// This mirrors C's flexdb_merge: it looks up the old value across all
// layers (active memtable, inactive memtable, FlexSpace), applies the
// user function, and writes the result atomically.
//
// Q: When should the callback return doWrite=false, doDelete=false?
// A: This means "do nothing." The main scenarios:
//
//  1. Conditional creation: The callback inspects exists and decides
//     not to create the key. E.g., "only increment if the key
//     already exists" - if exists=false, return a bare return (all zeros = no-op).
//
//  2. Conditional update: The callback inspects the old value and
//     decides no change is needed. E.g., "set to X only if current
//     value isn't already X."
//
//  3. Read-only peek: The callback just wants to see the current
//     value (though Get is simpler for that).
//
// Merge requires AllowReads.
func (s *SessionPerGoro) Merge(key string, fn func(oldVal []byte, exists bool, oldVtyp uint64) (newVal []byte, write bool, doDelete bool, newVtyp uint64)) (err error) {
	if err = s.inMergeErr("Merge"); err != nil {
		return
	}
	if tx := s.tx(); tx != nil {
		return tx.Merge(key, fn)
	}
	return s.db.merge(s, key, s.mergeFn(fn))
}

// NewBatch returns an empty new Batch.
//
// Before AllowReads is called, the only supported data-loading operations are:
// create a Batch, call Batch.Set, SetBytes, and/or Delete, and Commit it.
// db.Sync is also allowed. On a newly-created empty database these batches use
// the optimized initial bulk builder. On a database reopened with existing data,
// the pre-AllowReads batch data is kept as a sorted reload run and merged into
// the existing database when AllowReads or Sync is called. The general-purpose
// DB/transaction write APIs require AllowReads first.
func (s *SessionPerGoro) NewBatch() (b *Batch) {
	s.checkOwner()
	b = s.db.newBatch()
	b.ses = s
	return b
}

// View runs fn inside a read-only transaction, a View. The View reads at
// a snapshot taken as it opens: writers, point reads and the flush worker
// go on, and only a maintenance operation (a vacuum, a merge, a snapshot's
// begin or end, CheckIntegrity, Close, and a Sync or WriteTx that needs
// everyone out) waits for it to return.
//
// Inside fn, use ro or the session (s), never another session:
//   - Reads, writes (Put, Delete, Merge, Batch.Commit) and ordered Finds
//     work. A write sees nothing of the View change: ro reads at its
//     snapshot.
//   - Views nest to any depth: a View or BeginView inside fn, as a
//     helper function may open, joins the outer one's group, and opens
//     even while a maintenance call waits for the outer one.
//   - A call that would wait for fn to return (Update, BeginUpdate, Sync,
//     CheckIntegrity, the metrics, DeleteRange, Clear, the vacuums, the
//     snapshot calls, MergeFrom, and a write that needs the whole
//     database, as while a snapshot is active) returns ErrNestedTx.
//   - Do not wait for another goroutine's database call: it may be
//     waiting for this View to close.
//
// Inside an open WriteTx of the session, View gives fn a read-only face
// of that WriteTx: it reads the transaction's writes, takes no lock, and
// ends with it.
//
// Iterators made from ro are closed when fn returns, and ro, and what
// was found through it, return ErrTxClosed after.
func (s *SessionPerGoro) View(fn func(ro *ReadOnlyTx) error) (err error) {
	if err = s.inMergeErr("View"); err != nil {
		return
	}
	if tx := s.tx(); tx != nil {
		ro := tx.backedView()
		ro.managed = true
		s.pushOp(opTxView)
		defer func() {
			ro.done = true
			s.popOp(opTxView)
		}()
		defer recoverIterIOErr(&err)
		return fn(ro)
	}
	rejoin := s.viewsOpen() > 0
	s.pushOp(opView)
	defer s.popOp(opView)
	return s.db.view(s, rejoin, fn)
}

// BeginView opens a View and returns it, as View does for its fn. It is
// open until its Close, which may come after the session's other Views
// close: the session's later Views join its group until then. Close it
// exactly once; a second Close does nothing (in debug mode it panics).
func (s *SessionPerGoro) BeginView() (*ReadOnlyTx, error) {
	if err := s.inMergeErr("BeginView"); err != nil {
		return nil, err
	}
	if tx := s.tx(); tx != nil {
		ro := tx.backedView()
		ro.op = opTxView
		s.pushOp(opTxView)
		return ro, nil
	}
	ro, err := s.db.beginView(s)
	if err != nil {
		return nil, err
	}
	ro.op = opBeginView
	s.pushOp(opBeginView)
	return ro, nil
}

// Update runs fn inside a write transaction, a WriteTx. It commits if fn
// returns nil, and rolls back and returns the error if fn returns one.
// Readers go on during it; other writers wait for it.
//
// Update requires AllowReads. Before AllowReads, data must be loaded with
// Batch.Set, Batch.SetBytes, and Batch.Delete only.
//
// Iterators made from rw are closed when fn returns.
//
// If fn calls Clear(true) or a DeleteRange that returns allGone=true, that
// destructive operation immediately becomes the rollback baseline for the same
// WriteTx. Later writes are allowed and behave like writes in a fresh
// transaction: Commit keeps them, while Rollback discards only those later
// writes.
//
// Inside fn the session's calls go to rw, as on a database connection
// with an open transaction: s.Get reads the transaction's writes, s.Put
// is part of it, and a View is a read-only face of it. Update,
// BeginUpdate, Batch commits, Sync, the metrics, CheckIntegrity, the
// vacuums, the snapshot calls and MergeFrom return ErrNestedTx. Do not
// wait for another goroutine's database call: it may be waiting for this
// transaction to end.
//
// Update inside one of the session's Views, or inside a Merge callback,
// returns ErrNestedTx: it would wait for that View or that key.
func (s *SessionPerGoro) Update(fn func(rw *WriteTx) error) (err error) {
	if err := s.refuse("Update"); err != nil {
		return err
	}
	return s.db.update(func(rw *WriteTx) error {
		rw.ses = s
		s.wtx = rw
		s.pushOp(opUpdate)
		defer func() {
			s.wtx = nil
			s.popOp(opUpdate)
			for s.open[opTxView] > 0 {
				s.popOp(opTxView)
			}
		}()
		return fn(rw)
	})
}

// BeginUpdate begins a WriteTx and returns it, as Update does for its
// fn: the session's calls go to it until its Commit or Rollback, one of
// which must be called.
func (s *SessionPerGoro) BeginUpdate() (*WriteTx, error) {
	if err := s.refuse("BeginUpdate"); err != nil {
		return nil, err
	}
	tx, err := s.db.beginUpdate()
	if err != nil {
		return nil, err
	}
	tx.ses = s
	s.wtx = tx
	s.pushOp(opBeginUpdate)
	return tx, nil
}

// Sync flushes all in-memory data in the active memtable to
// disk in FLEXSPACE.KV128.BLOCKS and fsyncs it.
// Users must call Sync after Puts for them to be durable.
func (s *SessionPerGoro) Sync() (err error) {
	if err := s.refuse("Sync"); err != nil {
		return err
	}
	return s.db.sync()
}

// DeleteRange deletes all keys in the range [begKey, endKey] with
// configurable inclusivity on each bound. An empty begKey means the lower
// bound is open (start at the first key), and an empty endKey means the upper
// bound is open (continue through the last key). Inclusivity is ignored for an
// open bound.
//
// Returns:
//   - n: number of tombstones written (0 when allGone is true)
//   - allGone: true if the entire database was wiped and re-initialized.
//     When true, ALL previously held iterators, cursors, and pointers
//     into the database are invalid and must be re-acquired.
//   - err: non-nil on failure
//
// When includeLarge is false, keys whose values are stored in the VLOG
// (large values, > 64 bytes) are skipped and survive the deletion.
//
// The begInclusive and endInclusive parameters control whether the
// bounds are inclusive or exclusive:
//
//	DeleteRange(true,  a, z, true,  true)   // [a, z] - both inclusive, include large values
//	DeleteRange(true,  a, z, true,  false)  // [a, z) - half-open, include large values
//	DeleteRange(false, a, z, true,  true)   // [a, z] - both inclusive, skip large values
//	DeleteRange(true, "", "", false, false) // all keys, include large values
//
// It takes the database to itself, so inside one of the session's Views
// it returns ErrNestedTx; inside its WriteTx it is part of that. When
// allGone is returned true, all
// previously held iterators, cursors, and references are invalidated.
//
// DeleteRange requires AllowReads.
func (s *SessionPerGoro) DeleteRange(includeLarge bool, begKey, endKey string, begInclusive, endInclusive bool) (n int64, allGone bool, err error) {
	if err = s.inMergeErr("DeleteRange"); err != nil {
		return
	}
	if tx := s.tx(); tx != nil {
		return tx.DeleteRange(includeLarge, begKey, endKey, begInclusive, endInclusive)
	}
	if err = s.refuse("DeleteRange"); err != nil {
		return
	}
	return s.db.deleteRange(includeLarge, begKey, endKey, begInclusive, endInclusive)
}

// Clear deletes all keys in the database.
//
// When includeLarge is true, the entire database is wiped and
// re-initialized (fast path). When false, only keys with inline
// (small) values are deleted; keys with large values stored in the
// VLOG survive.
//
// Returns allGone=true when the database was re-initialized. In that
// case, ALL previously held iterators, cursors, and pointers into the
// database are invalid and must be re-acquired.
//
// It takes the database to itself, so inside one of the session's Views
// it returns ErrNestedTx; inside its WriteTx it is part of that.
//
// Clear requires AllowReads.
func (s *SessionPerGoro) Clear(includeLarge bool) (allGone bool, err error) {
	if err = s.inMergeErr("Clear"); err != nil {
		return
	}
	if tx := s.tx(); tx != nil {
		return tx.Clear(includeLarge)
	}
	if err = s.refuse("Clear"); err != nil {
		return
	}
	return s.db.clear(includeLarge)
}

// VacuumVLOG reclaims dead LARGE.VLOG space by copying live values to a new VLOG
// file and rewriting their VPtrs in FlexSpace. This is an exclusive operation
// that acquires topMutRW.
//
// Crash safety: if the process crashes before the rename completes, the old
// VLOG and old intervals remain intact. The stale VLOG.new file (if present)
// is harmless and will be overwritten on the next vacuum.
//
// VacuumVLOG requires AllowReads.
func (s *SessionPerGoro) VacuumVLOG() (*VacuumVLOGStats, error) {
	if err := s.refuse("VacuumVLOG"); err != nil {
		return nil, err
	}
	return s.db.vacuumVLOG()
}

// VacuumKV reclaims dead FLEXSPACE.KV.SLOT_BLOCKS space by rewriting all live extents
// sequentially to a new file and replacing the old file. This is an exclusive
// operation that acquires topMutRW.
//
// Crash safety: the new file and the new FlexTree replace the old ones
// together. A crash at any point leaves, after recovery, the old file
// under the old tree or the new file under the new tree (flexspace.go,
// recoverVacuumKV).
//
// VacuumKV does a one-time compaction of already-bloated databases. Algorithm:
// 1. Flush memtable, acquire exclusive locks
// 1b. Compact slotted page padding: decode each page, compute tight size,
//
//	Collapse the zero-padding in reverse loff order
//
// 2. Walk FlexTree leaf linked list, read/rewrite all live extents sequentially to a .vacuum file
// 3. Write the marker (.vacuum.ready), checkpoint the new FlexTree
// 4. Close old fd, rename .vacuum -> FLEXSPACE.KV.SLOT_BLOCKS, remove the marker, reopen; rebuild block manager
// 5. Rebuild anchor tree from FlexTree tags (replaces stale anchor loffs)
// 6. Clean up stale .vacuum files on OpenFlexSpaceCoW
//
// See the tests:
// TestFlexDB_VacuumKV_Basic - overwrites 200 keys, vacuums, verifies data integrity across reopen
// TestFlexDB_VacuumKV_WithDeletes - deletes half of 100 keys, vacuums, verifies correct keys survive
// .
func (s *SessionPerGoro) VacuumKV() (*VacuumKVStats, error) {
	if err := s.refuse("VacuumKV"); err != nil {
		return nil, err
	}
	return s.db.vacuumKV()
}

// CheckIntegrity performs a read-only consistency check of the FlexDB.
// It flushes the memtable first, then acquires a read lock on FlexSpace.
//
// Checks performed:
//  1. FlexTree leaf linked list: no cycles, prev/next consistency
//  2. Extent validity: every non-hole extent has poff + len within file bounds
//  3. Extent readability: data at every extent can be read from disk
//  4. Block usage: recomputed from FlexTree matches the block manager's state
//  5. Sparse index: every anchor interval has a matching FlexTree tag
//     and is readable and kv128-decodable
//  6. Sorted keys: keys within each decoded interval are in sorted order
//  7. Anchor coverage: anchor loff+psize spans tile the FlexSpace without gaps/overlaps
//  8. VLOG values: for every KV with a VPtr, read the VLOG entry and verify
//     its hdrCRC, valCRC (stored bytes) and rawCRC (decoded value)
//
// Returns nil if no errors found.
func (s *SessionPerGoro) CheckIntegrity() ([]IntegrityError, error) {
	if err := s.refuse("CheckIntegrity"); err != nil {
		return nil, err
	}
	return s.db.checkIntegrity(), nil
}

// BeginSnapshot returns a caller-owned inventory of files frozen at one durable
// checkpoint. EndSnapshot releases the freeze after the caller has copied them.
func (s *SessionPerGoro) BeginSnapshot() (info Snapshot, err error) {
	if err = s.refuse("BeginSnapshot"); err != nil {
		return
	}
	return s.db.beginDBSnapshot()
}

// EndSnapshot returns the absolute paths of the closed portable WAL segments
// in replay order. The caller owns these files and removes them after transfer.
func (s *SessionPerGoro) EndSnapshot() (absPaths []string, err error) {
	if err = s.refuse("EndSnapshot"); err != nil {
		return
	}
	return s.db.endDBSnapshot()
}

// InjestSnapshotWAL durably applies a complete ordered export to its copied
// BeginSnapshot database. Inputs remain caller-owned and may be removed on return.
func (s *SessionPerGoro) InjestSnapshotWAL(absPaths []string) (err error) {
	if err = s.refuse("InjestSnapshotWAL"); err != nil {
		return
	}
	return s.db.injestSnapshotWAL(absPaths)
}

// MergeFrom merges every raw KV record from src into db. If both databases
// contain the same key, the higher HLC wins; on equal HLC, src wins. Tombstones
// are ordinary timestamped records: a tombstone deletes another record only
// when the tombstone wins the HLC conflict.
func (s *SessionPerGoro) MergeFrom(src *FlexDB) (*MergeStats, error) {
	if err := s.refuse("MergeFrom"); err != nil {
		return nil, err
	}
	return s.db.mergeFrom(src)
}

// MergeFromWithOptions is MergeFrom with explicit conflict-resolution options.
func (s *SessionPerGoro) MergeFromWithOptions(src *FlexDB, opts MergeOptions) (*MergeStats, error) {
	if err := s.refuse("MergeFromWithOptions"); err != nil {
		return nil, err
	}
	return s.db.mergeFromWithOptions(src, opts)
}

// CumulativeMetrics reports file sizes on disk, reflecting the cumulative
// history of all sessions. Each physical metric is the current file size
// (via Stat), so it captures bytes written by previous sessions as well.
// LogicalBytesWritten uses FlexSpace's MaxLoff as an approximation of total
// user payload stored (it includes kv128 encoding overhead of ~10-20 bytes
// per entry; values separated to VLOG are represented by 16-byte VPtrs).
func (s *SessionPerGoro) CumulativeMetrics() (*Metrics, error) {
	if err := s.ready(); err != nil {
		return nil, err
	}
	if s.inMerge() || s.tx() != nil {
		return nil, s.nested("CumulativeMetrics")
	}
	return s.db.cumulativeMetrics(), nil
}

// Metrics returns a snapshot of write-byte counters aggregated from all layers.
func (s *SessionPerGoro) MetricsSinceOpen() (*Metrics, error) {
	if err := s.refuse("MetricsSinceOpen"); err != nil {
		return nil, err
	}
	return s.db.metricsSinceOpen(), nil
}
