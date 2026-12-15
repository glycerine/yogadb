package ramflextree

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
// What a session allows while it holds something (yogadb's SESSIONS.md,
// 4.1). The rules are yogadb's, so that code moves between the two
// unchanged, with one exception, marked (*):
//
//   - A View open (View, BeginView): reads, ordered Finds, nested Views.
//     A call that would wait for the View to close returns ErrNestedTx:
//     Update, BeginUpdate, Sync, CommitGetMetrics, MetricsSinceOpen,
//     CheckIntegrity, DeleteRange, Clear and the vacuums, and also (*)
//     Put, Delete, Merge and Batch.Commit. A View holds topMutRW.RLock,
//     and every ramflextree write takes topMutRW.Lock, so a write inside
//     a View would wait for it for ever. (yogadb, whose Views read a
//     snapshot with no lock, runs these writes; in yogadb they get
//     ErrNestedTx only while a snapshot or restore is active.)
//   - A WriteTx open (Update, BeginUpdate): the session's calls go to the
//     WriteTx, as on a database connection with an open transaction:
//     its reads see the transaction's writes, its writes are part of it.
//     View and BeginView give a read-only face of the WriteTx. Update,
//     BeginUpdate, Batch commits, Sync, the metrics, CheckIntegrity and
//     the vacuums return ErrNestedTx.
//   - Inside a Merge callback: every call returns ErrNestedTx. The
//     callback is a function of the old value.
type SessionPerGoro struct {
	db *FlexDB
	// open counts what the session has open, by kind: Views (any number,
	// nested to any depth, as helper functions open them), a WriteTx,
	// Merge callbacks. In debug mode dbg.ops also keeps them in order,
	// with where each began. While viewsOpen() is above zero the session
	// holds one topMutRW.RLock for all its Views (viewPush), and its
	// reads take no lock of their own.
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
	opFind                          // a Find's read lock, while it runs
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
// and Find end in LIFO order; a BeginView or BeginUpdate ends when its
// handle is closed, which may be out of order.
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

// viewsOpen is the number of the session's real Views: those that hold
// the session's topMutRW.RLock (View, BeginView, and a Find under way).
func (s *SessionPerGoro) viewsOpen() int32 {
	return s.open[opView] + s.open[opBeginView] + s.open[opFind]
}

// viewPush opens one of the session's real Views (op is opView,
// opBeginView or opFind): the first takes topMutRW.RLock, which the
// session holds until its last View ends, in whatever order they end. A
// nested View must not read-lock again: Go's RWMutex makes a second
// RLock wait behind any writer queued since the first, and that writer
// waits for the first: a deadlock.
func (s *SessionPerGoro) viewPush(op sessOp) {
	if s.viewsOpen() == 0 {
		s.db.topMutRW.RLock()
	}
	s.pushOp(op)
}

// viewPop ends one of the session's real Views; the last releases the
// read lock.
func (s *SessionPerGoro) viewPop(op sessOp) {
	if s.open[op] == 0 {
		return
	}
	s.popOp(op)
	if s.viewsOpen() == 0 {
		s.db.topMutRW.RUnlock()
	}
}

// lockHeld reports whether the calling goroutine holds topMutRW through
// this session, outside a WriteTx: the read lock of its Views, or the
// write lock of a Merge whose callback is running. Its reads then take
// no lock of their own. s may be nil.
func (s *SessionPerGoro) lockHeld() bool {
	return s != nil && (s.viewsOpen() > 0 || s.inMerge())
}

// ErrNestedTx is returned by a call that would wait for its own
// session's open View, WriteTx or Merge callback, and so for ever. It is
// wrapped with what was called and what was open.
var ErrNestedTx = errors.New("ramflextree: call would wait for this session's own open transaction")

// ErrTxClosed is returned by a call on a View (ReadOnlyTx) after the
// View has ended.
var ErrTxClosed = errors.New("ramflextree: transaction is closed")

// ErrClosed is returned by a call on a closed session, or on a session of
// a closed database.
var ErrClosed = errors.New("ramflextree: database or session is closed")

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
		return fmt.Errorf("ramflextree: SessionPerGoro.Close with %s still open%s", h, s.openedAt())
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

// mayWaitForViews is called by a write just before it takes
// topMutRW.Lock, which waits for every View to close. s may be nil (an
// internal caller, which never holds a View).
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
// The returned hlc is the HLC stamped on the key's current version.
func (s *SessionPerGoro) Get(key string) (value []byte, found bool, vtyp uint64, hlc HLC, err error) {
	if err = s.inMergeErr("Get"); err != nil {
		return
	}
	if tx := s.tx(); tx != nil {
		return tx.Get(key)
	}
	return s.db.get(s, key)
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
	return s.db.getKV(s, key)
}

// Find allows GTE, GT, LTE, LT, and Exact searches.
//
// The returned *KVcloser contains the found key and its value.
//
// The returned bool, 'exact', indicates an exact match to the query key.
//
// If the returned kvc *KVcloser is nil, this means that
// the key was not found, or there was an I/O error.
//
// Warning: if kvc != nil, the user must call Close() on the
// returned kvc *KVcloser when done copying any Value out, or
// else memory and resource leaks will ensue.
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
// values, it simply returns kv.Value.
// In RAM-only mode, returns kv.Value (no VLOG), its vtyp and kv.Hlc.
func (s *SessionPerGoro) FetchLarge(kv *KV) (val []byte, vtyp uint64, hlc HLC, err error) {
	if err = s.inMergeErr("FetchLarge"); err != nil {
		return
	}
	if tx := s.tx(); tx != nil {
		return tx.FetchLarge(kv)
	}
	return s.db.fetchLarge(kv)
}

// LenApprox returns the number of live (non-tombstone) keys in the
// database. In yogadb it is an estimate (never below the true count);
// in RAM-only mode the counters are always exact, so LenApprox equals
// LenExact. O(1) - reads a pre-maintained counter. Goroutine safe.
func (s *SessionPerGoro) LenApprox() int64 {
	s.checkOwner()
	if tx := s.tx(); tx != nil {
		return tx.LenApprox()
	}
	return s.db.lenExact(s)
}

// LenApproxBigSmall returns LenApprox's count partitioned by storage
// location.
// big: keys whose values are stored in the VLOG (none in RAM-only mode).
// small: keys whose values are stored inline.
// O(1). Goroutine safe.
func (s *SessionPerGoro) LenApproxBigSmall() (big int64, small int64) {
	s.checkOwner()
	if tx := s.tx(); tx != nil {
		return tx.LenApproxBigSmall()
	}
	return s.db.lenBigSmallExact(s)
}

// LenExact returns the exact number of live (non-tombstone) keys in the
// database. O(1) - reads a pre-maintained counter. Goroutine safe.
func (s *SessionPerGoro) LenExact() (int64, error) {
	if err := s.inMergeErr("LenExact"); err != nil {
		return 0, err
	}
	if tx := s.tx(); tx != nil {
		return tx.LenExact(), nil
	}
	return s.db.lenExact(s), nil
}

// LenBigSmallExact returns LenExact's count partitioned by storage
// location (see LenApproxBigSmall). Goroutine safe.
func (s *SessionPerGoro) LenBigSmallExact() (big int64, small int64, err error) {
	if err = s.inMergeErr("LenBigSmallExact"); err != nil {
		return
	}
	if tx := s.tx(); tx != nil {
		big, small = tx.LenBigSmallExact()
		return
	}
	big, small = s.db.lenBigSmallExact(s)
	return
}

// Put writes key -> value. len(value) == 0 is fine, if desired.
// Call Delete instead of Put to delete a key and any associated value.
//
// All values are stored inline in RAM-only mode.
//
// Puts are buffered in the memtable and flushed to the in-memory
// FlexSpace on Sync() or Close().
//
// Put returns the HLC stamped on the write.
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

// Delete removes key from the store.
func (s *SessionPerGoro) Delete(key string) error {
	if err := s.inMergeErr("Delete"); err != nil {
		return err
	}
	if tx := s.tx(); tx != nil {
		return tx.Delete(key)
	}
	return s.db.delete(s, key)
}

// Merge performs an atomic read-modify-write on key.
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
func (s *SessionPerGoro) NewBatch() (b *Batch) {
	s.checkOwner()
	b = s.db.newBatch()
	b.ses = s
	return b
}

// View runs fn inside a read-only transaction. The read lock
// (topMutRW.RLock()) is held for the duration of fn, blocking
// writers (including the flush worker) but allowing concurrent readers.
//
// All iterators created within fn via roDB.NewIter() or roDB.FindIt()
// are automatically closed when fn returns.
//
// Inside fn the session's reads, Finds and nested Views work, sharing
// the View's read lock; its writes and the calls that wait for Views
// return ErrNestedTx (see SessionPerGoro). Another session's calls on
// this goroutine are not checked (unless SessionDebug), and may deadlock.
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
	s.db.requireReadsAllowed()
	s.viewPush(opView)
	defer s.viewPop(opView)
	return s.db.view(s, fn)
}

// BeginView begins a read-only transaction, as View does, and returns
// it: the caller must end it with Close. Inside the session's WriteTx it
// returns a read-only face of the WriteTx, which ends with it.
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
	return s.db.beginView(s)
}

// Update runs fn inside an exclusive write transaction. The write lock
// (topMutRW.Lock()) is held for the duration of fn, blocking all other
// readers and writers including the flush worker.
//
// All iterators created within fn via rwDB.NewIter() or rwDB.FindIt()
// are automatically closed when fn returns.
//
// Writes via rw.Put/rw.Delete are applied immediately to the
// database, so reads in fn see them. If fn returns nil, Update calls
// Commit. If fn returns an error, Update calls Rollback, which undoes
// every write fn made, and returns the error (joined with any error
// from the rollback). If fn panics, Update rolls back too; a panic
// from an iterator I/O error is returned as an error, and any other
// panic is re-raised after the rollback. fn may call rw.Commit or
// rw.Rollback itself; Update then leaves the outcome alone.
//
// Inside fn the session's reads and writes go to rw, and its Views are
// a read-only face of rw; Sync, Batch commits and the other calls that
// wait for writers return ErrNestedTx (see SessionPerGoro).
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

// BeginUpdate begins a write transaction, as Update does, and returns
// it: the caller must end it with Commit or Rollback, which releases
// the write lock. A deferred Rollback after Commit is a no-op.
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
// the in-memory FlexSpace.
func (s *SessionPerGoro) Sync() (err error) {
	if err := s.refuse("Sync"); err != nil {
		return err
	}
	return s.db.sync()
}

// DeleteRange deletes all keys in the range [begKey, endKey] with
// configurable inclusivity on each bound.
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
// (small) values are deleted; keys with large values survive.
//
// Returns allGone=true when the database was re-initialized.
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

// VacuumVLOG is a no-op in RAM-only mode. As in yogadb, it returns
// ErrNestedTx while the session holds anything.
func (s *SessionPerGoro) VacuumVLOG() (*VacuumVLOGStats, error) {
	if err := s.refuse("VacuumVLOG"); err != nil {
		return nil, err
	}
	return s.db.vacuumVLOG()
}

// VacuumKV is a no-op in RAM-only mode. As in yogadb, it returns
// ErrNestedTx while the session holds anything.
func (s *SessionPerGoro) VacuumKV() (*VacuumKVStats, error) {
	if err := s.refuse("VacuumKV"); err != nil {
		return nil, err
	}
	return s.db.vacuumKV()
}

// CheckIntegrity performs a read-only consistency check of the in-memory FlexDB.
// It flushes the memtable first, then checks:
//  1. FlexTree leaf linked list: no cycles, prev/next consistency
//  2. Extent validity
//  3. Sparse index: every anchor interval is readable and decodable
//  4. Sorted keys: keys within each decoded interval are in sorted order
//  5. Anchor coverage: anchor loff+psize spans tile the FlexSpace without gaps/overlaps
//
// Returns nil if no errors found.
func (s *SessionPerGoro) CheckIntegrity() ([]IntegrityError, error) {
	if err := s.refuse("CheckIntegrity"); err != nil {
		return nil, err
	}
	return s.db.checkIntegrity(), nil
}

// CumulativeMetrics reports cumulative write metrics.
// In RAM-only mode, this is equivalent to SessionMetrics.
func (s *SessionPerGoro) CumulativeMetrics() (*Metrics, error) {
	if err := s.ready(); err != nil {
		return nil, err
	}
	if s.inMerge() || s.tx() != nil {
		return nil, s.nested("CumulativeMetrics")
	}
	return s.db.cumulativeMetrics(s), nil
}

// MetricsSinceOpen returns a snapshot of write-byte counters aggregated from all layers.
func (s *SessionPerGoro) MetricsSinceOpen() (*Metrics, error) {
	if err := s.refuse("MetricsSinceOpen"); err != nil {
		return nil, err
	}
	return s.db.metricsSinceOpen(), nil
}
