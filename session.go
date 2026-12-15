package yogadb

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
type SessionPerGoro struct {
	db *FlexDB
}

// NewSessionPerGoro returns a new session for the calling goroutine. It
// is cheap. Give each goroutine its own (see SessionPerGoro).
func (db *FlexDB) NewSessionPerGoro() *SessionPerGoro {
	return &SessionPerGoro{db: db}
}

// Close ends the session.
func (s *SessionPerGoro) Close() error {
	return nil
}

// Get retrieves the value for key. Returns nil, false if not found.
// Get returns nil, true for a live key with zero value bytes.
// Get is value size agnostic. It returns large and small values
// immediately. This is tested at, for example, gc_test.go
// Test_GC1K_write_1k_keys_with_large_values.
func (s *SessionPerGoro) Get(key string) (value []byte, found bool, vtyp uint64, hlc HLC, err error) {
	return s.db.get(key)
}

// GetKV is like Get but allows lazy loading of Large values;
// they are not fetched automatically. If the user sees kv.Large() true,
// then db.FetchLarge(kv) will return the large value.
// GetKV is equivalent to db.Find(Exact, key).
func (s *SessionPerGoro) GetKV(key string) (kv *KVcloser, err error) {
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
// Goroutine safe. Acquires the read lock internally.
//
// Warning: if kvc != nil, the user must call Close() on the
// returned kvc *KVcloser when done copying any Value out, or
// else memory and resource leaks will ensue.
//
// The kvc.Close() can be skipped if kvc is nil (key not found).
// However it is always fine to do the Close() even then, as
// kvc.Close() is a no-op if kvc is nil.
func (s *SessionPerGoro) Find(smod SearchModifier, key string) (kvc *KVcloser, exact bool, err error) {
	return s.db.find(smod, key)
}

// FetchLarge retrieves the value bytes for a KV whose value
// is stored in the VLOG (kv.Large() returns true). For inline
// values, it simply returns kv.Value. The returned bytes are
// a fresh copy safe to retain.
//
// Goroutine safe. Acquires the read lock internally.
func (s *SessionPerGoro) FetchLarge(kv *KV) (val []byte, vtyp uint64, hlc HLC, err error) {
	return s.db.fetchLarge(kv, true)
}

// LenApprox returns an estimate of the number of live (non-tombstone)
// keys in the database: never below the true count, and over it by at
// most the keys overwritten or deleted since the last flush whose older
// version is below the active memtable (a write does not look below it;
// the flush settles the count). Exact after a flush with no writes since.
// O(1): it reads the counters with no lock, so it never waits for a
// writer. LenExact gives the exact count. Goroutine safe.
func (s *SessionPerGoro) LenApprox() int64 {
	return s.db.lenApprox()
}

// LenApproxBigSmall returns LenApprox's estimate partitioned by storage
// location.
// big: keys whose values are stored in the VLOG (> 64 bytes).
// small: keys whose values are stored inline.
// O(1), with no lock. Goroutine safe.
func (s *SessionPerGoro) LenApproxBigSmall() (big int64, small int64) {
	return s.db.lenApproxBigSmall()
}

// LenExact returns the exact number of live (non-tombstone) keys in the
// database. It stops the writers to read the counters and their pending
// corrections together, so it waits for writes in flight (a large Batch,
// an open WriteTx), and writers wait for it; the corrections may need
// lookups in the lower layer. LenApprox estimates with no wait.
// Goroutine safe.
func (s *SessionPerGoro) LenExact() int64 {
	return s.db.lenExact()
}

// LenBigSmallExact returns LenExact's count partitioned by storage
// location (see LenApproxBigSmall). Goroutine safe.
func (s *SessionPerGoro) LenBigSmallExact() (big int64, small int64) {
	return s.db.lenBigSmallExact()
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
	return s.db.put(key, value, vtyp)
}

// Delete removes key from the store. Delete requires AllowReads.
func (s *SessionPerGoro) Delete(key string) error {
	return s.db.delete(key)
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
	return s.db.merge(key, fn)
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
	return s.db.newBatch()
}

// View runs fn inside a read-only transaction. The read lock
// (topMutRW.RLock()) is held for the duration of fn. The View reads at a
// snapshot: writers, point reads and the flush worker go on, and only a
// maintenance operation waits for it to return.
//
// Do NOT open a View inside fn and wait for it. A maintenance operation
// that asks for the database meanwhile (a vacuum, a merge, a snapshot's
// begin or end, CheckIntegrity, Close, a Sync or WriteTx in a state that
// needs everyone out) waits for the outer View and keeps new Views out
// while it does, the inner one included, which then never opens: fn
// never returns. It is the rule of a sync.RWMutex
// read-locked twice by one goroutine, and for the same reason: readers
// that keep coming must not hold a writer off for ever. An Update inside
// fn is allowed (see Update).
//
// All iterators created within fn via roDB.NewIter() or roDB.FindIt()
// are automatically closed when fn returns.
//
// Do NOT call db.Get inside fn - use roDB methods instead (deadlock).
func (s *SessionPerGoro) View(fn func(ro *ReadOnlyTx) error) (err error) {
	return s.db.view(fn)
}

// BeginView is FlexDB.BeginView.
func (s *SessionPerGoro) BeginView() *ReadOnlyTx {
	return s.db.beginView()
}

// Update runs fn inside an exclusive write transaction. The write lock
// (topMutRW.Lock()) is held for the duration of fn, blocking all other
// readers and writers including the flush worker.
//
// Update requires AllowReads. Before AllowReads, data must be loaded with
// Batch.Set, Batch.SetBytes, and Batch.Delete only.
//
// All iterators created within fn via rwDB.NewIter() or rwDB.FindIt()
// are automatically closed when fn returns.
//
// Before fn runs, existing memtable contents are flushed so rollback can
// discard this transaction's memtable changes. If fn returns nil, Update calls
// Commit. If fn returns an error, Update calls Rollback and returns the error.
// If fn calls Clear(true) or a DeleteRange that returns allGone=true, that
// destructive operation immediately becomes the rollback baseline for the same
// WriteTx. Later writes are allowed and behave like writes in a fresh
// transaction: Commit keeps them, while Rollback discards only those later
// writes.
//
// Do NOT call db.Put/db.Get/db.Delete/db.Sync inside fn - use rw
// methods on the WriteTx instead (to avoid deadlock).
//
// Update inside a View's fn works: with a View open, Update begins by
// rotating the memtable rather than flushing it, which would wait for the
// open Views. If an older memtable is frozen, its install still waiting
// for an open View, and the active one holds writes too, Update fails
// with ErrMemoryFull rather than wait for that View, which may be its
// own (GraceYield.tla); the flusher, waiting for Views, lets it in.
//
// Not so when the transaction needs the database to itself (sharedTxOK
// is false): with Config.AutoVacuumPct set, a snapshot or a restore
// active, or a memtable other than the default. Update then takes the
// exclusive lock, which waits for every open View: called inside a
// View's fn, for that View too, and it never returns
// (formal/tla/ViewGate_Known_txexclusive.cfg).
func (s *SessionPerGoro) Update(fn func(rw *WriteTx) error) (err error) {
	return s.db.update(fn)
}

// BeginUpdate is FlexDB.BeginUpdate.
func (s *SessionPerGoro) BeginUpdate() (*WriteTx, error) {
	return s.db.beginUpdate()
}

// Sync flushes all in-memory data in the active memtable to
// disk in FLEXSPACE.KV128.BLOCKS and fsyncs it.
// Users must call Sync after Puts for them to be durable.
func (s *SessionPerGoro) Sync() (err error) {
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
// Goroutine safe. Concurrent reads and writes are serialized via the
// database write lock. However, when allGone is returned true, all
// previously held iterators, cursors, and references are invalidated.
//
// DeleteRange requires AllowReads.
func (s *SessionPerGoro) DeleteRange(includeLarge bool, begKey, endKey string, begInclusive, endInclusive bool) (n int64, allGone bool, err error) {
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
// Goroutine safe. Acquires the database write lock for the
// duration of the call, serializing against all other operations.
//
// Clear requires AllowReads.
func (s *SessionPerGoro) Clear(includeLarge bool) (allGone bool, err error) {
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
func (s *SessionPerGoro) CheckIntegrity() []IntegrityError {
	return s.db.checkIntegrity()
}

// BeginSnapshot returns a caller-owned inventory of files frozen at one durable
// checkpoint. EndSnapshot releases the freeze after the caller has copied them.
func (s *SessionPerGoro) BeginSnapshot() (info Snapshot, err error) {
	return s.db.beginDBSnapshot()
}

// EndSnapshot returns the absolute paths of the closed portable WAL segments
// in replay order. The caller owns these files and removes them after transfer.
func (s *SessionPerGoro) EndSnapshot() (absPaths []string, err error) {
	return s.db.endDBSnapshot()
}

// InjestSnapshotWAL durably applies a complete ordered export to its copied
// BeginSnapshot database. Inputs remain caller-owned and may be removed on return.
func (s *SessionPerGoro) InjestSnapshotWAL(absPaths []string) (err error) {
	return s.db.injestSnapshotWAL(absPaths)
}

// MergeFrom merges every raw KV record from src into db. If both databases
// contain the same key, the higher HLC wins; on equal HLC, src wins. Tombstones
// are ordinary timestamped records: a tombstone deletes another record only
// when the tombstone wins the HLC conflict.
func (s *SessionPerGoro) MergeFrom(src *FlexDB) (*MergeStats, error) {
	return s.db.mergeFrom(src)
}

// MergeFromWithOptions is MergeFrom with explicit conflict-resolution options.
func (s *SessionPerGoro) MergeFromWithOptions(src *FlexDB, opts MergeOptions) (*MergeStats, error) {
	return s.db.mergeFromWithOptions(src, opts)
}

// CumulativeMetrics reports file sizes on disk, reflecting the cumulative
// history of all sessions. Each physical metric is the current file size
// (via Stat), so it captures bytes written by previous sessions as well.
// LogicalBytesWritten uses FlexSpace's MaxLoff as an approximation of total
// user payload stored (it includes kv128 encoding overhead of ~10-20 bytes
// per entry; values separated to VLOG are represented by 16-byte VPtrs).
func (s *SessionPerGoro) CumulativeMetrics() *Metrics {
	return s.db.cumulativeMetrics()
}

// Metrics returns a snapshot of write-byte counters aggregated from all layers.
func (s *SessionPerGoro) MetricsSinceOpen() *Metrics {
	return s.db.metricsSinceOpen()
}
