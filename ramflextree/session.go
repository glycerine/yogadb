package ramflextree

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
// Get can return nil, true if a nil value was stored with the key.
func (s *SessionPerGoro) Get(key string) (value []byte, found bool, vtyp uint64, err error) {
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
	return s.db.find(smod, key)
}

// FetchLarge retrieves the value bytes for a KV whose value
// is stored in the VLOG (kv.Large() returns true). For inline
// values, it simply returns kv.Value.
// In RAM-only mode, returns kv.Value (no VLOG).
func (s *SessionPerGoro) FetchLarge(kv *KV) (val []byte, vtyp uint64, err error) {
	return s.db.fetchLarge(kv)
}

// Len returns the total number of live (non-tombstone) keys in the database.
// O(1) - reads a pre-maintained counter.
// Goroutine safe.
func (s *SessionPerGoro) Len() int64 {
	return s.db.len()
}

// LenBigSmall returns the live key count partitioned by storage location.
// big: keys whose values are stored in the VLOG (> 64 bytes).
// small: keys whose values are stored inline.
// O(1) - reads pre-maintained counters.
// Goroutine safe.
func (s *SessionPerGoro) LenBigSmall() (big int64, small int64) {
	return s.db.lenBigSmall()
}

// Put writes key -> value. len(value) == 0 is fine, if desired.
// Call Delete instead of Put to delete a key and any associated value.
//
// All values are stored inline in RAM-only mode.
//
// Puts are buffered in the memtable and flushed to the in-memory
// FlexSpace on Sync() or Close().
func (s *SessionPerGoro) Put(key string, value []byte, vtyp uint64) error {
	return s.db.put(key, value, vtyp)
}

// Delete removes key from the store.
func (s *SessionPerGoro) Delete(key string) error {
	return s.db.delete(key)
}

// Merge performs an atomic read-modify-write on key.
func (s *SessionPerGoro) Merge(key string, fn func(oldVal []byte, exists bool, oldVtyp uint64) (newVal []byte, write bool, doDelete bool, newVtyp uint64)) error {
	return s.db.merge(key, fn)
}

// NewBatch returns an empty new Batch.
func (s *SessionPerGoro) NewBatch() (b *Batch) {
	return s.db.newBatch()
}

// View runs fn inside a read-only transaction. The read lock
// (topMutRW.RLock()) is held for the duration of fn, blocking
// writers (including the flush worker) but allowing concurrent readers.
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
// All iterators created within fn via rwDB.NewIter() or rwDB.FindIt()
// are automatically closed when fn returns.
//
// Writes via rwDB.Put/rwDB.Delete are applied immediately to the
// database (no buffering, no Commit needed).
//
// Do NOT call db.Put/db.Get/db.Delete/db.Sync inside fn - use rwDB
// methods instead (deadlock).
func (s *SessionPerGoro) Update(fn func(rw *WriteTx) error) (err error) {
	return s.db.update(fn)
}

// BeginUpdate is FlexDB.BeginUpdate.
func (s *SessionPerGoro) BeginUpdate() *WriteTx {
	return s.db.beginUpdate()
}

// Sync flushes all in-memory data in the active memtable to
// the in-memory FlexSpace.
func (s *SessionPerGoro) Sync() error {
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
	return s.db.clear(includeLarge)
}

// VacuumVLOG is a no-op in RAM-only mode.
func (s *SessionPerGoro) VacuumVLOG() (*VacuumVLOGStats, error) {
	return s.db.vacuumVLOG()
}

// VacuumKV is a no-op in RAM-only mode.
func (s *SessionPerGoro) VacuumKV() (*VacuumKVStats, error) {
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
func (s *SessionPerGoro) CheckIntegrity() []IntegrityError {
	return s.db.checkIntegrity()
}

// CumulativeMetrics reports cumulative write metrics.
// In RAM-only mode, this is equivalent to SessionMetrics.
func (s *SessionPerGoro) CumulativeMetrics() *Metrics {
	return s.db.cumulativeMetrics()
}

// MetricsSinceOpen returns a snapshot of write-byte counters aggregated from all layers.
func (s *SessionPerGoro) MetricsSinceOpen() *Metrics {
	return s.db.metricsSinceOpen()
}
