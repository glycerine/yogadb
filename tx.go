package yogadb

import (
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"
)

// ReadOnlyDB provides read-only access to the database within a View
// transaction. Methods must not be used after the callback returns.
// ReadOnlyDB is implemented by ReadOnlyTx.
//
// To avoid indirect call overhead, this interface is
// not actually used in the View API.
// It is nice for documention purposes though; to get an
// overview of the available methods.
type ReadOnlyDB interface {
	Get(key string) ([]byte, bool, uint64, HLC, error)
	GetKV(key string) (kv *KVcloser, err error)
	Find(smod SearchModifier, key string) (kvc *KVcloser, exact bool, err error)
	FindIt(smod SearchModifier, key string) (kvc *KVcloser, exact bool, err error, it *Iter)
	FetchLarge(kv *KV) (val []byte, vtyp uint64, hlc HLC, err error)
	NewIter() *Iter
	Ascend(pivot string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool)
	Descend(pivot string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool)
	AscendRange(greaterOrEqual, lessThan string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool)
	DescendRange(lessOrEqual, greaterThan string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool)
	LenApprox() int64
	LenApproxBigSmall() (big, small int64)
	LenExact() int64
	LenBigSmallExact() (big, small int64)
}

// WritableDB extends ReadOnlyDB with mutation methods. Passed to
// Update transaction callbacks. Writes are applied immediately
// to the database (no buffering). Since there is only ever
// a single writer at a time, and no concurrent readers, there
// is no point in waiting to apply each action, and "reading
// your own writes" is often desired/expected/required.
// WritableDB is implemented by WriteTx.
//
// WriteTx writes are bracketed in FLEXDB.MEMWAL by lazy BEGIN/COMMIT records
// for crash recovery: recovery replays all records in a committed group, and
// discards a group whose COMMIT was not present. Writes are applied
// immediately in memory so readers inside the transaction see their own
// writes, but rollbackable writes become durable only after Commit returns.
//
// To avoid indirect call overhead, this interface is
// not actually used in the Update API.
// It is nice for documention purposes though; to get an
// overview of the available methods.
type WritableDB interface {
	ReadOnlyDB
	Put(key string, value []byte, vtyp uint64) (HLC, error)
	Delete(key string) error
	DeleteRange(includeLarge bool, begKey, endKey string, begInclusive, endInclusive bool) (n int64, allGone bool, err error)
	Clear(includeLarge bool) (allGone bool, err error)
	Merge(key string, fn func(oldVal []byte, exists bool, oldVtyp uint64) (newVal []byte, write bool, doDelete bool, newVtyp uint64)) error
	Commit() error
	Rollback() error
}

// txBase tracks iterators created within a transaction and auto-closes
// them when the transaction ends.
type txBase struct {
	db    *FlexDB
	iters []*Iter
	// done is set when the transaction ends: a WriteTx's Commit or
	// Rollback, a ReadOnlyTx's Close or the end of its View.
	done bool
	// ses is the session the transaction belongs to (nil for an
	// internal caller). Its iterators and KVclosers carry it too.
	ses *SessionPerGoro
	// S is the snapshot the transaction reads at: a ReadOnlyTx's, taken
	// when it began; hlcLatest for a WriteTx, which excludes every other
	// writer and sees its own writes.
	S HLC
	// mem, for a ReadOnlyTx, is the memtables it loaded after taking S.
	mem *memView
	// iters0 backs iters for a transaction's first iterator, so the
	// common one-iterator transaction appends without an allocation.
	iters0 [1]*Iter
}

func (tx *txBase) newIter(x bool) *Iter {
	it := &Iter{db: tx.db, x: x, S: tx.S, mem: tx.mem, ses: tx.ses}
	if tx.iters == nil {
		tx.iters = tx.iters0[:0]
	}
	it.lease = tx.mem != nil
	it.fc.lf = it.lease
	tx.iters = append(tx.iters, it)
	return it
}

func (tx *txBase) closeAll() {
	for _, it := range tx.iters {
		if !it.closed {
			it.releaseIterState()
			it.valid = false
			it.closed = true
		}
	}
	tx.iters = tx.iters[:0]
}

// findZeroCopy is findBuildKVZeroCopy for a transaction's Find with
// LAZY_SMALL. That lookup reads the writer's sparse index and the writer's
// working copy of an interval's rows, which the flusher changes under the
// read sweep. A WriteTx keeps the flusher out. A View that reads with no
// lock (as its iterators do: newIter's lease) does not, so it takes a read
// stripe for the lookup, as its iterator does to load an interval
// (lfRows). With none, an install that put a key into the interval between
// the search and the read of the row gave Find a neighbour's value and HLC
// under its own key (TestViewFindLazySmallDuringInstall). The row it finds
// is the one the iterator found: nothing is installed over a key that an
// open View can still read (G2).
func (tx *txBase) findZeroCopy(key string) (*KVcloser, error) {
	db := tx.db
	L := &db.topMutRW
	if tx.mem == nil {
		return db.findBuildKVZeroCopy(key)
	}
	db.stripeReads.Add(1)
	s := L.lockRead()
	defer L.unlockRead(s)
	return db.findBuildKVZeroCopy(key)
}

// txFind implements Find for both WriteTx and ReadOnlyTx. The caller is a
// WriteTx, or a View, which reads at a snapshot with no lock (tx.mem
// set).
func txFind(tx *txBase, smod SearchModifier, key string, x bool) (kvc *KVcloser, exact bool, err error) {
	it := tx.newIter(x)
	lazyLarge := (smod&LAZY_LARGE != 0)
	lazySmall := (smod&LAZY_SMALL != 0)
	skipValues := (smod&SKIP_VALUES != 0)
	if lazyLarge || skipValues {
		it.lazyLarge = true
		smod &^= LAZY_LARGE
	}
	if skipValues {
		it.skipValues = true
		smod &^= SKIP_VALUES
	}
	smod &^= LAZY_SMALL

	var found bool
	found, exact = findSeekIter(it, smod, key)
	if found {
		zc := findBuildKV(it)
		resultKey := strings.Clone(zc.Key)
		vtyp := zc.Vtyp()
		valueFromCache := it.valueNeedsCopy

		it.Close()

		if skipValues {
			kvc = &KVcloser{KV: KV{Key: resultKey, Hlc: zc.Hlc}, db: tx.db, Vtyp: vtyp, lockHeld: true, x: x, owner: tx}
			return
		}

		// LAZY_SMALL path: try zero-copy via cache pinning.
		if lazySmall && valueFromCache && !zc.HasVPtr() && len(zc.Value) > 0 {
			kvc, err = tx.findZeroCopy(resultKey)
			if err != nil {
				return
			}
			if kvc != nil {
				kvc.Key = resultKey
				kvc.Vtyp = vtyp
				kvc.lockHeld = true
				kvc.owner = tx
				kvc.x = x
				return
			}
		}

		// Standard path: copy inline value.
		owned := KV{Vptr: zc.Vptr, Hlc: zc.Hlc}
		owned.Key = resultKey
		if !zc.HasVPtr() && len(zc.Value) > 0 {
			owned.Value = append([]byte{}, zc.Value...)
		}
		kvc = &KVcloser{KV: owned, db: tx.db, Vtyp: vtyp, lockHeld: true, x: x, owner: tx}

		// Auto-fetch large value unless LAZY_LARGE was requested.
		if !lazyLarge && kvc.HasVPtr() {
			val, _, _, fetchErr := tx.db.resolveVPtr(kvc.KV, x)
			if fetchErr != nil {
				kvc = nil
				err = fetchErr
			} else {
				kvc.Value = val
			}
		}
		return
	}
	it.Close()
	return
}

// txFindIt implements FindIt for both WriteTx and ReadOnlyTx.
// Returns a *KVcloser for the initial result (independent of the iterator)
// and an iterator positioned at the result for continued scanning.
// Callers as for txFind.
func txFindIt(tx *txBase, smod SearchModifier, key string, x bool) (kvc *KVcloser, exact bool, err error, it *Iter) {
	it = tx.newIter(x)
	lazyLarge := (smod&LAZY_LARGE != 0)
	lazySmall := (smod&LAZY_SMALL != 0)
	skipValues := (smod&SKIP_VALUES != 0)
	if lazyLarge || skipValues {
		it.lazyLarge = true
		smod &^= LAZY_LARGE
	}
	if skipValues {
		it.skipValues = true
		smod &^= SKIP_VALUES
	}
	smod &^= LAZY_SMALL

	var found bool
	found, exact = findSeekIter(it, smod, key)
	if !found {
		return
	}
	zc := findBuildKV(it)
	resultKey := strings.Clone(zc.Key)
	vtyp := zc.Vtyp()
	valueFromCache := it.valueNeedsCopy

	if skipValues {
		kvc = &KVcloser{KV: KV{Key: resultKey, Hlc: zc.Hlc}, db: tx.db, Vtyp: vtyp, lockHeld: true, x: x, owner: tx}
		return
	}

	// LAZY_SMALL path: try zero-copy via cache pinning.
	if lazySmall && valueFromCache && !zc.HasVPtr() && len(zc.Value) > 0 {
		kvc, err = tx.findZeroCopy(resultKey)
		if err != nil {
			return
		}
		if kvc != nil {
			kvc.Key = resultKey
			kvc.Vtyp = vtyp
			kvc.lockHeld = true
			kvc.owner = tx
			kvc.x = x
			return
		}
	}

	// Standard path: copy inline value.
	owned := KV{Vptr: zc.Vptr, Hlc: zc.Hlc}
	owned.Key = resultKey
	if !zc.HasVPtr() && len(zc.Value) > 0 {
		owned.Value = append([]byte{}, zc.Value...)
	}
	kvc = &KVcloser{KV: owned, db: tx.db, Vtyp: vtyp, lockHeld: true, x: x, owner: tx}

	// Auto-fetch large value unless LAZY_LARGE was requested.
	if !lazyLarge && kvc.HasVPtr() {
		val, _, _, fetchErr := tx.db.resolveVPtr(kvc.KV, x)
		if fetchErr != nil {
			kvc = nil
			err = fetchErr
		} else {
			kvc.Value = val
		}
	}
	return
}

// ========== WriteTx (implements WritableDB) ==========

// WriteTx extends ReadTx with mutation methods. Passed to Update transaction
// callbacks. Writes are applied immediately to the active memtable so reads in
// the transaction see their own writes. Commit persists those writes; Rollback
// discards them from the memtable and MEMWAL.
type WriteTx struct {
	txBase
	snapshotBaseline snapshotRoot
	walTxnBegun      bool
	managedByUpdate  bool
	// x: the transaction has the database to itself. shared: it runs
	// with readers going on (writetx_shared.go), and x is false.
	x              bool
	shared         bool
	beginLiveKeys  int64
	beginBigKeys   int64
	beginSmallKeys int64
	beginAutoDel   int64
	beginAutoVLOG  int64
}

var _ WritableDB = (*WriteTx)(nil)

var ErrWriteTxClosed = errors.New("yogadb: write transaction already committed or rolled back")

func (tx *WriteTx) checkOpen() error {
	if tx.done {
		return ErrWriteTxClosed
	}
	return nil
}

// usable is checkOpen for the public methods: in debug mode it checks the
// calling goroutine, and inside a Merge callback of the transaction's
// session it refuses: the callback holds the merged key (ErrNestedTx).
func (tx *WriteTx) usable() error {
	if s := tx.ses; s != nil {
		s.checkOwner()
		if err := tx.checkOpen(); err != nil {
			return err
		}
		if s.inMerge() {
			return s.nested("a WriteTx call")
		}
	}
	return tx.checkOpen()
}

// backedView returns a read-only face of the WriteTx, for a View opened
// by its session while it is open (SESSIONS.md 4.3). It reads through
// the WriteTx, sees its writes, and takes no lock of its own: a real View
// here would wait at the turnstile behind a maintenance call that waits
// for this WriteTx's flushMu (D-2). It ends with the WriteTx.
func (tx *WriteTx) backedView() *ReadOnlyTx {
	ro := &ReadOnlyTx{txBase: txBase{db: tx.db, ses: tx.ses}, w: tx}
	return ro
}

func (tx *WriteTx) ensureWalTxn() error {
	if err := tx.checkOpen(); err != nil {
		return err
	}
	if tx.db.snap != nil {
		tx.walTxnBegun = true
		return nil
	}
	if !tx.walTxnBegun {
		if err := tx.db.mt.logAppendWalRecordType(MEMWAL_BEGIN_TXN); err != nil {
			return err
		}
		tx.walTxnBegun = true
	}
	return nil
}

func (tx *WriteTx) commitWalTxn() error {
	if err := tx.checkOpen(); err != nil {
		return err
	}
	if tx.db.snap != nil {
		if tx.walTxnBegun {
			if err := tx.db.commitSnapshotGroup(false); err != nil {
				return err
			}
			tx.walTxnBegun = false
		}
		return nil
	}
	if tx.walTxnBegun {
		if err := tx.db.mt.logAppendWalRecordType(MEMWAL_COMMIT_TXN); err != nil {
			return err
		}
		tx.walTxnBegun = false
	}
	return nil
}

func (tx *WriteTx) finish() {
	tx.done = true
	tx.closeAll()
	if !tx.managedByUpdate {
		tx.release()
	}
}

// release lets go of what the transaction holds.
func (tx *WriteTx) release() {
	if tx.shared {
		tx.endSharedTx()
		return
	}
	tx.db.topMutRW.Unlock()
}

// Rollback discards all writes made in this WriteTx. It is safe to defer:
// if Commit already won, Rollback is a no-op.
func (tx *WriteTx) Rollback() error {
	if tx.done {
		return nil
	}
	err := tx.rollbackOpen()
	tx.finish()
	return err
}

func (tx *WriteTx) rollbackOpen() error {
	if tx.shared {
		return tx.rollbackShared()
	}
	const x = true
	db := tx.db
	if db.snap != nil {
		db.restoreSnapshotRoot(tx.snapshotBaseline)
		atomic.StoreInt64(&db.autoVacuumDeletedBytes, tx.beginAutoDel)
		atomic.StoreInt64(&db.autoVacuumVLOGDeletedBytes, tx.beginAutoVLOG)
		tx.walTxnBegun = false
		db.flushSeq++
		return nil
	}
	if db.restoreID != "" {
		return nil
	}
	db.mt.clearData(x)
	db.liveKeys.Store(tx.beginLiveKeys)
	db.liveBigKeys.Store(tx.beginBigKeys)
	db.liveSmallKeys.Store(tx.beginSmallKeys)
	atomic.StoreInt64(&db.autoVacuumDeletedBytes, tx.beginAutoDel)
	atomic.StoreInt64(&db.autoVacuumVLOGDeletedBytes, tx.beginAutoVLOG)
	tx.walTxnBegun = false
	db.flushSeq++

	ts := uint64(time.Now().UnixNano())
	if err := db.mt.logRestartSyncWithVersion(ts, db.ff.tree.PersistentVersion); err != nil {
		return fmt.Errorf("flexdb: rollback restart memwal: %w", err)
	}
	return nil
}

func (tx *WriteTx) resetRollbackBaseline() {
	if tx.db.snap != nil {
		tx.snapshotBaseline = tx.db.snapshotSavepoint()
	}
	tx.beginLiveKeys = tx.db.liveKeys.Load()
	tx.beginBigKeys = tx.db.liveBigKeys.Load()
	tx.beginSmallKeys = tx.db.liveSmallKeys.Load()
	tx.beginAutoDel = atomic.LoadInt64(&tx.db.autoVacuumDeletedBytes)
	tx.beginAutoVLOG = atomic.LoadInt64(&tx.db.autoVacuumVLOGDeletedBytes)
}

// Get retrieves the value for key. Returns (nil, false, nil) if not found
// or deleted. The returned []byte is a copy, safe to retain.
func (tx *WriteTx) Get(key string) (value []byte, found bool, vtyp uint64, hlc HLC, err error) {
	x := tx.x
	if err := tx.usable(); err != nil {
		return nil, false, 0, 0, err
	}
	tx.db.requireReadsAllowed()
	return tx.db.someLockHeldGet(key, x)
}

// GetKV is equivalent to tx.Find(Exact, key).
func (tx *WriteTx) GetKV(key string) (kv *KVcloser, err error) {
	if err := tx.usable(); err != nil {
		return nil, err
	}
	tx.db.requireReadsAllowed()
	kv, _, err = tx.Find(Exact, key)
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
// Puts are not durably committed until Commit returns successfully.
func (tx *WriteTx) Put(key string, value []byte, vtyp uint64) (HLC, error) {
	if err := tx.usable(); err != nil {
		return 0, err
	}
	return tx.db.writeLockHeldPutWithHook(tx.ensureWalTxn, key, value, vtyp, false)
}

// Delete removes key from the store.
func (tx *WriteTx) Delete(key string) error {
	if err := tx.usable(); err != nil {
		return err
	}
	_, err := tx.db.writeLockHeldPutWithHook(tx.ensureWalTxn, key, nil, 0, true)
	return err
}

// Commit durably commits this WriteTx. It is terminal: if Rollback already won,
// Commit is a no-op.
func (tx *WriteTx) Commit() (err error) {
	if tx.done {
		return nil
	}
	defer func() {
		tx.done = true
		tx.closeAll()
		if tx.managedByUpdate {
			return
		}
		if tx.shared {
			tx.endSharedTx()
			return
		}
		autoVacuumHandoff := false
		if err == nil {
			autoVacuumHandoff = tx.db.maybeStartAutoVacuumXLocked()
		}
		if !autoVacuumHandoff {
			tx.db.topMutRW.Unlock()
		}
	}()
	if tx.shared {
		if err := tx.commitShared(); err != nil {
			return errors.Join(err, tx.rollbackOpen())
		}
		return nil
	}
	if err := tx.commitWalTxn(); err != nil {
		return errors.Join(err, tx.rollbackOpen())
	}
	if err := tx.db.writeLockHeldSync(); err != nil {
		if tx.db.snap != nil && tx.db.snapshotFault == nil {
			return errors.Join(err, tx.rollbackOpen())
		}
		return err
	}
	return nil
}

// Find seeks to a key relative to the given key per smod (Exact, GTE, GT, LTE, LT)
// and returns a KVcloser. Getting back a nil *KVcloser means not found.
// The returned bool 'exact' is true when the
// returned key equals the query. The smod supports bitwise OR-ing
// with the LAZY_SMALL, LAZY_LARGE, and LAZY flags to control
// value flow. e.g. LAZY allows near-zero-copy full-table key-only scans.
//
// Warning: the user must call Close() on the kvc *KVcloser when done copying any
// value out, or else memory and resource leaks will ensue.
func (tx *WriteTx) Find(smod SearchModifier, key string) (kvc *KVcloser, exact bool, err error) {
	x := tx.x
	if err := tx.usable(); err != nil {
		return nil, false, err
	}
	tx.db.requireReadsAllowed()
	kvc, exact, err = txFind(&tx.txBase, smod, key, x)
	return
}

// FindIt is like Find but also returns an iterator positioned at the result.
// The returned kvc *KVcloser is independent of the iterator - the user must
// call kvc.Close() when done with the initial result, and use the iterator
// for continued scanning. The iterator is auto-closed when the transaction ends.
func (tx *WriteTx) FindIt(smod SearchModifier, key string) (kvc *KVcloser, exact bool, err error, it *Iter) {
	x := tx.x
	if err := tx.usable(); err != nil {
		return nil, false, err, nil
	}
	tx.db.requireReadsAllowed()
	kvc, exact, err, it = txFindIt(&tx.txBase, smod, key, x)
	return
}

// FetchLarge retrieves the full value for a KV. For VLOG-stored
// values it reads from disk; for inline values it returns kv.Value directly.
func (tx *WriteTx) FetchLarge(kv *KV) (val []byte, vtyp uint64, hlc HLC, err error) {
	x := tx.x
	if err := tx.usable(); err != nil {
		return nil, 0, 0, err
	}
	tx.db.requireReadsAllowed()
	return tx.db.lockHeldFetchLarge(kv, x)
}

// NewIter returns a new iterator over the database. It is
// automatically closed when the transaction ends. It is
// legal to Close it sooner if you want to release resources
// early.
func (tx *WriteTx) NewIter() *Iter {
	if err := tx.usable(); err != nil {
		panic(err)
	}
	tx.db.requireReadsAllowed()
	x := tx.x
	return tx.newIter(x)
}

// LenApprox returns an estimate of the number of live keys in the
// database, the transaction's writes included, as FlexDB.LenApprox does:
// never below the true count.
func (tx *WriteTx) LenApprox() int64 {
	if err := tx.usable(); err != nil {
		panic(err)
	}
	tx.db.requireReadsAllowed()
	live, _, _ := tx.db.liveEstimate()
	return live
}

// LenExact returns the exact number of live keys, the transaction's
// writes included.
func (tx *WriteTx) LenExact() int64 {
	if err := tx.usable(); err != nil {
		panic(err)
	}
	tx.db.requireReadsAllowed()
	live, _, _ := tx.db.liveCounts()
	return live
}

// LenApproxBigSmall returns LenApprox's estimate partitioned by storage
// (VLOG vs inline).
func (tx *WriteTx) LenApproxBigSmall() (big, small int64) {
	if err := tx.usable(); err != nil {
		panic(err)
	}
	tx.db.requireReadsAllowed()
	_, big, small = tx.db.liveEstimate()
	return
}

// LenBigSmallExact returns LenExact's count partitioned by storage.
func (tx *WriteTx) LenBigSmallExact() (big, small int64) {
	if err := tx.usable(); err != nil {
		panic(err)
	}
	tx.db.requireReadsAllowed()
	_, big, small = tx.db.liveCounts()
	return
}

// DeleteRange deletes keys in the range [begKey, endKey] with configurable
// inclusivity. Empty bounds are open: empty begKey starts at the first key,
// and empty endKey continues through the last key. When includeLarge is false,
// VLOG-stored keys are skipped.
// If allGone is true, the fast delete-all path reinitialized the database
// immediately and cannot be rolled back; previously obtained iterators and KV
// references are invalidated.
//
// Transactional caveat: when allGone is true inside a WriteTx, DeleteRange
// immediately applies this destructive operation and makes the resulting
// database state the new rollback baseline for the same WriteTx. Later writes
// in the transaction are allowed and behave as if a fresh WriteTx had just
// started: Commit keeps them, while Rollback discards only those later writes.
// The allGone delete itself is not rolled back.
func (tx *WriteTx) DeleteRange(includeLarge bool, begKey, endKey string, begInclusive, endInclusive bool) (n int64, allGone bool, err error) {
	if err := tx.usable(); err != nil {
		return 0, false, err
	}
	n, allGone, err = tx.db.writeLockHeldDeleteRangeWithHook(tx.ensureWalTxn, includeLarge, begKey, endKey, begInclusive, endInclusive)
	if allGone && err == nil {
		tx.walTxnBegun = false
		tx.resetRollbackBaseline()
	}
	return
}

// Clear deletes all keys. When includeLarge is false, only inline-value
// keys are deleted; VLOG-stored keys survive. When allGone is true,
// the database was reinitialized and all previously obtained iterators
// and KV references are invalidated. The fast allGone path rewrites database
// files immediately and cannot be rolled back; Rollback can only discard later
// writes in the same WriteTx.
//
// Transactional caveat: when allGone is true inside a WriteTx, Clear
// immediately applies this destructive operation and makes the resulting
// database state the new rollback baseline for the same WriteTx. Later writes
// in the transaction are allowed and behave as if a fresh WriteTx had just
// started: Commit keeps them, while Rollback discards only those later writes.
// The allGone clear itself is not rolled back.
func (tx *WriteTx) Clear(includeLarge bool) (allGone bool, err error) {
	if err := tx.usable(); err != nil {
		return false, err
	}
	allGone, err = tx.db.writeLockHeldClearWithHook(tx.ensureWalTxn, includeLarge)
	if allGone && err == nil {
		tx.walTxnBegun = false
		tx.resetRollbackBaseline()
	}
	return
}

// Merge performs an atomic read-modify-write on key. The callback
// function is always called: when the key exists,
// oldVal is its current value and exists=true;
// when the key is absent or deleted, oldVal=nil and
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
// .
func (tx *WriteTx) Merge(key string, callback func(oldVal []byte, exists bool, oldVtyp uint64) (newVal []byte, write bool, doDelete bool, newVtype uint64)) error {
	if err := tx.usable(); err != nil {
		return err
	}
	if tx.ses != nil {
		callback = tx.ses.mergeFn(callback)
	}
	return tx.db.writeLockHeldMergeWithHook(tx.ensureWalTxn, key, callback)
}

// Ascend iterates keys >= pivot in ascending order until callback returns false.
// Use pivot="" to start from the first key.
func (tx *WriteTx) Ascend(pivot string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool) {
	if err := tx.usable(); err != nil {
		panic(err)
	}
	tx.db.requireReadsAllowed()
	x := tx.x
	it := tx.newIter(x)
	defer it.Close()
	it.Seek(pivot)
	for it.Valid() {
		if !callback(it.Key(), it.iterResolvedValue(), it.Vtyp(), it.Hlc()) {
			return
		}
		it.Next()
	}
}

// Descend iterates keys <= pivot in descending order until callback returns false.
// Use pivot="" to start from the last key.
func (tx *WriteTx) Descend(pivot string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool) {
	if err := tx.usable(); err != nil {
		panic(err)
	}
	tx.db.requireReadsAllowed()
	x := tx.x
	it := tx.newIter(x)
	defer it.Close()

	if pivot == "" {
		it.SeekLast()
	} else {
		it.seekLE(pivot, false)
	}
	for it.Valid() {
		if !callback(it.Key(), it.iterResolvedValue(), it.Vtyp(), it.Hlc()) {
			return
		}
		it.Prev()
	}
}

// AscendRange iterates keys in [greaterOrEqual, lessThan) in ascending order.
// Use "" for either bound to leave it open.
func (tx *WriteTx) AscendRange(greaterOrEqual, lessThan string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool) {
	if err := tx.usable(); err != nil {
		panic(err)
	}
	tx.db.requireReadsAllowed()
	x := tx.x
	it := tx.newIter(x)
	defer it.Close()
	it.Seek(greaterOrEqual)
	for it.Valid() {
		if lessThan != "" && it.Key() >= lessThan {
			return
		}
		if !callback(it.Key(), it.iterResolvedValue(), it.Vtyp(), it.Hlc()) {
			return
		}
		it.Next()
	}
}

// DescendRange iterates keys in (greaterThan, lessOrEqual] in descending order.
// Use "" for either bound to leave it open.
func (tx *WriteTx) DescendRange(lessOrEqual, greaterThan string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool) {
	if err := tx.usable(); err != nil {
		panic(err)
	}
	tx.db.requireReadsAllowed()
	x := tx.x
	it := tx.newIter(x)
	defer it.Close()

	if lessOrEqual == "" {
		it.SeekLast()
	} else {
		it.seekLE(lessOrEqual, false)
	}
	for it.Valid() {
		if greaterThan != "" && it.Key() <= greaterThan {
			return
		}
		if !callback(it.Key(), it.iterResolvedValue(), it.Vtyp(), it.Hlc()) {
			return
		}
		it.Prev()
	}
}

// ====================== ReadOnlyTx (implements ReadOnlyDB) ======================

var _ ReadOnlyDB = (*ReadOnlyTx)(nil)

// ReadOnlyTx provides read-only access to the database within a View
// transaction. Methods must not be used after the callback returns.
type ReadOnlyTx struct {
	txBase
	// op is the session's stack entry for a BeginView (opBeginView, or
	// opTxView backed by a WriteTx), which Close removes; 0 for others.
	op sessOp
	// managed: the View's own transaction, ended by View, not by Close.
	managed bool
	// w is set for a View backed by a WriteTx: one opened by a session
	// that has the WriteTx open. It reads through w (SESSIONS.md 4.3).
	w *WriteTx
	// The registration of the View's snapshot (beginSnapshot).
	regStripe uint32
	regEpoch  uint64
	// memv is what mem points to: in the transaction, so a View costs
	// one allocation fewer.
	memv memView
}

// beginReadOnlyTx starts a View's transaction: the caller has entered the
// view group. Its snapshot is taken now.
func (db *FlexDB) beginReadOnlyTx() *ReadOnlyTx {
	tx := &ReadOnlyTx{txBase: txBase{db: db}}
	// Counted before it reads anything of the lower layer: an install,
	// which runs with every read stripe held, then sees it.
	db.openViews.Add(1)
	tx.S, tx.regStripe, tx.regEpoch = db.beginSnapshot()
	// R1: the memtables are loaded after the snapshot is taken, in one
	// step: the set a rotation or drop publishes (rVer in
	// formal/lean/NewLocking/MVCC.lean, as getFast), with no read stripe.
	ms := db.mset.Load()
	tx.memv = memView{a: ms.mt, f: ms.frozen}
	tx.mem = &tx.memv
	return tx
}

// open checks that the View is still open, and returns the WriteTx it
// is backed by, if any. A View that has ended returns ErrTxClosed: it
// read outside its snapshot, and raced the reuse of the memtables it
// had loaded (D-31).
func (roTx *ReadOnlyTx) open() (*WriteTx, error) {
	roTx.ses.checkOwner()
	if roTx.done || (roTx.w != nil && roTx.w.done) {
		return nil, ErrTxClosed
	}
	return roTx.w, nil
}

// mustOpen is open for the methods with no error result: they panic.
func (roTx *ReadOnlyTx) mustOpen() *WriteTx {
	w, err := roTx.open()
	if err != nil {
		panic(err)
	}
	return w
}

// end closes the transaction's iterators and ends its registration; the
// caller then leaves the view group.
func (roTx *ReadOnlyTx) end() {
	roTx.done = true
	roTx.closeAll()
	roTx.db.endSnapshot(roTx.regStripe, roTx.regEpoch)
	roTx.db.openViews.Add(-1)
}

// Get retrieves the value for key. Returns (nil, false, nil) if not found
// or deleted. The returned []byte is a copy, safe to retain.
func (roTx *ReadOnlyTx) Get(key string) (value []byte, found bool, vtyp uint64, hlc HLC, err error) {
	if w, err := roTx.open(); err != nil {
		return nil, false, 0, 0, err
	} else if w != nil {
		return w.Get(key)
	}
	return roTx.db.getAtSnapshot(*roTx.mem, key, roTx.S)
}

// GetKV is equivalent to roTx.Find(Exact, key).
func (roTx *ReadOnlyTx) GetKV(key string) (kv *KVcloser, err error) {
	if _, err = roTx.open(); err != nil {
		return nil, err
	}
	kv, _, err = roTx.Find(Exact, key)
	return
}

// Find seeks to a key relative to the given key per smod (Exact, GTE, GT, LTE, LT)
// and returns a KVcloser. nil KVcloser means not found. exact is true when the
// returned key equals the query. Supports LAZY_SMALL, LAZY_LARGE, and LAZY flags.
func (roTx *ReadOnlyTx) Find(smod SearchModifier, key string) (kvc *KVcloser, exact bool, err error) {
	if w, err := roTx.open(); err != nil {
		return nil, false, err
	} else if w != nil {
		return w.Find(smod, key)
	}
	const x = false
	kvc, exact, err = txFind(&roTx.txBase, smod, key, x)
	return
}

// FindIt is like Find but also returns an iterator positioned at the result.
// The returned KVcloser is independent of the iterator - the user must
// call kvc.Close() when done with the initial result, and use the iterator
// for continued scanning. The iterator is auto-closed when the transaction ends.
func (roTx *ReadOnlyTx) FindIt(smod SearchModifier, key string) (kvc *KVcloser, exact bool, err error, it *Iter) {
	if w, err := roTx.open(); err != nil {
		return nil, false, err, nil
	} else if w != nil {
		return w.FindIt(smod, key)
	}
	const x = false
	kvc, exact, err, it = txFindIt(&roTx.txBase, smod, key, x)
	return
}

// FetchLarge retrieves the full value for a KV. For VLOG-stored
// values it reads from disk; for inline values it returns kv.Value directly.
func (roTx *ReadOnlyTx) FetchLarge(kv *KV) (val []byte, vtyp uint64, hlc HLC, err error) {
	if w, err := roTx.open(); err != nil {
		return nil, 0, 0, err
	} else if w != nil {
		return w.FetchLarge(kv)
	}
	const x = false
	if kv == nil {
		return nil, 0, 0, fmt.Errorf("flexdb: FetchLarge called with nil KV")
	}
	// The View holds no read stripe: the vtyp is looked up as its Get
	// reads, at its snapshot (getAtSnapshot).
	val, vtyp, hlc, err = roTx.db.resolveVPtr(*kv, x)
	if err != nil || !kv.HasVPtr() || len(kv.Value) == 8 {
		return
	}
	if vt, ok := roTx.db.lookupLargeVtypAt(*roTx.mem, roTx.S, *kv); ok {
		vtyp = vt
	}
	return
}

// NewIter returns a new iterator over the database. It is
// automatically closed when the transaction ends. It is
// legal to Close it sooner if you want to release resources
// early.
func (roTx *ReadOnlyTx) NewIter() *Iter {
	if w := roTx.mustOpen(); w != nil {
		return w.NewIter()
	}
	const x = false
	return roTx.newIter(x)
}

// LenApprox returns an estimate of the number of live keys in the
// database, as FlexDB.LenApprox does: now, not at the View's snapshot,
// never below the true count, and with no lock, so it never waits for a
// writer. See also LenApproxBigSmall to get the count partitioned by
// the size class (small inline, large in the VLOG).
func (roTx *ReadOnlyTx) LenApprox() int64 {
	if w := roTx.mustOpen(); w != nil {
		return w.LenApprox()
	}
	live, _, _ := roTx.db.liveEstimate()
	return live
}

// LenExact returns the exact number of live keys now (not at the View's
// snapshot). It stops the writers for the count, so it waits for writes
// in flight, an open WriteTx included.
func (roTx *ReadOnlyTx) LenExact() int64 {
	if w := roTx.mustOpen(); w != nil {
		return w.LenExact()
	}
	live, _, _ := roTx.liveCounts()
	return live
}

// LenBigSmallExact returns LenExact's count partitioned by size class.
func (roTx *ReadOnlyTx) LenBigSmallExact() (big, small int64) {
	if w := roTx.mustOpen(); w != nil {
		return w.LenBigSmallExact()
	}
	_, big, small = roTx.liveCounts()
	return
}

// liveCounts counts as it is now, not at the View's snapshot: the
// counters are kept by the writers and the flusher, which it stops for the
// count (MVCC.md, section 11): the writers as the flusher does (not
// through the turnstile, which maintenance may hold while it waits for
// this View), and the flusher's installs with a read stripe.
func (roTx *ReadOnlyTx) liveCounts() (live, big, small int64) {
	l := &roTx.db.topMutRW
	l.flusherStopWriters()
	defer l.flusherResumeWriters()
	i := l.lockRead()
	defer l.unlockRead(i)
	return roTx.db.liveCounts()
}

// LenBigSmall returns live key counts partitioned by size
// class. The returned count big counts the keys in VLOG,
// while small gives the number of keys with inline values.
// See also Len to get the total directly.
func (roTx *ReadOnlyTx) LenApproxBigSmall() (big, small int64) {
	if w := roTx.mustOpen(); w != nil {
		return w.LenApproxBigSmall()
	}
	_, big, small = roTx.db.liveEstimate()
	return
}

// Ascend iterates keys >= pivot in ascending order until callback returns false.
// Use pivot="" to start from the first key.
func (roTx *ReadOnlyTx) Ascend(pivot string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool) {
	if w := roTx.mustOpen(); w != nil {
		w.Ascend(pivot, callback)
		return
	}
	const x = false
	it := roTx.newIter(x)
	defer it.Close()
	it.Seek(pivot)
	for it.Valid() {
		if !callback(it.Key(), it.iterResolvedValue(), it.Vtyp(), it.Hlc()) {
			return
		}
		it.Next()
	}
}

// Descend iterates keys <= pivot in descending order until callback returns false.
// Use pivot="" to start from the last key.
func (roTx *ReadOnlyTx) Descend(pivot string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool) {
	if w := roTx.mustOpen(); w != nil {
		w.Descend(pivot, callback)
		return
	}
	const x = false
	it := roTx.newIter(x)
	defer it.Close()
	if pivot == "" {
		it.SeekLast()
	} else {
		it.seekLE(pivot, false)
	}
	for it.Valid() {
		if !callback(it.Key(), it.iterResolvedValue(), it.Vtyp(), it.Hlc()) {
			return
		}
		it.Prev()
	}
}

// AscendRange iterates keys in [greaterOrEqual, lessThan) in ascending order.
// Use "" for either bound to leave it open.
func (roTx *ReadOnlyTx) AscendRange(greaterOrEqual, lessThan string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool) {
	if w := roTx.mustOpen(); w != nil {
		w.AscendRange(greaterOrEqual, lessThan, callback)
		return
	}
	const x = false
	it := roTx.newIter(x)
	defer it.Close()
	it.Seek(greaterOrEqual)
	for it.Valid() {
		if lessThan != "" && it.Key() >= lessThan {
			return
		}
		if !callback(it.Key(), it.iterResolvedValue(), it.Vtyp(), it.Hlc()) {
			return
		}
		it.Next()
	}
}

// DescendRange iterates keys in (greaterThan, lessOrEqual] in descending order.
// Use "" for either bound to leave it open.
func (roTx *ReadOnlyTx) DescendRange(lessOrEqual, greaterThan string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool) {
	if w := roTx.mustOpen(); w != nil {
		w.DescendRange(lessOrEqual, greaterThan, callback)
		return
	}
	const x = false
	it := roTx.newIter(x)
	defer it.Close()

	if lessOrEqual == "" {
		it.SeekLast()
	} else {
		it.seekLE(lessOrEqual, false)
	}
	for it.Valid() {
		if greaterThan != "" && it.Key() <= greaterThan {
			return
		}
		if !callback(it.Key(), it.iterResolvedValue(), it.Vtyp(), it.Hlc()) {
			return
		}
		it.Prev()
	}
}

// ====================== FlexDB.Update / FlexDB.View ======================

// update is the body of SessionPerGoro.Update.
func (db *FlexDB) update(fn func(rw *WriteTx) error) (err error) {
	db.requireReadsAllowed()
	if tx, err := db.beginSharedTx(true); err != nil {
		return err
	} else if tx != nil {
		return db.updateShared(tx, fn)
	}
	db.lockSnapshotWriter()
	tx, err := db.beginExclusiveTx(true)
	if err != nil {
		db.topMutRW.Unlock()
		return err
	}
	autoVacuumHandoff := false
	defer func() {
		defer func() {
			if !autoVacuumHandoff {
				db.topMutRW.Unlock()
			}
		}()
		defer tx.closeAll()

		if r := recover(); r != nil {
			rollbackErr := tx.Rollback()
			if ioe, ok := r.(iterIOErr); ok {
				err = errors.Join(ioe.err, rollbackErr)
			} else {
				panic(r)
			}
			return
		}
		if tx.done {
			if err == nil {
				autoVacuumHandoff = db.maybeStartAutoVacuumXLocked()
			}
			return
		}
		if err != nil {
			err = errors.Join(err, tx.Rollback())
			return
		}
		err = tx.Commit()
		if err == nil {
			autoVacuumHandoff = db.maybeStartAutoVacuumXLocked()
		}
	}()
	return fn(tx)
}

// updateShared is Update for a transaction that runs with readers going on.
func (db *FlexDB) updateShared(tx *WriteTx, fn func(rw *WriteTx) error) (err error) {
	defer func() {
		defer tx.endSharedTx()
		defer tx.closeAll()
		if r := recover(); r != nil {
			rollbackErr := tx.Rollback()
			if ioe, ok := r.(iterIOErr); ok {
				err = errors.Join(ioe.err, rollbackErr)
			} else {
				panic(r)
			}
			return
		}
		if tx.done {
			return
		}
		if err != nil {
			err = errors.Join(err, tx.Rollback())
			return
		}
		err = tx.Commit()
	}()
	return fn(tx)
}

// beginExclusiveTx begins a WriteTx for a caller that has just taken the
// exclusive lock, which it keeps: the flush under way is finished and
// the memtable synced first. If one of them panics (a write to the disk
// that failed), the database stops and the lock is let go before the
// panic goes on: no defer of the caller's is in place yet.
func (db *FlexDB) beginExclusiveTx(managedByUpdate bool) (*WriteTx, error) {
	defer db.unlockOnPanic()
	db.mustDrainFrozenXLocked()
	return db.beginWriteTxLocked(managedByUpdate)
}

func (db *FlexDB) beginWriteTxLocked(managedByUpdate bool) (*WriteTx, error) {
	if err := db.writeLockHeldSync(); err != nil {
		return nil, fmt.Errorf("flexdb: begin write transaction sync: %w", err)
	}
	tx := &WriteTx{
		txBase:          txBase{db: db, S: hlcLatest},
		x:               true,
		managedByUpdate: managedByUpdate,
		beginLiveKeys:   db.liveKeys.Load(),
		beginBigKeys:    db.liveBigKeys.Load(),
		beginSmallKeys:  db.liveSmallKeys.Load(),
		beginAutoDel:    atomic.LoadInt64(&db.autoVacuumDeletedBytes),
		beginAutoVLOG:   atomic.LoadInt64(&db.autoVacuumVLOGDeletedBytes),
	}
	if db.snap != nil {
		tx.snapshotBaseline = db.snapshotSavepoint()
	}
	return tx, nil
}

// view is the body of SessionPerGoro.View.
// rejoin is set when the session has a View open already.
func (db *FlexDB) view(s *SessionPerGoro, rejoin bool, fn func(ro *ReadOnlyTx) error) (err error) {
	db.requireReadsAllowed()
	db.lockViewFor(rejoin)
	tx := db.beginReadOnlyTx()
	tx.ses = s
	tx.managed = true
	defer func() {
		tx.end()
		db.topMutRW.RUnlock()
	}()
	defer recoverIterIOErr(&err)
	if db.snapshotFault != nil {
		return db.snapshotFault
	}
	return fn(tx)
}

// beginUpdate is the body of SessionPerGoro.BeginUpdate.
func (db *FlexDB) beginUpdate() (*WriteTx, error) {
	db.requireReadsAllowed()
	if tx, err := db.beginSharedTx(false); err != nil || tx != nil {
		return tx, err
	}
	db.lockSnapshotWriter()
	tx, err := db.beginExclusiveTx(false)
	if err != nil {
		db.topMutRW.Unlock()
		return nil, err
	}
	return tx, nil
}

// lockViewFor joins the view group: by the turnstile, or, for a session
// that has a View open already, by rejoinView.
func (db *FlexDB) lockViewFor(rejoin bool) {
	if rejoin {
		db.topMutRW.rejoinView()
	} else {
		db.topMutRW.RLock()
	}
}

// beginView is the body of SessionPerGoro.BeginView. s is the session
// it is for, or nil for an internal caller.
func (db *FlexDB) beginView(s *SessionPerGoro) (*ReadOnlyTx, error) {
	db.requireReadsAllowed()
	db.lockViewFor(s != nil && s.viewsOpen() > 0)
	if err := db.snapshotFault; err != nil {
		db.topMutRW.RUnlock()
		return nil, err
	}
	tx := db.beginReadOnlyTx()
	tx.ses = s
	return tx, nil
}

// Close ends the View. Closing it again does nothing: it was not
// idempotent, and a second Close drove the reader count of its epoch
// below zero, after which grace periods could end under live readers
// (D-28). A View backed by a WriteTx (see SessionPerGoro.BeginView)
// holds nothing of its own.
func (rtx *ReadOnlyTx) Close() {
	rtx.ses.checkOwner()
	if rtx.managed {
		return // View ends it
	}
	if rtx.done {
		if rtx.ses != nil {
			rtx.ses.dbg.doubleClose("ReadOnlyTx.Close")
		}
		return
	}
	if rtx.w != nil {
		rtx.done = true
		// After the WriteTx ended, its session already let its Views go.
		if s := rtx.ses; s != nil && rtx.op != 0 && !rtx.w.done {
			s.popOp(rtx.op)
		}
		return
	}
	rtx.end()
	rtx.db.topMutRW.RUnlock()
	if s := rtx.ses; s != nil && rtx.op != 0 {
		s.popOp(rtx.op)
	}
}
