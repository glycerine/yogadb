package ramflextree

import (
	"errors"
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
// The WriteTx keeps an undo log: the first write to each key in the
// transaction records the key's prior version (or its absence).
// Commit keeps the writes; Rollback restores every recorded key to its
// prior version, original HLC included.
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
	// internal caller). Its iterators carry it too.
	ses *SessionPerGoro
}

func (tx *txBase) newIter() *Iter {
	it := &Iter{db: tx.db, ses: tx.ses}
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

// txFind implements Find for both WriteTx and ReadOnlyTx.
// Caller must hold topMutRW (read or write lock).
func txFind(tx *txBase, smod SearchModifier, key string) (kvc *KVcloser, exact bool, err error) {
	it := tx.newIter()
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
		resultKey := zc.Key
		vtyp := zc.Vtyp()
		valueFromCache := it.valueNeedsCopy

		it.Close()

		if skipValues {
			kvc = &KVcloser{KV: KV{Key: resultKey, Hlc: zc.Hlc}, db: tx.db, Vtyp: vtyp}
			return
		}

		// LAZY_SMALL path: try zero-copy via cache pinning.
		if lazySmall && valueFromCache && !zc.HasVPtr() && len(zc.Value) > 0 {
			kvc, err = tx.db.findBuildKVZeroCopy(resultKey)
			if err != nil {
				return
			}
			if kvc != nil {
				return
			}
		}

		// Standard path: copy inline value.
		owned := KV{Vptr: zc.Vptr, Hlc: zc.Hlc}
		owned.Key = resultKey
		if !zc.HasVPtr() && len(zc.Value) > 0 {
			owned.Value = append([]byte{}, zc.Value...)
		}
		kvc = &KVcloser{KV: owned, db: tx.db, Vtyp: vtyp}

		// Auto-fetch large value unless LAZY_LARGE was requested.
		if !lazyLarge && kvc.HasVPtr() {
			val, _, fetchErr := tx.db.resolveVPtr(kvc.KV)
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
// Caller must hold topMutRW (read or write lock).
func txFindIt(tx *txBase, smod SearchModifier, key string) (kvc *KVcloser, exact bool, err error, it *Iter) {
	it = tx.newIter()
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
	resultKey := zc.Key
	vtyp := zc.Vtyp()
	valueFromCache := it.valueNeedsCopy

	if skipValues {
		kvc = &KVcloser{KV: KV{Key: resultKey, Hlc: zc.Hlc}, db: tx.db, Vtyp: vtyp}
		return
	}

	// LAZY_SMALL path: try zero-copy via cache pinning.
	if lazySmall && valueFromCache && !zc.HasVPtr() && len(zc.Value) > 0 {
		kvc, err = tx.db.findBuildKVZeroCopy(resultKey)
		if err != nil {
			return
		}
		if kvc != nil {
			return
		}
	}

	// Standard path: copy inline value.
	owned := KV{Vptr: zc.Vptr, Hlc: zc.Hlc}
	owned.Key = resultKey
	if !zc.HasVPtr() && len(zc.Value) > 0 {
		owned.Value = append([]byte{}, zc.Value...)
	}
	kvc = &KVcloser{KV: owned, db: tx.db, Vtyp: vtyp}

	// Auto-fetch large value unless LAZY_LARGE was requested.
	if !lazyLarge && kvc.HasVPtr() {
		val, _, fetchErr := tx.db.resolveVPtr(kvc.KV)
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

// WriteTx extends ReadTx with mutation methods. Passed to Update
// transaction callbacks. Writes are applied immediately so reads in the
// transaction see their own writes. Commit keeps those writes; Rollback
// undoes them: the WriteTx keeps an undo log holding, for each key the
// transaction writes, the key's version from before its first write
// in the transaction (or that it was absent), and Rollback puts those
// versions back, with their original HLCs.
type WriteTx struct {
	txBase
	managedByUpdate bool

	// undo is the undo log: the prior version of each key, in the
	// order the keys were first written. touched indexes it by key.
	undo    []txUndo
	touched map[string]struct{}

	// wiped holds what the database was just before the first fast
	// delete-all (Clear(true), or a DeleteRange covering every key) in
	// the transaction, so that Rollback can put it all back. Writes
	// after it are not logged: restoring wiped discards them.
	wiped *txWipeSave
}

// txUndo is one undo-log record: key's version before the transaction
// first wrote it.
type txUndo struct {
	key     string
	existed bool
	value   []byte
	vtyp    uint64
	hlc     HLC
}

// txWipeSave is the database state a fast delete-all replaces.
type txWipeSave struct {
	mt                  memtable
	ff                  *FlexSpace
	tree                *memSparseIndexTree
	cache               *intervalCache
	liveKeys            int64
	liveBigKeys         int64
	liveSmallKeys       int64
	logicalBytesWritten int64
}

var _ WritableDB = (*WriteTx)(nil)

// ErrWriteTxClosed is returned by the methods of a WriteTx after
// Commit or Rollback has ended it. Its methods without an error
// result panic with it.
var ErrWriteTxClosed = errors.New("ramflextree: write transaction already committed or rolled back")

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
// the WriteTx, sees its writes, and takes no lock of its own: the
// WriteTx holds topMutRW.Lock, so a read lock here would wait for ever.
// It ends with the WriteTx.
func (tx *WriteTx) backedView() *ReadOnlyTx {
	return &ReadOnlyTx{txBase: txBase{db: tx.db, ses: tx.ses}, w: tx}
}

// touch records key's current version in the undo log, the first time
// the transaction writes key. Called by writeLockHeldPutAt just before
// it changes key.
func (tx *WriteTx) touch(key string) error {
	if tx.wiped != nil {
		return nil // Rollback restores the wipe's save, which discards this write.
	}
	if _, ok := tx.touched[key]; ok {
		return nil
	}
	if tx.touched == nil {
		tx.touched = make(map[string]struct{})
	}
	tx.touched[key] = struct{}{}

	db := tx.db
	u := txUndo{key: key}
	var kv KV
	var ok bool
	if !db.mt.empty {
		kv, ok = db.mt.get(key)
	}
	if !ok && db.ff.Size() > 0 {
		var err error
		kv, ok, err = db.getPassthroughKV(key)
		if err != nil {
			delete(tx.touched, key)
			return err
		}
	}
	if ok && !kv.isTombstone() {
		u.existed = true
		u.value = dupBytes(kv.Value)
		u.vtyp = kv.Vtyp()
		u.hlc = kv.Hlc
	}
	tx.undo = append(tx.undo, u)
	return nil
}

// saveBeforeWipe is called by writeLockHeldDeleteAll before it drops the
// database's memtable, FlexSpace, sparse index and cache. On the
// transaction's first wipe it keeps them for Rollback and returns true:
// the caller must then neither clear the kept memtable nor destroy the
// kept cache.
func (tx *WriteTx) saveBeforeWipe() bool {
	if tx.wiped != nil {
		return false
	}
	db := tx.db
	tx.wiped = &txWipeSave{
		mt:                  db.mt,
		ff:                  db.ff,
		tree:                db.tree,
		cache:               db.cache,
		liveKeys:            db.liveKeys,
		liveBigKeys:         db.liveBigKeys,
		liveSmallKeys:       db.liveSmallKeys,
		logicalBytesWritten: db.LogicalBytesWritten,
	}
	return true
}

// undoAll puts the database back as it was when the transaction began.
func (tx *WriteTx) undoAll() (err error) {
	db := tx.db
	defer recoverIterIOErr(&err)
	if w := tx.wiped; w != nil {
		db.cache.destroyAll()
		db.mt = w.mt
		db.ff = w.ff
		db.tree = w.tree
		db.cache = w.cache
		db.liveKeys = w.liveKeys
		db.liveBigKeys = w.liveBigKeys
		db.liveSmallKeys = w.liveSmallKeys
		db.LogicalBytesWritten = w.logicalBytesWritten
		db.flushSeq++
		tx.wiped = nil
	}
	for i := len(tx.undo) - 1; i >= 0; i-- {
		u := tx.undo[i]
		var err error
		if u.existed {
			_, err = db.writeLockHeldPutAt(u.key, u.value, u.vtyp, false, u.hlc)
		} else {
			// The key was absent: a tombstone hides the transaction's
			// version. Its HLC is fresh, as the tombstone has none to restore.
			_, err = db.writeLockHeldPutAt(u.key, nil, 0, true, db.hlc.CreateSendOrLocalEvent())
		}
		if err != nil {
			return err
		}
	}
	tx.undo = nil
	tx.touched = nil
	return nil
}

// finish ends the transaction: it is done, its iterators are closed and,
// unless Update manages it, the write lock is released.
func (tx *WriteTx) finish() {
	tx.done = true
	tx.closeAll()
	tx.undo = nil
	tx.touched = nil
	tx.wiped = nil
	if tx.db.curTx == tx {
		tx.db.curTx = nil
	}
	if !tx.managedByUpdate {
		tx.db.topMutRW.Unlock()
	}
}

// Rollback discards all writes made in this WriteTx. It is safe to defer:
// if Commit already won, Rollback is a no-op.
func (tx *WriteTx) Rollback() error {
	if tx.done {
		return nil
	}
	// Undo with the transaction still registered as curTx: the restoring
	// writes are not logged (writeLockHeldPutAt with an HLC).
	err := tx.undoAll()
	tx.finish()
	return err
}

// Commit commits this WriteTx: its writes, already applied, are kept.
// It is terminal: if Rollback already won, Commit is a no-op.
func (tx *WriteTx) Commit() (err error) {
	if tx.done {
		return nil
	}
	tx.finish()
	return nil
}

// Get retrieves the value for key. Returns (nil, false, nil) if not found
// or deleted. The returned []byte is a copy, safe to retain.
func (tx *WriteTx) Get(key string) (value []byte, found bool, vtyp uint64, hlc HLC, err error) {
	if err := tx.usable(); err != nil {
		return nil, false, 0, 0, err
	}
	return tx.db.someLockHeldGet(key)
}

// GetKV is equivalent to tx.Find(Exact, key).
func (tx *WriteTx) GetKV(key string) (kv *KVcloser, err error) {
	if err := tx.usable(); err != nil {
		return nil, err
	}
	kv, _, err = tx.Find(Exact, key)
	return
}

// Put writes key -> value. len(value) == 0 is fine, if desired.
// Call Delete instead of Put to delete a key and any associated value.
// Put returns the HLC stamped on the write.
//
// All values are stored inline in RAM-only mode.
//
// Puts are not committed until Commit returns successfully;
// Rollback undoes them.
func (tx *WriteTx) Put(key string, value []byte, vtyp uint64) (HLC, error) {
	if err := tx.usable(); err != nil {
		return 0, err
	}
	return tx.db.writeLockHeldPut(key, value, vtyp, false)
}

// Delete removes key from the store.
func (tx *WriteTx) Delete(key string) error {
	if err := tx.usable(); err != nil {
		return err
	}
	_, err := tx.db.writeLockHeldPut(key, nil, 0, true)
	return err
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
	if err := tx.usable(); err != nil {
		return nil, false, err
	}
	kvc, exact, err = txFind(&tx.txBase, smod, key)
	return
}

// FindIt is like Find but also returns an iterator positioned at the result.
// The returned kvc *KVcloser is independent of the iterator - the user must
// call kvc.Close() when done with the initial result, and use the iterator
// for continued scanning. The iterator is auto-closed when the transaction ends.
func (tx *WriteTx) FindIt(smod SearchModifier, key string) (kvc *KVcloser, exact bool, err error, it *Iter) {
	if err := tx.usable(); err != nil {
		return nil, false, err, nil
	}
	kvc, exact, err, it = txFindIt(&tx.txBase, smod, key)
	return
}

// FetchLarge retrieves the full value for a KV. In RAM-only mode every
// value is inline, and it returns kv.Value, its vtyp and its HLC.
func (tx *WriteTx) FetchLarge(kv *KV) (val []byte, vtyp uint64, hlc HLC, err error) {
	if err := tx.usable(); err != nil {
		return nil, 0, 0, err
	}
	return tx.db.lockHeldFetchLarge(kv)
}

// NewIter returns a new iterator over the database. It is
// automatically closed when the transaction ends. It is
// legal to Close it sooner if you want to release resources
// early.
func (tx *WriteTx) NewIter() *Iter {
	if err := tx.usable(); err != nil {
		panic(err)
	}
	return tx.newIter()
}

// LenApprox returns the number of live keys in the database, the
// transaction's writes included. In RAM-only mode the count is exact:
// LenApprox equals LenExact.
func (tx *WriteTx) LenApprox() int64 {
	if err := tx.usable(); err != nil {
		panic(err)
	}
	return tx.db.liveKeys
}

// LenExact returns the exact number of live keys, the transaction's
// writes included.
func (tx *WriteTx) LenExact() int64 {
	if err := tx.usable(); err != nil {
		panic(err)
	}
	return tx.db.liveKeys
}

// LenApproxBigSmall returns LenApprox's count partitioned by storage
// (VLOG vs inline). In RAM-only mode it is exact, and big is 0.
func (tx *WriteTx) LenApproxBigSmall() (big, small int64) {
	if err := tx.usable(); err != nil {
		panic(err)
	}
	return tx.db.liveBigKeys, tx.db.liveSmallKeys
}

// LenBigSmallExact returns LenExact's count partitioned by storage.
func (tx *WriteTx) LenBigSmallExact() (big, small int64) {
	if err := tx.usable(); err != nil {
		panic(err)
	}
	return tx.db.liveBigKeys, tx.db.liveSmallKeys
}

// DeleteRange deletes keys in the range [begKey, endKey] with configurable
// inclusivity. Empty bounds are open: empty begKey starts at the first key,
// and empty endKey continues through the last key. When includeLarge is false,
// VLOG-stored keys are skipped (in RAM-only mode there are none).
// If allGone is true, the fast delete-all path reinitialized the database
// and all previously obtained iterators and KV references are invalidated.
//
// Rollback restores every key DeleteRange removed, allGone or not.
func (tx *WriteTx) DeleteRange(includeLarge bool, begKey, endKey string, begInclusive, endInclusive bool) (n int64, allGone bool, err error) {
	if err := tx.usable(); err != nil {
		return 0, false, err
	}
	return tx.db.writeLockHeldDeleteRange(includeLarge, begKey, endKey, begInclusive, endInclusive)
}

// Clear deletes all keys. When includeLarge is false, only inline-value
// keys are deleted; VLOG-stored keys survive (in RAM-only mode every
// value is inline). When allGone is true, the database was reinitialized
// and all previously obtained iterators and KV references are invalidated.
//
// Rollback restores every key Clear removed, allGone or not.
func (tx *WriteTx) Clear(includeLarge bool) (allGone bool, err error) {
	if err := tx.usable(); err != nil {
		return false, err
	}
	return tx.db.writeLockHeldClear(includeLarge)
}

// Merge performs an atomic read-modify-write on key. The callback
// function is always called: when the key exists,
// oldVal is its current value and exists=true;
// when the key is absent or deleted, oldVal=nil and
// exists=false (allowing conditional creation). Return write=false
// to skip the write, or doDelete=true to delete the key.
//
// This mirrors C's flexdb_merge: it looks up the old value across all
// layers (memtable, FlexSpace), applies the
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
	return tx.db.writeLockHeldMerge(key, callback)
}

// Ascend iterates keys >= pivot in ascending order until callback returns false.
// Use pivot="" to start from the first key.
func (tx *WriteTx) Ascend(pivot string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool) {
	if err := tx.usable(); err != nil {
		panic(err)
	}
	txAscend(&tx.txBase, pivot, callback)
}

// Descend iterates keys <= pivot in descending order until callback returns false.
// Use pivot="" to start from the last key.
func (tx *WriteTx) Descend(pivot string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool) {
	if err := tx.usable(); err != nil {
		panic(err)
	}
	txDescend(&tx.txBase, pivot, callback)
}

// AscendRange iterates keys in [greaterOrEqual, lessThan) in ascending order.
// Use "" for either bound to leave it open.
func (tx *WriteTx) AscendRange(greaterOrEqual, lessThan string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool) {
	if err := tx.usable(); err != nil {
		panic(err)
	}
	txAscendRange(&tx.txBase, greaterOrEqual, lessThan, callback)
}

// DescendRange iterates keys in (greaterThan, lessOrEqual] in descending order.
// Use "" for either bound to leave it open.
func (tx *WriteTx) DescendRange(lessOrEqual, greaterThan string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool) {
	if err := tx.usable(); err != nil {
		panic(err)
	}
	txDescendRange(&tx.txBase, lessOrEqual, greaterThan, callback)
}

// ====================== shared iteration bodies ======================

func txAscend(tx *txBase, pivot string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool) {
	it := tx.newIter()
	defer it.Close()
	it.Seek(pivot)
	for it.Valid() {
		if !callback(it.Key(), it.iterResolvedValue(), it.Vtyp(), it.Hlc()) {
			return
		}
		it.Next()
	}
}

func txDescend(tx *txBase, pivot string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool) {
	it := tx.newIter()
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

func txAscendRange(tx *txBase, greaterOrEqual, lessThan string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool) {
	it := tx.newIter()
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

func txDescendRange(tx *txBase, lessOrEqual, greaterThan string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool) {
	it := tx.newIter()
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
// transaction. Methods must not be used after the callback returns:
// once the View has ended they return ErrTxClosed, or panic with it
// where they have no error result.
type ReadOnlyTx struct {
	txBase
	// op is the session's entry for a BeginView (opBeginView, holding
	// the session's read lock, or opTxView backed by a WriteTx), which
	// Close removes; 0 for others.
	op sessOp
	// managed: the View's own transaction, ended by View, not by Close.
	managed bool
	// w is set for a View backed by a WriteTx: one opened by a session
	// that has the WriteTx open. It reads through w (SESSIONS.md 4.3).
	w *WriteTx
}

// open checks that the View is still open, and returns the WriteTx it
// is backed by, if any. A View that has ended returns ErrTxClosed: its
// read lock is gone, and it would race the writers.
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

// end marks the transaction done and closes its iterators; the caller
// then gives up its read lock.
func (roTx *ReadOnlyTx) end() {
	roTx.done = true
	roTx.closeAll()
}

// Get retrieves the value for key. Returns (nil, false, nil) if not found
// or deleted. The returned []byte is a copy, safe to retain.
func (roTx *ReadOnlyTx) Get(key string) (value []byte, found bool, vtyp uint64, hlc HLC, err error) {
	if w, err := roTx.open(); err != nil {
		return nil, false, 0, 0, err
	} else if w != nil {
		return w.Get(key)
	}
	return roTx.db.someLockHeldGet(key)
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
	kvc, exact, err = txFind(&roTx.txBase, smod, key)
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
	kvc, exact, err, it = txFindIt(&roTx.txBase, smod, key)
	return
}

// FetchLarge retrieves the full value for a KV. In RAM-only mode every
// value is inline, and it returns kv.Value, its vtyp and its HLC.
func (roTx *ReadOnlyTx) FetchLarge(kv *KV) (val []byte, vtyp uint64, hlc HLC, err error) {
	if w, err := roTx.open(); err != nil {
		return nil, 0, 0, err
	} else if w != nil {
		return w.FetchLarge(kv)
	}
	return roTx.db.lockHeldFetchLarge(kv)
}

// NewIter returns a new iterator over the database. It is
// automatically closed when the transaction ends. It is
// legal to Close it sooner if you want to release resources
// early.
func (roTx *ReadOnlyTx) NewIter() *Iter {
	if w := roTx.mustOpen(); w != nil {
		return w.NewIter()
	}
	return roTx.newIter()
}

// LenApprox returns the number of live keys in the database. In
// RAM-only mode the count is exact: LenApprox equals LenExact.
// See also LenApproxBigSmall to get the count partitioned by
// the size class (small inline, large in the VLOG).
func (roTx *ReadOnlyTx) LenApprox() int64 {
	if w := roTx.mustOpen(); w != nil {
		return w.LenApprox()
	}
	return roTx.db.liveKeys
}

// LenExact returns the exact number of live keys.
func (roTx *ReadOnlyTx) LenExact() int64 {
	if w := roTx.mustOpen(); w != nil {
		return w.LenExact()
	}
	return roTx.db.liveKeys
}

// LenApproxBigSmall returns live key counts partitioned by size
// class. The returned count big counts the keys in VLOG (none in
// RAM-only mode), while small gives the number of keys with inline values.
func (roTx *ReadOnlyTx) LenApproxBigSmall() (big, small int64) {
	if w := roTx.mustOpen(); w != nil {
		return w.LenApproxBigSmall()
	}
	return roTx.db.liveBigKeys, roTx.db.liveSmallKeys
}

// LenBigSmallExact returns LenExact's count partitioned by size class.
func (roTx *ReadOnlyTx) LenBigSmallExact() (big, small int64) {
	if w := roTx.mustOpen(); w != nil {
		return w.LenBigSmallExact()
	}
	return roTx.db.liveBigKeys, roTx.db.liveSmallKeys
}

// Ascend iterates keys >= pivot in ascending order until callback returns false.
// Use pivot="" to start from the first key.
func (roTx *ReadOnlyTx) Ascend(pivot string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool) {
	if w := roTx.mustOpen(); w != nil {
		w.Ascend(pivot, callback)
		return
	}
	txAscend(&roTx.txBase, pivot, callback)
}

// Descend iterates keys <= pivot in descending order until callback returns false.
// Use pivot="" to start from the last key.
func (roTx *ReadOnlyTx) Descend(pivot string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool) {
	if w := roTx.mustOpen(); w != nil {
		w.Descend(pivot, callback)
		return
	}
	txDescend(&roTx.txBase, pivot, callback)
}

// AscendRange iterates keys in [greaterOrEqual, lessThan) in ascending order.
// Use "" for either bound to leave it open.
func (roTx *ReadOnlyTx) AscendRange(greaterOrEqual, lessThan string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool) {
	if w := roTx.mustOpen(); w != nil {
		w.AscendRange(greaterOrEqual, lessThan, callback)
		return
	}
	txAscendRange(&roTx.txBase, greaterOrEqual, lessThan, callback)
}

// DescendRange iterates keys in (greaterThan, lessOrEqual] in descending order.
// Use "" for either bound to leave it open.
func (roTx *ReadOnlyTx) DescendRange(lessOrEqual, greaterThan string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool) {
	if w := roTx.mustOpen(); w != nil {
		w.DescendRange(lessOrEqual, greaterThan, callback)
		return
	}
	txDescendRange(&roTx.txBase, lessOrEqual, greaterThan, callback)
}

// ====================== FlexDB.Update / FlexDB.View ======================

// update is the body of SessionPerGoro.Update. If fn returns nil the
// transaction is committed; if fn returns an error, or panics, it is
// rolled back. A panic with an iterIOErr is returned as its error
// (joined with any error from the rollback); any other panic is
// re-raised after the rollback.
func (db *FlexDB) update(fn func(rw *WriteTx) error) (err error) {
	db.requireReadsAllowed()
	db.topMutRW.Lock()
	tx := db.beginWriteTxLocked(true)
	defer func() {
		defer db.topMutRW.Unlock()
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

// beginWriteTxLocked starts a WriteTx. Caller holds topMutRW.Lock().
func (db *FlexDB) beginWriteTxLocked(managedByUpdate bool) *WriteTx {
	tx := &WriteTx{
		txBase:          txBase{db: db},
		managedByUpdate: managedByUpdate,
	}
	db.curTx = tx
	return tx
}

// view is the body of SessionPerGoro.View. s is the session it is for,
// which holds the read lock already (viewPush), or nil for an internal
// caller. A session holds one topMutRW.RLock for all of its Views
// together, so a View nested in another never read-locks again: a
// second RLock by one goroutine waits for ever behind a writer queued
// between the two.
func (db *FlexDB) view(s *SessionPerGoro, fn func(ro *ReadOnlyTx) error) (err error) {
	db.requireReadsAllowed()
	if s == nil {
		db.topMutRW.RLock()
		defer db.topMutRW.RUnlock()
	}
	tx := &ReadOnlyTx{txBase: txBase{db: db, ses: s}, managed: true}
	defer tx.end()
	defer recoverIterIOErr(&err)
	return fn(tx)
}

// beginUpdate is the body of SessionPerGoro.BeginUpdate.
func (db *FlexDB) beginUpdate() (*WriteTx, error) {
	db.requireReadsAllowed()
	db.topMutRW.Lock()
	return db.beginWriteTxLocked(false), nil
}

// beginView is the body of SessionPerGoro.BeginView. s is the session
// it is for, or nil for an internal caller (see view on the lock).
func (db *FlexDB) beginView(s *SessionPerGoro) (*ReadOnlyTx, error) {
	db.requireReadsAllowed()
	ro := &ReadOnlyTx{txBase: txBase{db: db, ses: s}}
	if s == nil {
		db.topMutRW.RLock()
	} else {
		ro.op = opBeginView
		s.viewPush(opBeginView)
	}
	return ro, nil
}

// Close ends the View begun by BeginView. Closing it again does nothing
// (in debug mode, it panics): a second Close released a read lock the
// View no longer held. A View backed by a WriteTx (see
// SessionPerGoro.BeginView) holds nothing of its own, and the
// transaction of a View callback is ended by View, not by Close.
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
	if s := rtx.ses; s != nil && rtx.op != 0 {
		s.viewPop(rtx.op)
		return
	}
	rtx.db.topMutRW.RUnlock()
}
