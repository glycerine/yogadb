package yogadb

import (
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/cespare/xxhash/v2"
)

// Writes by concurrent writers (NEW_LOCKING.md, section 6, "Put").
//
// A writer that holds one write stripe is one of many. It locks the key's
// partition (its "key lock") while it assigns the HLC, appends the MEMWAL
// record and inserts into the memtable, so for any one key the HLC order,
// the MEMWAL order and the memtable's final value agree (rule O1;
// formal/lean/NewLocking/Order.lean). Across keys the MEMWAL need not be
// in HLC order: the record is encoded outside the MEMWAL mutex, which is
// held only to copy it into the buffer.
//
// For the keyStable kind the key lock is the sub-table's keyMu, and the
// insert itself takes the sub-table's structure mutex, ks.mu, which is all
// a point read takes (memShard). The wormhole kind locks itself against
// its readers, but its insert is not safe for more than one writer at a
// time, so it has one key lock for all keys: its writers take turns,
// beside its readers.

// memWriteSlot is what the concurrent writers of one key partition keep.
// Its fields other than mu are guarded by the partition's key lock, and
// are folded into the memtable by gatherWriteSlots whenever the writers are
// stopped.
type memWriteSlot struct {
	mu        sync.Mutex // slot 0's is the key lock of the wormhole kind
	pending   []string   // keys to add to memtable.pendingKS
	sizeDelta int64      // bytes to add to memtable.size
	_         [24]byte
}

// memSizePublish is how far a partition's share of memtable.size may lag.
const memSizePublish = 32 << 10

func memHash(key string) uint64 { return xxhash.Sum64String(key) }

// keyLock returns the lock that orders the writes of the key with hash h.
func (m *memtable) keyLock(h uint64) *sync.Mutex {
	if m.kind == MemtableKeyStable {
		return &m.shards[memShardOf(h)].keyMu
	}
	return &m.wslots[0].mu
}

// getKeyLocked is get for a caller that holds the key lock.
func (m *memtable) getKeyLocked(key string, h uint64) (KV, bool) {
	if m.kind == MemtableKeyStable {
		return m.shards[memShardOf(h)].ks.getH(key, h, false)
	}
	return m.wh.Get(key, false)
}

// putKeyLocked is put for a caller that holds the key lock.
func (m *memtable) putKeyLocked(kv *KV, h uint64) (old KV, replaced bool) {
	i := memShardOf(h)
	var d int64
	if m.kind == MemtableKeyStable {
		// The key lock keeps other writers out; ks.mu, the point
		// readers.
		var freed int
		floor := m.floorHLC()
		old, replaced, freed = m.shards[i].ks.setHV(kv, h, false, floor)
		m.keptAbove(replaced, old, floor)
		d -= int64(freed)
		if !replaced && !m.ordDirty.Load() {
			m.ordDirty.Store(true)
		}
	} else {
		old, replaced = m.wh.Put(*kv, false)
	}
	d += int64(kvSizeApprox(kv))
	if replaced && m.kind != MemtableKeyStable { // keyStable keeps it
		d -= int64(kvSizeApprox(&old))
	}
	sl := &m.wslots[i]
	sl.sizeDelta += d
	if sl.sizeDelta >= memSizePublish || sl.sizeDelta <= -memSizePublish {
		m.size.Add(sl.sizeDelta)
		sl.sizeDelta = 0
	}
	m.noteWriteSlots()
	if m.empty.Load() {
		m.empty.Store(false)
	}
	return old, replaced
}

// deferKeyLocked records key for the correction of the live-key counters
// (pending_keystate.go). Caller holds the key lock.
func (m *memtable) deferKeyLocked(key string, h uint64) {
	sl := &m.wslots[memShardOf(h)]
	sl.pending = append(sl.pending, key)
	m.noteWriteSlots()
	if m.deferredOut != nil {
		m.deferredOut.Add(1)
	}
}

func (m *memtable) noteWriteSlots() {
	if !m.wslotsDirty.Load() {
		m.wslotsDirty.Store(true)
	}
}

// gatherWriteSlots folds what the concurrent writers kept per partition
// into the memtable. The caller has stopped the writers; it runs every time
// they are stopped (dbLocks.sweepW), so whoever reads m.size or m.pendingKS
// with the writers stopped sees all of it.
func (m *memtable) gatherWriteSlots() {
	if !m.wslotsDirty.Load() {
		return
	}
	m.wslotsDirty.Store(false)
	for i := range m.wslots {
		sl := &m.wslots[i]
		if sl.sizeDelta != 0 {
			m.size.Add(sl.sizeDelta)
			sl.sizeDelta = 0
		}
		if len(sl.pending) != 0 {
			m.pendingKS = append(m.pendingKS, sl.pending...)
			clear(sl.pending)
			sl.pending = sl.pending[:0]
		}
	}
}

func (m *memtable) resetWriteSlots() {
	for i := range m.wslots {
		sl := &m.wslots[i]
		sl.sizeDelta = 0
		clear(sl.pending)
		sl.pending = sl.pending[:0]
	}
	m.wslotsDirty.Store(false)
}

// vtypBytesShared is vtypBytes for concurrent writers.
func (m *memtable) vtypBytesShared(vtyp uint64) []byte {
	if vtyp == 0 {
		return nil
	}
	m.vtypMu.Lock()
	b := m.vtypBytes(vtyp)
	m.vtypMu.Unlock()
	return b
}

// walRecordMaxFrame is the largest msgpack bin header (bin32).
const walRecordMaxFrame = 5

// appendWalRecord encodes kv as one MEMWAL record, exactly the bytes
// logAppendKVLocked adds to the buffer, into scratch (reused; returned for
// the next call) and returns the record, which aliases it.
func appendWalRecord(scratch []byte, kv *KV, seed uint32) (rec, newScratch []byte) {
	g := GreenMEMWAL_KV{
		WalRecordType: MEMWAL_KV,
		VptrLength:    kv.Vptr.Length,
		VptrOffset:    kv.Vptr.Offset,
		Hlc:           int64(kv.Hlc),
		Key:           kv.Key,
		InlineVal:     kv.Value,
	}
	// Leave room for the payload's frame header, whose size depends on
	// the payload's length.
	b := append(scratch[:0], 0, 0, 0, 0, 0)
	b = g.appendCompactPayload(b)
	payload := b[walRecordMaxFrame:]
	n := len(payload)
	var start int
	switch {
	case n <= 0xff:
		start = walRecordMaxFrame - 2
		b[start], b[start+1] = bin8, byte(n)
	case n <= 0xffff:
		start = walRecordMaxFrame - 3
		b[start], b[start+1], b[start+2] = bin16, byte(n>>8), byte(n)
	default:
		start = 0
		b[0], b[1], b[2], b[3], b[4] = bin32, byte(n>>24), byte(n>>16), byte(n>>8), byte(n)
	}
	b = appendMemWalCRCFrame(b, payload, seed)
	return b[start:], b
}

// The MEMWAL buffer under concurrent writers.
//
// While writers may run, memWalBuf's length field is not used: walTail is
// the length, and a writer appends by moving walTail with a compare-and-
// swap and copying its record into the bytes it got. No mutex: a writer
// holds its key lock here, and a mutex that writers queue on would keep
// those key locks held, and the Gets of those partitions waiting.
//
// A record that does not fit closes the buffer (walClosed), and it and
// every later record go to walSpill under memWalMut, so the order of the
// records is still the order they were appended in. The writer that
// spilled then has the buffer written out (FlexDB.makeWalRoom).
//
// Whoever stops the writers gets an ordinary buffer back: walSync folds
// walTail and walSpill into memWalBuf (dbLocks.onWritersStopped), and
// walResume sets walTail from it again (dbLocks.beforeWritersResume).
// Everything else that touches the buffer runs with the writers stopped.

const walClosed = int64(1) << 62

// logAppendRecord adds an encoded record to the MEMWAL buffer. Caller
// holds a write stripe. spilled means the buffer is full: the caller
// should call FlexDB.makeWalRoom once it holds no lock.
func (m *memtable) logAppendRecord(rec []byte) (spilled bool, err error) {
	n := int64(len(rec))
	if n >= memtableWalBufCap {
		return false, fmt.Errorf("memtable WAL record too large: size %d, max %d", n, memtableWalBufCap-1)
	}
	for {
		t := m.walTail.Load()
		if t+n >= memtableWalBufCap { // also when t has walClosed
			break
		}
		if m.walTail.CompareAndSwap(t, t+n) {
			copy(m.memWalBuf[t:t+n:memtableWalBufCap], rec)
			return false, nil
		}
	}
	m.memWalMut.Lock()
	for {
		t := m.walTail.Load()
		if t >= walClosed || m.walTail.CompareAndSwap(t, t|walClosed) {
			break
		}
	}
	m.walSpill = append(m.walSpill, rec...)
	m.memWalMut.Unlock()
	return true, nil
}

// walSync makes memWalBuf hold everything the concurrent writers appended.
// The caller has stopped the writers.
func (m *memtable) walSync() {
	if !m.walShared {
		return
	}
	m.walShared = false
	m.memWalBuf = m.memWalBuf[:m.walTail.Load()&^walClosed]
	if len(m.walSpill) != 0 {
		m.memWalBuf = append(m.memWalBuf, m.walSpill...)
		m.walSpill = m.walSpill[:0]
	}
}

// walResume hands the buffer back to the concurrent writers.
func (m *memtable) walResume() {
	m.walShared = true
	m.walTail.Store(int64(len(m.memWalBuf)))
}

// flushMemWal writes the active memtable's MEMWAL buffer to its file.
// Caller holds no lock.
func (db *FlexDB) flushMemWal() error {
	db.topMutRW.stopWriters()
	defer db.topMutRW.resumeWriters()
	return db.mt.logFlush()
}

// makeWalRoom writes out the active memtable's full MEMWAL buffer. Caller
// holds no lock.
func (db *FlexDB) makeWalRoom() error {
	db.topMutRW.stopWriters()
	defer db.topMutRW.resumeWriters()
	m := db.mt
	if len(m.memWalBuf) < memtableWalBufCap/2 {
		return nil // someone else did
	}
	if err := m.logFlush(); err != nil {
		return fmt.Errorf("flexdb: flush memwal: %w", err)
	}
	return nil
}

// writeScratch is a buffer owned by whoever holds the write stripe of the
// same index.
type writeScratch struct {
	buf []byte
	_   [40]byte
}

// ---- the FlexDB side ----

// writerNeedsExclusive reports whether a write has to be done under the
// exclusive lock. Caller holds a write stripe (or more), so none of this
// changes under it.
func (db *FlexDB) writerNeedsExclusive() bool {
	m := db.mt
	return db.snap != nil || db.restoreID != "" || db.snapshotFault != nil || db.closed ||
		m.snapshot != nil || m.bulk.count != 0
}

// beginWrite takes a Put's, Delete's or Merge's lock: one write stripe.
// Any number of writers hold one at a time, beside point reads and the
// chunk installs of a flush. A View, an ordered Find, a rotation and
// maintenance stop them all. endWrite releases it.
//
// ok is false, and nothing is held, when the write has to be done under the
// exclusive lock instead: a snapshot or a restore is in progress, the
// database is closed, or auto-vacuum is configured (its trigger is
// evaluated, and the lock handed to the vacuum, by an exclusive holder).
func (db *FlexDB) beginWrite() (w uint32, ok bool, err error) {
	for {
		w = db.topMutRW.lockWrite()
		if db.writerNeedsExclusive() {
			db.topMutRW.unlockWrite(w)
			return 0, false, nil
		}
		sz := db.mt.size.Load()
		if sz < memtableCap {
			return w, true, nil
		}
		views := db.viewsOpen()
		if views && sz < memtableHardCap {
			// Room may wait for an open View, perhaps the caller's own:
			// write past the target, and have the flusher make room.
			db.kickFlush()
			return w, true, nil
		}
		db.topMutRW.unlockWrite(w)
		if views {
			return 0, false, ErrMemoryFull
		}
		// Wait for room holding nothing.
		if err := db.makeRoom(); err != nil {
			return 0, false, err
		}
	}
}

// endWrite clears the stripe's reservation (rule V2), releases the stripe,
// and, if the caller wrote at HLC h (h != 0), waits until the watermark
// covers it (rule V4).
func (db *FlexDB) endWrite(w uint32, h HLC) {
	db.mvcc.clear(w)
	db.topMutRW.unlockWrite(w)
	if h != 0 {
		db.commitWait(h)
	}
	// Move the version floor up, if writers are keeping versions for
	// want of it. Never waits.
	if db.mvcc.lagging.Load() {
		if h != 0 {
			db.mvcc.advanceGraceAt(int64(h))
		} else {
			db.mvcc.advanceGrace()
		}
	}
}

// viewsOpen reports whether a view group is open: it holds viewGate from
// its first View in to its last one out, and maintenance (makeRoom, by
// lockMaint) takes viewGate first. A caller inside a View always finds
// one open.
//
// It also says yes, with no View open, while a maintenance operation
// holds viewGate (ViewGate.tla, ProbeMeansView, which
// ViewGate_Known_maintprobe.cfg shows to fail). The callers act as with
// a View open, which is safe and costs something only in the time
// between a maintenance operation's taking viewGate and its having the
// write stripes: a writer that finds the memtable full then writes past
// its target, and at twice the target fails with ErrMemoryFull, where it
// could have waited for the maintenance operation.
func (db *FlexDB) viewsOpen() bool {
	if db.topMutRW.viewGate.TryLock() {
		db.topMutRW.viewGate.Unlock()
		return false
	}
	return true
}

// kickFlush asks the background flusher, if any, for a flush now.
func (db *FlexDB) kickFlush() {
	select {
	case db.flushTrigger <- struct{}{}:
	default:
	}
}

// makeRoom flushes a full active memtable into FlexSpace. It waits for a
// flush that is under way. Caller holds no lock.
func (db *FlexDB) makeRoom() error {
	db.lockMaint()
	defer db.topMutRW.Unlock()
	if db.writerNeedsExclusive() {
		return nil // the exclusive write path deals with these
	}
	if db.mt.size.Load() < memtableCap {
		return nil
	}
	return db.inlineFlushXLocked()
}

// sharedPut is Put and Delete for a caller that holds one write stripe.
// spilled is as for logAppendRecord.
func (db *FlexDB) sharedPut(w uint32, key string, value []byte, vtyp uint64, doDelete bool, ahead valueAhead) (hlc HLC, spilled bool, err error) {
	if err := validateUserKey(key); err != nil {
		return 0, false, err
	}
	m := db.mt
	h := memHash(key)
	kv, err := db.sharedBuildKV(m, key, h, value, vtyp, doDelete, false, ahead)
	if err != nil {
		return 0, false, err
	}
	mu := m.keyLock(h)
	spinLock(mu)
	spilled, err = db.sharedCommitKeyLocked(w, m, &kv, h)
	mu.Unlock()
	return kv.Hlc, spilled, err
}

// sharedBuildKV makes the memtable entry for a write, without its HLC. A
// large value is appended to the VLOG here. keyLocked says the caller holds
// the key lock; a Put appends to the VLOG before it takes it.
// ahead, if it is still good, is the value's VLOG entry, appended earlier.
func (db *FlexDB) sharedBuildKV(m *memtable, key string, h uint64, value []byte, vtyp uint64, doDelete, keyLocked bool, ahead valueAhead) (KV, error) {
	// String keys are immutable - no defensive copy needed.
	// Nil and empty values are the same zero-length live value.
	var kv KV
	if db.vlog != nil && len(value) > vlogInlineThreshold {
		vp := ahead.vp
		if !ahead.done || ahead.epoch != db.exclEpoch.Load() {
			var err error
			vp, err = db.sharedAppendVLOG(m, key, h, value, keyLocked)
			if err != nil {
				return KV{}, err
			}
		}
		kv = KV{Key: key, Vptr: vp}
		if vtyp != 0 {
			kv.Value = m.vtypBytesShared(vtyp)
		}
	} else {
		kv.Key = key
		if len(value) != 0 {
			kv.Value = append([]byte{}, value...) // a copy we own
		}
		kv.Vptr.Offset = vtyp
		kv.Vptr.Length = uint64(len(value))
		if doDelete {
			kv.Vptr.Length = rawVlenTombstone
		}
	}
	if err := validateKV128RecordSize(kv); err != nil {
		return KV{}, err
	}
	atomic.AddInt64(&db.LogicalBytesWritten, int64(len(key)+len(value)))
	return kv, nil
}

// sharedAppendVLOG appends a large value to the VLOG and has it fsynced.
// Caller holds a stripe, read or write, which keeps maintenance away from
// the VLOG; keyLocked says it also holds the key lock.
func (db *FlexDB) sharedAppendVLOG(m *memtable, key string, h uint64, value []byte, keyLocked bool) (VPtr, error) {
	// The HLC in a VLOG header is not authoritative (vlog.go); the
	// write's own is assigned with its MEMWAL record.
	vp, err := db.vlog.appendGroupSync(value, db.hlc.CreateSendOrLocalEvent(), db.cfg.OmitMemWalFsync)
	if err != nil {
		return VPtr{}, fmt.Errorf("flexdb: vlog append: %w", err)
	}
	return vp, nil
}

// valueAhead is a Put's large value already in the VLOG.
type valueAhead struct {
	vp    VPtr
	epoch uint64 // exclEpoch when it was appended
	done  bool
}

// putValueAhead appends a Put's large value to the VLOG, and waits for its
// fsync, before the Put takes its write stripe. A write stripe held through
// an fsync would keep every View waiting for it. The append is made inside
// the fast gate, as getFast reads, which keeps maintenance out: it may
// rewrite the VLOG. Only while maintenance holds the gate closed does it
// take a read stripe instead; so the flusher's sweeps do not hold it up.
// The fsync holds nothing. Maintenance may run from then until the Put
// takes its write stripe: exclEpoch, read with the append, tells, and
// sharedBuildKV then appends the value again.
func (db *FlexDB) putValueAhead(key string, value []byte) (valueAhead, error) {
	L := &db.topMutRW
	rs := &L.stripes[procHint()&L.stripeMask]
	rs.fg.Add(1)
	leave := func() { rs.fg.Add(-1) }
	if L.fastGate.Load() {
		rs.fg.Add(-1)
		r := L.lockRead()
		leave = func() { L.unlockRead(r) }
	}
	if db.vlog == nil || db.sharedWritesOff.Load() {
		leave()
		return valueAhead{}, nil
	}
	epoch := db.exclEpoch.Load()
	vp, end, err := db.vlog.appendGroup(value, db.hlc.CreateSendOrLocalEvent())
	leave()
	if err != nil {
		return valueAhead{}, fmt.Errorf("flexdb: vlog append: %w", err)
	}
	if !db.cfg.OmitMemWalFsync {
		if err := db.vlog.syncThrough(end); err != nil {
			if db.exclEpoch.Load() != epoch {
				// Maintenance ran: the Put appends the value again.
				return valueAhead{}, nil
			}
			return valueAhead{}, fmt.Errorf("flexdb: vlog append: vlog: sync: %w", err)
		}
	}
	if testHookValueAhead != nil {
		testHookValueAhead()
	}
	return valueAhead{vp: vp, epoch: epoch, done: true}, nil
}

// testHookValueAhead, if set, runs after putValueAhead's fsync, holding
// no lock.
var testHookValueAhead func()

// sharedMergeOld reads key's value for sharedMerge, which holds the key
// lock. The read stripe it holds keeps the frozen memtable and the lower
// layer in place while it reads them, and no longer: the value it returns
// is the caller's to keep, and sharedMerge's VLOG fsync of the new value
// then holds no read stripe, which would hold up the flush's sweep and
// the Gets queued behind it.
func (db *FlexDB) sharedMergeOld(m *memtable, key string, h uint64) (oldVal []byte, exists bool, oldVtyp uint64, err error) {
	if v, ok, vt, err, done := db.sharedMergeOldFast(m, key, h); done {
		return v, ok, vt, err
	}
	const x = false
	db.stripeReads.Add(1)
	r := db.topMutRW.lockRead()
	defer db.topMutRW.unlockRead(r)
	kv, inMem := KV{}, false
	if !m.empty.Load() {
		kv, inMem = m.getKeyLocked(key, h)
	}
	if !inMem {
		if fz := db.frozen; fz != nil {
			kv, inMem = fz.get(key, x)
		}
	}
	if inMem {
		if kv.isTombstone() {
			return nil, false, 0, nil
		}
		val, vtyp, _, err := db.resolveVPtr(kv, x)
		if err != nil {
			return nil, false, 0, err
		}
		return val, true, vtyp, nil
	}
	val, found, vtyp, _, err := db.getPassthrough(key, x)
	if err != nil {
		return nil, false, 0, fmt.Errorf("flexdb: merge getPassthrough: %w", err)
	}
	return val, found, vtyp, nil
}

// sharedMergeOldFast is sharedMergeOld with no read stripe, as getFast:
// in the fast gate and registered, it reads m (its caller holds the key
// lock), then the frozen memtable of the set published, then the key's
// interval if cached or located. A frozen memtable dropped meanwhile was
// installed first, and is not reused while this is registered
// (split_lookup_newest). done is false if it could not answer.
func (db *FlexDB) sharedMergeOldFast(m *memtable, key string, h uint64) (oldVal []byte, exists bool, oldVtyp uint64, err error, done bool) {
	const x = false
	L := &db.topMutRW
	i := procHint() & L.stripeMask
	rs := &L.stripes[i]
	rs.fg.Add(1)
	defer rs.fg.Add(-1)
	if L.fastGate.Load() {
		return
	}
	e := db.mvcc.register(i)
	defer db.mvcc.unregister(i, e)
	kv, ok := KV{}, false
	if !m.empty.Load() {
		kv, ok = m.getKeyLocked(key, h)
	}
	if !ok {
		ms := db.mset.Load()
		if ms == nil {
			return
		}
		if fz := ms.frozen; fz != nil && fz != m {
			kv, ok = fz.get(key, x)
		}
	}
	if !ok {
		var handled bool
		if kv, ok, handled = db.lowerHit(key); !handled {
			if kv, ok, handled = db.lowerMiss(key); !handled {
				return
			}
		}
	}
	if !ok || kv.isTombstone() {
		return nil, false, 0, nil, true
	}
	val, vtyp, _, err := db.resolveVPtr(kv, x)
	if err != nil {
		return nil, false, 0, err, true
	}
	return val, true, vtyp, nil, true
}

// sharedCommitKeyLocked assigns kv its HLC, appends it to the MEMWAL,
// inserts it in the active memtable and counts it. Caller holds write
// stripe w and the key lock. spilled is as for logAppendRecord.
func (db *FlexDB) sharedCommitKeyLocked(w uint32, m *memtable, kv *KV, h uint64) (spilled bool, err error) {
	newState := kvToState(*kv)
	// Rule V1: reserve below the HLC before taking it.
	db.mvcc.reserve(w, db.hlc.Aload())
	kv.Hlc = db.hlc.CreateSendOrLocalEvent()
	if db.testHookApplied != nil {
		defer db.testHookApplied(kv.Hlc)
	}

	// WAL stores VPtr metadata for large values. The VLOG entry reaches
	// the OS before the WAL record does (beforeWALWrite).
	sc := &db.wscratch[w]
	var rec []byte
	rec, sc.buf = appendWalRecord(sc.buf, kv, m.memWalSeed.Load())
	spilled, err = m.logAppendRecord(rec)
	if err != nil {
		return false, fmt.Errorf("flexdb: append memwal key=%q: %w", kv.Key, err)
	}
	old, replaced := m.putKeyLocked(kv, h)
	if !replaced && db.belowMaybe.Load() && db.keyBloomMayExistLocked(kv.Key, false) {
		// The old version, if any, is below the active memtable: count
		// optimistically and correct at flush (pending_keystate.go).
		db.adjustKeyCounters(ksNotExists, newState)
		m.deferKeyLocked(kv.Key, h)
		return spilled, nil
	}
	oldState := ksNotExists
	if replaced {
		oldState = kvToState(old)
		db.noteAutoVacuumObsoleteKV(old, true, *kv)
	}
	db.adjustKeyCounters(oldState, newState)
	if oldState == ksNotExists {
		db.rememberNewKeyBloomLocked(kv.Key)
	}
	return spilled, nil
}

// sharedMerge is Merge for a caller that holds one write stripe. It holds
// a read stripe and the key lock from the read of the old value to the
// insert of the new one, so no other write to the key and no flush install
// comes between them.
func (db *FlexDB) sharedMerge(w uint32, key string, fn func(oldVal []byte, exists bool, oldVtyp uint64) (newVal []byte, write bool, doDelete bool, newVtyp uint64)) (hlc HLC, spilled bool, err error) {
	if err := validateUserKey(key); err != nil {
		return 0, false, err
	}
	m := db.mt
	h := memHash(key)
	mu := m.keyLock(h)
	mu.Lock()
	defer mu.Unlock()

	// The key lock keeps the old value: no other writer of the key runs
	// until the new one is in.
	oldVal, exists, oldVtyp, err := db.sharedMergeOld(m, key, h)
	if err != nil {
		return 0, false, err
	}

	newVal, write, doDelete, newVtyp := fn(oldVal, exists, oldVtyp)
	if write && doDelete {
		return 0, false, fmt.Errorf("flexdb: Merge callback returned both doWrite=true and doDelete=true; these are mutually exclusive")
	}
	if !write && !doDelete {
		return 0, false, nil
	}
	if doDelete {
		newVal, newVtyp = nil, 0
	}
	nkv, err := db.sharedBuildKV(m, key, h, newVal, newVtyp, doDelete, true, valueAhead{})
	if err != nil {
		return 0, false, err
	}
	spilled, err = db.sharedCommitKeyLocked(w, m, &nkv, h)
	return nkv.Hlc, spilled, err
}

// maybeKickAutoVacuum is the auto-vacuum trigger for the writers that run
// with readers going on, and for the flusher. It costs a write two atomic
// loads. When the deleted bytes pass the threshold, and the level of the
// last check that started nothing, one goroutine checks the whole trigger
// under a read stripe, stopping no one, and only if it holds takes the
// exclusive lock, which the vacuum then keeps until it is done.
func (db *FlexDB) maybeKickAutoVacuum() {
	if db.cfg.AutoVacuumPct <= 0 {
		return
	}
	d := atomic.LoadInt64(&db.autoVacuumDeletedBytes)
	n := db.autoVacuumDeferred.Load()
	deletedDue := d >= db.autoVacuumDeletedThresholdBytes() && d >= db.autoVacuumNextCheck.Load()
	// A write over a key that has a version only in FlexSpace is
	// counted at flush (pending_keystate.go), so the deferred writes
	// are a trigger of their own: checked as their number doubles.
	deferredDue := n >= db.autoVacuumNextDeferred.Load()
	if !deletedDue && !deferredDue {
		return
	}
	if !db.autoVacuumKick.CompareAndSwap(false, true) {
		return
	}
	go db.autoVacuumKicked(d, n)
}

func (db *FlexDB) autoVacuumKicked(d, n int64) {
	defer db.autoVacuumKick.Store(false)
	// Stop the writers, not the readers: the writers' deferred keys
	// are gathered as they stop (gatherWriteSlots).
	r := db.topMutRW.lockStopWriters()
	run := !db.closed && db.autoVacuumShouldRunShared()
	db.topMutRW.unlockStopWriters(r)
	if !run {
		// Look again once a tenth more is deleted, or twice as
		// many writes are deferred.
		db.autoVacuumNextCheck.Store(d + d/10 + 1)
		db.autoVacuumNextDeferred.Store(max(2*n, n+autoVacuumDeferredStep))
		return
	}
	if testHookAutoVacuumKicked != nil {
		testHookAutoVacuumKicked()
	}
	db.lockMaint()
	// A Close may have had the lock since the look above.
	if !db.closed && db.maybeStartAutoVacuumXLocked() {
		return // the vacuum lets the lock go
	}
	db.topMutRW.Unlock()
}

// testHookAutoVacuumKicked, when set, is called by autoVacuumKicked after
// its check with the writers stopped and before it takes the exclusive
// lock.
var testHookAutoVacuumKicked func()

// autoVacuumDeferredStep is the fewest deferred writes between two checks
// of the auto-vacuum trigger that they prompt.
const autoVacuumDeferredStep = 64

// autoVacuumShouldRunShared is autoVacuumShouldRunLocked for a caller
// that has stopped the writers, with readers going on.
func (db *FlexDB) autoVacuumShouldRunShared() bool {
	deleted := atomic.LoadInt64(&db.autoVacuumDeletedBytes)
	m := db.mt
	m.pendingMu.Lock()
	if len(m.pendingKS) != 0 && !m.flushCorrectedAny {
		db.resolvePendingKeyStatesLocked(m)
		deleted += m.pendingDelta.deletedBytes
	}
	m.pendingMu.Unlock()
	return db.autoVacuumRatioMet(deleted)
}
