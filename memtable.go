package yogadb

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"sync"
	"sync/atomic"

	"github.com/cespare/xxhash/v2"
	"github.com/glycerine/vfs"
)

// ====================== memtable ======================

type memtable struct {
	snapshot *activeSnapshot

	// backing in-memory ordered write buffer: memShardCount keyStable
	// sub-tables, a key assigned to one by its hash, with one index over
	// all of them for ordered reads (memtable_shard.go).
	shards []*memShard

	// mv gives the version floor, at or below every snapshot a reader of
	// this memtable has or will take: keyStable.setHV drops the versions
	// no such snapshot can see. Its sub-tables' unlinked versions wait
	// out its grace periods before reuse. Never nil.
	mv *mvccState
	// deferredOut, if set, counts the writes deferKeyLocked records
	// (FlexDB.autoVacuumDeferred).
	deferredOut *atomic.Int64

	ordMu    sync.Mutex   // serializes rebuilds of ord by readers
	ord      []memOrdEnt  // every key, in ascending key order
	ordDirty atomic.Bool  // keys were added since ord was built
	ordTail  []memOrdKey  // scratch
	ordHints []memOrdHint // scratch: the heads of the new keys
	ordHLCs  []HLC        // scratch: the HLCs of the new keys
	// scratch for putBatchX, which runs with exclusive access
	batchHashes []uint64
	batchSlots  []uint32
	batchOrder  []int32 // putBatchX: the batch's puts, by shard
	batchRes    []memPutResult
	// ordSorted counts the keys that ensureOrdered has put through a
	// comparison sort. Keys that arrive in ascending order need none.
	ordSorted  int
	ordScratch []memOrdKey // scratch

	// bulk is used only for pristine initial batch loads. It
	// avoid per-key sorted-table insertion until a read requires materialization or
	// Sync streams the sorted entries directly to FlexSpace.
	bulk bulkIngestBuilder

	memWalFD          vfs.File // FLEXDB.MEMWAL
	memWalBuf         []byte
	memWalEncodeBuf   []byte
	memWalWriteOffset int64
	// The generation the MEMWAL file holds now: the timestamp in its
	// header, and memWalSeedOf it, which every record's checksum frame
	// carries and starts from. Set only while no writer runs.
	memWalTS   uint64
	memWalSeed atomic.Uint32
	// Whether everything written to the MEMWAL file is durable:
	// walWrites counts the writes to it (and each time another file is
	// put in its place), walSyncedAt is walWrites+1 as it was read
	// before the last fsync that succeeded. Equal to walWrites+1 now:
	// nothing was written since that fsync began (walIsSynced). A
	// rotation then has no fsync to do (rule W2). Zero, as a new
	// memtable has them, says not synced.
	walWrites   atomic.Uint64
	walSyncedAt atomic.Uint64
	vtypArena   []byte

	memWalMut sync.Mutex
	size      atomic.Int64 // approximate bytes in this memtable
	vtypMu    sync.Mutex   // guards vtypArena among concurrent writers

	// The MEMWAL buffer while concurrent writers may run
	// (memtable_shared.go): walTail is its length, and walSpill, guarded
	// by memWalMut, holds what did not fit.
	walTail   atomic.Int64
	walSpill  []byte
	walShared bool // walTail, not len(memWalBuf), is the length

	// What concurrent writers keep per key partition (memtable_shared.go).
	wslots      [memShardCount]memWriteSlot
	wslotsDirty atomic.Bool
	empty       atomic.Bool // true when memtable has no data (freshly created or flushed+cleared)
	// clearGen counts clearData: with the memtable's identity it names
	// one filling of it, for a Sync to tell whether the writes it
	// started with are still in a memtable (syncShared). Under flushMu.
	clearGen uint64

	// metric to update for observability
	memWalBytesWritten *int64 // points to FlexDB.WALBytesWritten (nil if standalone)
	memWalFsyncs       *int64 // points to FlexDB.MemWALFsyncs (nil if standalone)

	// beforeWALWrite, if set, runs before buffered WAL records are written
	// to the file. FlexDB uses it to push buffered VLOG entries to the OS
	// first, so a WAL record never references VLOG bytes that were lost.
	beforeWALWrite func() error

	// Keys counted optimistically for the live-key counters, corrected at
	// flush; see pending_keystate.go. Appended under the exclusive FlexDB
	// lock; pendingResolved/pendingDelta are guarded by pendingMu.
	pendingKS       []string
	pendingW        []keyState // state of the version below each resolved key
	pendingMu       sync.Mutex
	pendingResolved int
	pendingDelta    keyCountDelta

	// immutable is set while this is the frozen memtable.
	immutable atomic.Bool

	// rolledBack: the WriteTx that filled this memtable rolled back, and
	// the memtable was swapped out with its versions in it
	// (rollbackShared). Set before the transaction ends, which is what
	// raises the watermark above those versions: a reader that finds one
	// of them at or below a watermark it read has read it after this was
	// set, and takes the memtable as holding nothing (memGetIn). Cleared
	// when the memtable is reused, after a grace period (takeSpare).
	rolledBack atomic.Bool

	// Progress of a chunked flush of this memtable while it is frozen:
	// entries with keys <= flushThrough are in FlexSpace.
	flushThrough string
	flushAny     bool

	// Flush progress of the deferred corrections (keys <= Through applied),
	// so a retried flush after a failure does not apply them twice.
	flushCorrectedThrough string
	flushCorrectedAny     bool
}

// newMemtable makes a memtable with the MVCC state mv, which must not be
// nil: a database's memtables share its own (FlexDB.newMemtable).
func newMemtable(memWalFD vfs.File, mv *mvccState) *memtable {
	mt := &memtable{
		mv:                mv,
		memWalFD:          memWalFD,
		memWalBuf:         make([]byte, 0, memtableWalBufCap),
		memWalWriteOffset: memWalHeaderSize,
	}
	mt.initShards()
	mt.empty.Store(true)
	return mt
}

func (m *memtable) resetBacking(x bool) {
	if m.shards == nil {
		m.initShards()
	} else {
		m.clearShards(x)
	}
}

// called with db write lock held.
func (m *memtable) reset() {
	const x = true
	m.clearData(x)
}

func (m *memtable) clearData(x bool) {
	m.clearGen++
	m.resetBacking(x)
	m.vtypArena = nil
	m.empty.Store(true)
	m.size.Store(0)
	m.resetWriteSlots()
	m.bulk.reset()
	m.resetPendingKeyStatesLocked()
	m.flushThrough = ""
	m.flushAny = false
}

func (m *memtable) activeLen() int64 {
	return m.shardsLen()
}

func (m *memtable) vtypBytes(vtyp uint64) []byte {
	if vtyp == 0 {
		return nil
	}
	start := len(m.vtypArena)
	m.vtypArena = append(m.vtypArena, 0, 0, 0, 0, 0, 0, 0, 0)
	putUint64(m.vtypArena[start:start+8], vtyp)
	return m.vtypArena[start : start+8]
}

// caller should set m.empty to false after calling put()
// (e.g. db.go:165 in Batch.Commit)
// Returns the previous KV for the same key and whether it was replaced.
func (m *memtable) put(kv KV, x bool) (KV, bool) {
	old, replaced, freed := m.putBacking(kv, x)
	d := int64(kvSizeApprox(&kv) - freed) // keyStable keeps the old version
	if m.size.Add(d) <= 0 {
		panicf("bad: memtable with some content should have size(%v) > 0", m.size.Load())
	}
	return old, replaced
}

func (m *memtable) floorHLC() HLC {
	return HLC(m.mv.floor.Load())
}

// keptAbove is for a writer that replaced old with the floor at floor: if
// old is above the floor, setHV kept every version, and the floor has to
// move before any of them can go.
func (m *memtable) keptAbove(replaced bool, old KV, floor HLC) {
	if replaced && old.Hlc > floor {
		m.mv.noteKept()
	}
}

// putBacking puts kv; freed is as for keyStable.setHV.
func (m *memtable) putBacking(kv KV, x bool) (old KV, replaced bool, freed int) {
	return m.shardsPut(kv, x)
}

func (m *memtable) putBulk(kv KV) (KV, bool) {
	m.bulk.appendBatch([]KV{kv}, slottedInlineValueAliasesKey(kv))
	m.size.Store(m.bulk.size)
	if m.bulk.size <= 0 {
		panicf("bad: memtable with some content should have size(%v) > 0", m.bulk.size)
	}
	return KV{}, false
}

func (m *memtable) appendBulkBatch(kvs []KV, valuesAliasKeys bool) {
	m.bulk.appendBatch(kvs, valuesAliasKeys)
	m.size.Store(m.bulk.size)
	if m.bulk.size <= 0 {
		panicf("bad: memtable with some content should have size(%v) > 0", m.bulk.size)
	}
}

func (m *memtable) appendBulkValueIsKeyBatch(keys []string, hlc HLC) {
	m.bulk.appendValueIsKeyBatch(keys, hlc)
	m.size.Store(m.bulk.size)
	if m.bulk.size <= 0 {
		panicf("bad: memtable with some content should have size(%v) > 0", m.bulk.size)
	}
}

func (m *memtable) materializeBulk() {
	if m.bulk.count == 0 {
		return
	}
	const x = true
	for si := range m.bulk.segments {
		seg := &m.bulk.segments[si]
		for i, n := 0, seg.len(); i < n; i++ {
			m.putBacking(seg.kv(i), x)
		}
	}
	m.bulk.reset()
}

func (m *memtable) get(key string, x bool) (KV, bool) {
	if m.snapshot != nil {
		kv, ok := m.snapshot.mustSeek(key, false, false)
		return kv, ok && kv.Key == key
	}
	if kv, ok := m.bulk.get(key); ok {
		return kv, true
	}
	return m.shardsGet(key, x)
}

// getVis is get for Get, as keyStable.getVisH: the newest version if at
// or below vis, else, after snap, the newest at or below the snapshot S it
// returns. S is 0 if snap was not called.
func (m *memtable) getVis(key string, vis HLC, snap func() HLC, x bool) (kv KV, ok bool, S HLC) {
	if m.snapshot != nil || m.bulk.count != 0 {
		if kv, ok = m.get(key, x); ok && kv.Hlc > vis {
			S = snap()
			kv, ok = m.getAt(key, S, x)
		}
		return kv, ok, S
	}
	h := xxhash.Sum64String(key)
	// Nobody writes an immutable memtable, so its readers need no lock.
	return m.shards[memShardOf(h)].ks.getVisH(key, h, vis, snap, x || m.immutable.Load())
}

// getAt is get for a reader with snapshot S: key's newest version at or
// below S. An active snapshot keeps one version.
func (m *memtable) getAt(key string, S HLC, x bool) (KV, bool) {
	if m.snapshot != nil {
		return m.get(key, x)
	}
	if kv, ok := m.bulk.get(key); ok {
		return kv, true
	}
	h := xxhash.Sum64String(key)
	// Nobody writes an immutable memtable, so its readers need no lock.
	return m.shards[memShardOf(h)].ks.getAtH(key, h, S, x || m.immutable.Load())
}

func (m *memtable) ascend(start string, x bool, fn func(KV) bool) {
	if m.snapshot != nil {
		m.snapshot.walk(start, false, fn)
		return
	}
	m.shardsAscend(start, x, fn)
}

func (m *memtable) scan(x bool, fn func(KV) bool) {
	if m.snapshot != nil {
		m.snapshot.walk("", false, fn)
		return
	}
	m.shardsAscend("", x, fn)
}

func (m *memtable) reverse(x bool, fn func(KV) bool) {
	if m.snapshot != nil {
		m.snapshot.walk("", true, fn)
		return
	}
	m.shardsReverse(x, fn)
}

// seekGE returns the first key >= target (> target if strict) with a
// version at or below S, at that version. An active snapshot keeps one
// version, the newest.
func (m *memtable) seekGE(target string, strict bool, x bool, S HLC) (KV, bool) {
	if m.snapshot != nil {
		return m.snapshot.mustSeek(target, strict, false)
	}
	return m.shardsSeekGE(target, strict, x, S)
}

// seekLE is seekGE's mirror: the last key <= target (< target if strict).
func (m *memtable) seekLE(target string, strict bool, x bool, S HLC) (KV, bool) {
	if m.snapshot != nil {
		return m.snapshot.mustSeek(target, strict, true)
	}
	return m.shardsSeekLE(target, strict, x, S)
}

func (m *memtable) logAppend(kv KV) error {
	m.memWalMut.Lock()
	defer m.memWalMut.Unlock()
	return m.logAppendKVLocked(kv)
}

func (m *memtable) logAppendKVLocked(kv KV) error {
	g := GreenMEMWAL_KV{
		WalRecordType: MEMWAL_KV,
		VptrLength:    kv.Vptr.Length,
		VptrOffset:    kv.Vptr.Offset,
		Hlc:           int64(kv.Hlc),
		Key:           kv.Key,
		InlineVal:     kv.Value,
	}
	return m.logAppendGreenLocked(&g)
}

func (m *memtable) logAppendWalRecordType(recordType int32) error {
	m.memWalMut.Lock()
	defer m.memWalMut.Unlock()
	return m.logAppendWalRecordTypeLocked(recordType)
}

func (m *memtable) logAppendWalRecordTypeLocked(recordType int32) error {
	g := GreenMEMWAL_KV{WalRecordType: recordType}
	return m.logAppendGreenLocked(&g)
}

func (m *memtable) logAppendGreenLocked(g *GreenMEMWAL_KV) error {
	payload := g.appendCompactPayload(m.memWalEncodeBuf[:0])
	m.memWalEncodeBuf = payload
	return m.logAppendPayloadLocked(payload)
}

func (m *memtable) logAppendBatchLocked(kvs []KV, valueIsKey bool) (bool, error) {
	var hlc HLC
	if len(kvs) > 0 {
		hlc = kvs[0].Hlc
	}
	var payloadSize int
	if valueIsKey {
		payloadSize = compactBatchHLCValueIsKeyPayloadSize(kvs, hlc)
	} else {
		payloadSize = compactBatchHLCPayloadSize(kvs, hlc)
	}
	recordSize := msgpackByteSliceFrameSize(payloadSize) + msgpackByteSliceFrameSize(8)
	if recordSize >= memtableWalBufCap {
		return false, nil
	}
	if cap(m.memWalEncodeBuf) < payloadSize {
		m.memWalEncodeBuf = make([]byte, 0, payloadSize)
	}
	var payload []byte
	if valueIsKey {
		payload = appendCompactBatchHLCValueIsKeyPayload(m.memWalEncodeBuf[:0], kvs, hlc)
	} else {
		payload = appendCompactBatchHLCPayload(m.memWalEncodeBuf[:0], kvs, hlc)
	}
	m.memWalEncodeBuf = payload
	return true, m.logAppendPayloadLocked(payload)
}

func (m *memtable) logAppendPayloadLocked(payload []byte) error {
	recordSize := msgpackByteSliceFrameSize(len(payload)) + msgpackByteSliceFrameSize(8)
	if recordSize >= memtableWalBufCap {
		return fmt.Errorf("memtable WAL record too large: size %d, max %d", recordSize, memtableWalBufCap-1)
	}
	if len(m.memWalBuf)+recordSize >= memtableWalBufCap {
		if err := m.logFlushLocked(); err != nil {
			return err
		}
	}
	m.memWalBuf = appendMsgpackByteSlice(m.memWalBuf, payload)
	m.memWalBuf = appendMemWalCRCFrame(m.memWalBuf, payload, m.memWalSeed.Load())
	return nil
}

func msgpackByteSliceFrameSize(n int) int {
	switch {
	case n <= 0xff:
		return 2 + n
	case n <= 0xffff:
		return 3 + n
	default:
		return 5 + n
	}
}

func appendMsgpackByteSlice(dst []byte, b []byte) []byte {
	switch n := len(b); {
	case n <= 0xff:
		dst = append(dst, bin8, byte(n))
	case n <= 0xffff:
		dst = append(dst, bin16, byte(n>>8), byte(n))
	default:
		dst = append(dst, bin32, byte(n>>24), byte(n>>16), byte(n>>8), byte(n))
	}
	return append(dst, b...)
}

// walWrote notes a write to the MEMWAL file, before it is made.
func (m *memtable) walWrote() { m.walWrites.Add(1) }

// walMark is taken before an fsync of the MEMWAL file and given to
// walSyncedTo when it has succeeded: a write that came in meanwhile, which
// the fsync may not cover, leaves the file not synced.
func (m *memtable) walMark() uint64 { return m.walWrites.Load() + 1 }

func (m *memtable) walSyncedTo(mark uint64) { m.walSyncedAt.Store(mark) }

// walIsSynced reports whether everything written to the MEMWAL file is
// durable: no write since its last fsync began.
func (m *memtable) walIsSynced() bool { return m.walSyncedAt.Load() == m.walWrites.Load()+1 }

func (m *memtable) logFlushLocked() error {
	if len(m.memWalBuf) == 0 {
		return nil
	}
	if m.beforeWALWrite != nil {
		if err := m.beforeWALWrite(); err != nil {
			return fmt.Errorf("memtable WAL pre-write hook: %w", err)
		}
	}
	m.walWrote()
	nw, err := m.memWalFD.WriteAt(m.memWalBuf, m.memWalWriteOffset)
	if err != nil {
		return fmt.Errorf("memtable WAL write offset=%d len=%d: %w", m.memWalWriteOffset, len(m.memWalBuf), err)
	}
	if nw != len(m.memWalBuf) {
		return fmt.Errorf("memtable WAL short write offset=%d: wrote %d bytes, want %d",
			m.memWalWriteOffset, nw, len(m.memWalBuf))
	}
	m.memWalWriteOffset += int64(nw)
	if m.memWalBytesWritten != nil {
		atomic.AddInt64(m.memWalBytesWritten, int64(nw))
	}
	m.memWalBuf = m.memWalBuf[:0]
	return nil
}

func (m *memtable) logFlush() error {
	m.memWalMut.Lock()
	defer m.memWalMut.Unlock()
	return m.logFlushLocked()
}

// logSyncLocked flushes any buffered WAL data and fdatasyncs the WAL file.
// Caller must hold m.memWalMut.
func (m *memtable) logSyncLocked() error {
	if err := m.logFlushLocked(); err != nil {
		return err
	}
	mark := m.walMark()
	if err := m.memWalFD.SyncData(); err != nil {
		return fmt.Errorf("memtable WAL sync: %w", err)
	}
	m.walSyncedTo(mark)
	if m.memWalFsyncs != nil {
		atomic.AddInt64(m.memWalFsyncs, 1)
	}
	return nil
}

func (m *memtable) logSync() error {
	m.memWalMut.Lock()
	defer m.memWalMut.Unlock()
	return m.logSyncLocked()
}

func (m *memtable) logTimestamp() (uint64, error) {
	var buf [memWalHeaderSize]byte
	n, err := m.memWalFD.ReadAt(buf[:], 0)
	if err != nil && err != io.EOF {
		return 0, fmt.Errorf("memtable WAL read header timestamp: %w", err)
	}
	if n == memWalHeaderSize && memWalHeaderValid(buf[:]) {
		return binary.BigEndian.Uint64(buf[:8]), nil
	}
	return 0, nil
}

const memWalHeaderSize = 20

func memWalHeaderValid(buf []byte) bool {
	return len(buf) >= memWalHeaderSize &&
		crc32.Checksum(buf[:16], crc32cTable) == binary.LittleEndian.Uint32(buf[16:20])
}

// memWalSeedOf is the seed of a MEMWAL generation whose header has
// timestamp ts: each record's checksum frame is the CRC32C of the 8-byte
// big-endian ts followed by the payload, and then the seed itself.
func memWalSeedOf(ts uint64) uint32 {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], ts)
	return crc32.Checksum(b[:], crc32cTable)
}

// appendMemWalCRCFrame appends a record's checksum frame for payload, of
// the generation with seed.
func appendMemWalCRCFrame(dst, payload []byte, seed uint32) []byte {
	var c [8]byte
	binary.LittleEndian.PutUint32(c[0:4], crc32.Update(seed, crc32cTable, payload))
	binary.LittleEndian.PutUint32(c[4:8], seed)
	return appendMsgpackByteSlice(dst, c[:])
}

// logAdoptGeneration makes the generation whose header the MEMWAL file
// already has this memtable's, and writes nothing: for the file retired
// at the last rotation (recycleFrozenMemWAL), which was given the header
// of a new generation, with tree version 0, and synced then, and which
// nothing has written to since. None of the records in it is of that
// generation: recovery replays none of them, and the records to come
// overwrite them in place. It reports false, and changes nothing, if the
// header is not whole or its tree version is not 0.
func (m *memtable) logAdoptGeneration() (bool, error) {
	var buf [memWalHeaderSize]byte
	n, err := m.memWalFD.ReadAt(buf[:], 0)
	if err != nil && err != io.EOF {
		return false, fmt.Errorf("memtable WAL read header to adopt: %w", err)
	}
	if n != memWalHeaderSize || !memWalHeaderValid(buf[:]) || binary.LittleEndian.Uint64(buf[8:16]) != 0 {
		return false, nil
	}
	ts := binary.BigEndian.Uint64(buf[:8])
	m.memWalWriteOffset = memWalHeaderSize
	m.memWalBuf = m.memWalBuf[:0]
	m.memWalTS = ts
	m.memWalSeed.Store(memWalSeedOf(ts))
	m.walSyncedTo(m.walMark())
	return true, nil
}

// logTruncateWithVersion empties the MEMWAL file and starts a new
// generation in it (logStartGeneration). Opening and closing the database
// do this, and so does a checkpoint for a snapshot, whose files must be
// exactly the data.
func (m *memtable) logTruncateWithVersion(timestamp, treeVersion uint64) error {
	return m.logStartGeneration(timestamp, treeVersion, true)
}

// logRestartWithVersion starts a new generation in the MEMWAL file
// without shrinking it: later records overwrite the earlier generations'
// in place, so the file need not allocate blocks again and an fdatasync
// has no metadata to write. Recovery stops at the first record not of the
// generation in the header.
func (m *memtable) logRestartWithVersion(timestamp, treeVersion uint64) error {
	return m.logStartGeneration(timestamp, treeVersion, false)
}

func (m *memtable) logRestartSyncWithVersion(timestamp, treeVersion uint64) error {
	if err := m.logRestartWithVersion(timestamp, treeVersion); err != nil {
		return err
	}
	return m.logSyncHeader()
}

// logStartGeneration writes the 20-byte header of a new generation:
// [8-byte timestamp BE][8-byte treeVersion LE][4-byte CRC32C(first 16 bytes)].
// The timestamp is made larger than the file's last one, so no record
// already in the file belongs to the new generation.
func (m *memtable) logStartGeneration(timestamp, treeVersion uint64, truncate bool) error {
	m.walWrote()
	if truncate {
		if err := m.memWalFD.Truncate(0); err != nil {
			return fmt.Errorf("memtable WAL truncate: %w", err)
		}
	}
	if timestamp <= m.memWalTS {
		timestamp = m.memWalTS + 1
	}
	var buf [memWalHeaderSize]byte
	binary.BigEndian.PutUint64(buf[:8], timestamp)
	binary.LittleEndian.PutUint64(buf[8:16], treeVersion)
	binary.LittleEndian.PutUint32(buf[16:20], crc32.Checksum(buf[:16], crc32cTable))
	nw, err := m.memWalFD.WriteAt(buf[:], 0)
	if err != nil {
		return fmt.Errorf("memtable WAL write header: %w", err)
	}
	if nw != len(buf) {
		return fmt.Errorf("memtable WAL header short write: wrote %d bytes, want %d", nw, len(buf))
	}
	m.memWalWriteOffset = memWalHeaderSize
	if m.memWalBytesWritten != nil {
		atomic.AddInt64(m.memWalBytesWritten, memWalHeaderSize)
	}
	m.memWalBuf = m.memWalBuf[:0]
	m.memWalTS = timestamp
	m.memWalSeed.Store(memWalSeedOf(timestamp))
	return nil
}

func (m *memtable) logTruncateSyncWithVersion(timestamp, treeVersion uint64) error {
	if err := m.logTruncateWithVersion(timestamp, treeVersion); err != nil {
		return err
	}
	return m.logSyncHeader()
}

// logSyncHeader makes a new generation's header durable.
func (m *memtable) logSyncHeader() error {
	mark := m.walMark()
	if err := m.memWalFD.SyncData(); err != nil {
		return fmt.Errorf("memtable WAL sync truncated header: %w", err)
	}
	m.walSyncedTo(mark)
	if m.memWalFsyncs != nil {
		atomic.AddInt64(m.memWalFsyncs, 1)
	}
	return nil
}

// logTreeVersion returns the tree PersistentVersion from a 20-byte WAL header.
// Returns 0 for a missing or corrupt 20-byte header.
func (m *memtable) logTreeVersion() (uint64, error) {
	var buf [memWalHeaderSize]byte
	n, err := m.memWalFD.ReadAt(buf[:], 0)
	if err != nil && err != io.EOF {
		return 0, fmt.Errorf("memtable WAL read header tree version: %w", err)
	}
	if n == memWalHeaderSize && memWalHeaderValid(buf[:]) {
		return binary.LittleEndian.Uint64(buf[8:16]), nil
	}
	return 0, nil
}

// memWalDataOffset returns the byte offset where KV entries start (after the header).
func (m *memtable) memWalDataOffset() int64 {
	return memWalHeaderSize
}

func (m *memtable) memWalSize() (int64, error) {
	fi, err := m.memWalFD.Stat()
	if err != nil {
		return 0, fmt.Errorf("memtable WAL stat: %w", err)
	}
	return fi.Size(), nil
}

// An inline flush advances a no-redo CoW checkpoint while later writes
// may still append to the same WAL. Keep the whole segment
// replayable until the next complete checkpoint replaces its header.
func (m *memtable) markInlineReplay() error {
	var header [memWalHeaderSize]byte
	if err := readAtFull(m.memWalFD, header[:], 0, "inline MEMWAL header"); err != nil {
		return err
	}
	clear(header[8:16])
	binary.LittleEndian.PutUint32(header[16:], crc32.Checksum(header[:16], crc32cTable))
	m.walWrote()
	if err := writeAtFull(m.memWalFD, header[:], 0, "inline MEMWAL replay boundary"); err != nil {
		return err
	}
	return m.memWalFD.SyncData()
}
