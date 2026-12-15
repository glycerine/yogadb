package yogadb

// vlog.go - Append-only value log for large-value separation (WiscKey-style).
//
// Values larger than vlogInlineThreshold are stored in the VLOG file instead of
// inline in FlexSpace. This reduces write amplification: large values are written
// once to VLOG and never rewritten by FlexSpace GC, compaction, or interval rewrites.
//
// On-disk layout:
//   {db_dir}/VLOG - append-only file of value entries
//
// Each VLOG entry is a 38-byte header and the value's stored bytes,
// compressed or raw; vlog_codec.go has the layout and the CompressCodec
// values. Every put of a large value appends a new entry: values are not
// deduplicated.
//
// The HLC in a VLOG entry header is NOT authoritative: the HLC of a
// key-value pair lives in the KV128 encoding in FLEXSPACE.KV.SLOT_BLOCKS
// (and in the memtable/WAL before flush), and VacuumVLOG uses that one
// when it rewrites entries.
//
// The header has its own CRC, so it (HLC, lengths, codec and the value
// CRCs) can be validated without reading the value bytes.
//
// The KV encoding in FlexSpace stores a "value pointer" (VPtr) instead of inline
// value bytes when the value is in VLOG. VPtr is 16 bytes: 8-byte offset + 8-byte length.

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"sync"
	///"os"
	"sync/atomic"

	"github.com/glycerine/vfs"
)

const (
	// Values <= than this threshold remain inline with their key in FlexSpace.
	// Values larger than this threshold are stored in the VLOG file.
	// 64 bytes balances scan performance (small values inline) vs write
	// amplification (large values written once to VLOG, never rewritten).
	vlogInlineThreshold = 64

	// VPtr size in kv128 encoding: 8-byte offset + 8-byte length
	vptrSize = 16
)

// VPtr is a pointer to a value stored in the VLOG file.
type VPtr struct {
	Offset uint64 // byte offset in VLOG file
	Length uint64 // value length in bytes
}

func (vp VPtr) encode(buf []byte) {
	binary.LittleEndian.PutUint64(buf[0:8], vp.Offset)
	binary.LittleEndian.PutUint64(buf[8:16], vp.Length)
}

func decodeVPtr(buf []byte) VPtr {
	return VPtr{
		Offset: binary.LittleEndian.Uint64(buf[0:8]),
		Length: binary.LittleEndian.Uint64(buf[8:16]),
	}
}

// valueLog is an append-only log for storing large values.
type valueLog struct {
	// codec stores new values; vlogDefaultCodec unless a test changes it.
	codec CompressCodec

	vfs vfs.FS
	fd  vfs.File
	mu  sync.Mutex // protects writes (appends are serialized)
	// raFree: read-ahead buffers for iterators to reuse.
	raFree vlogRAFree
	// minCompress: values shorter than this are stored uncompressed
	// (Config.VLOGMinCompressBytes).
	minCompress int
	// level is codec's encoder level (Config.VLOGCompression): 0 its
	// fastest, 1 its middle, 2 its strongest.
	level uint8
	tail  int64 // next write offset (logical end: file size + len(wbuf))

	// wbuf buffers single-entry appends (Put) so each one does not cost a
	// pwrite syscall. wbuf holds the entries for file offsets
	// [wbufOff, tail). It is written out (flushBufLocked) before any fsync,
	// before batch or very large appends, on close, and - via hooks installed
	// by FlexDB - before any memtable WAL write and any FlexSpace sync, so no
	// persisted VPtr can reference bytes that never reached the OS.
	// wbufOff only grows; data below it is always in the file, so readers
	// check it lock-free and take mu only for offsets that may be buffered.
	// Writers mutate wbuf holding mu, or holding the exclusive FlexDB lock
	// (x == true) which excludes all readers.
	wbuf    []byte
	wbufOff atomic.Int64

	// gen changes whenever the file behind fd is replaced (reopen), so a
	// scan's readahead buffer never serves bytes from a previous file.
	gen atomic.Int64

	// Group commit for concurrent writers (appendGroupSync): every
	// byte below syncedTo has been fsynced, and syncMu, taken before mu,
	// lets one fsync run at a time. syncedTo is reset when the file is
	// replaced, and each time the exclusive FlexDB lock is released.
	syncMu   sync.Mutex
	syncedTo atomic.Int64

	batchBuf    []byte
	batchStored [][]byte
	batchCodecs []CompressCodec
	batchCRCs   [][2]uint32 // valCRC, rawCRC
	batchArenas [][]byte    // per compressing worker
	batchRel    []int64     // packBatch: entry offsets in a worker's buffer
	compBuf     []byte      // compressed bytes of a single append

	// A batch commit's fsync, run in the background while the commit goes
	// on (startSync), and its result (waitSync). An error stays: a failed
	// fsync leaves the file's durability unknown.
	syncWaitMu  sync.Mutex
	syncPending bool
	syncResult  chan error
	syncErr     error
	// writeEnd: the end of the entries a batch commit is writing in the
	// background (startWrite), 0 if none; they are in the file once
	// waitSync has its result, and only then does wbufOff pass them. A
	// reader trusts every byte below wbufOff to be in the file: a scan's
	// readahead reads a window up to it. A read of one entry, which reads
	// up to its longest possible extent, stops at writeStart. writing is
	// writeEnd != 0, for those readers, and for the appends that must
	// wait for that write before they move wbufOff.
	writeEnd   int64
	writeStart atomic.Int64 // where that write begins, while writing
	writing    atomic.Bool

	// The file's memory mapping for reads (vlog_mmap.go): mapIdent is
	// the vl.fd it may map (zero: none), mapping the current one, mapMu
	// held to replace it.
	mapIdent fileIdent
	mapping  atomic.Pointer[vlogMap]
	mapMu    sync.Mutex

	// Write-byte counter (accessed atomically)
	VLOGBytesWritten int64
	VLOGFsyncs       int64
}

// openValueLog opens or creates the VLOG file.
func openValueLog(path string, fs vfs.FS) (*valueLog, error) {
	//fd, err := fs.OpenFile(path, os.O_RDWR|os.O_CREATE, 0644)
	fd, err := fs.OpenReadWrite(path, vfs.WriteCategoryUnspecified)

	if err != nil {
		return nil, fmt.Errorf("vlog: open %s: %w", path, err)
	}
	fi, err := fd.Stat()
	if err != nil {
		fd.Close()
		return nil, fmt.Errorf("vlog: stat %s: %w", path, err)
	}
	vl := &valueLog{
		codec: vlogDefaultCodec,
		vfs:   fs,
		fd:    fd,
		tail:  fi.Size(),
	}
	vl.startMapping(fd)
	vl.wbufOff.Store(vl.tail)
	vl.gen.Store(vlogGenCounter.Add(1))
	return vl, nil
}

// vlogGenCounter hands out valueLog.gen values, unique across valueLog
// objects in the process.
var vlogGenCounter atomic.Int64

// vlogWriteBufCap bounds the single-entry append buffer.
const vlogWriteBufCap = 1 << 20

// flushBuf writes any buffered entries to the file (no fsync).
func (vl *valueLog) flushBuf() error {
	vl.mu.Lock()
	defer vl.mu.Unlock()
	return vl.flushBufLocked()
}

// flushBufLocked writes buffered entries to the file. Caller holds mu or the
// exclusive FlexDB lock.
func (vl *valueLog) flushBufLocked() error {
	if len(vl.wbuf) == 0 {
		return nil
	}
	off := vl.wbufOff.Load()
	if err := writeAtFull(vl.fd, vl.wbuf, off, "vlog buffered"); err != nil {
		return err
	}
	vl.wbufOff.Store(off + int64(len(vl.wbuf)))
	vl.wbuf = vl.wbuf[:0]
	return nil
}

// readAt fills buf from file offset off, serving entries that are still
// in the append buffer. Safe for concurrent readers.
func (vl *valueLog) readAt(buf []byte, off int64, what string) error {
	if off+int64(len(buf)) <= vl.wbufOff.Load() {
		return vl.readFile(buf, off, what)
	}
	vl.mu.Lock()
	if ok := vl.copyFromBufLocked(buf, off); ok {
		vl.mu.Unlock()
		return nil
	}
	vl.mu.Unlock()
	return vl.readFile(buf, off, what)
}

// readAtLocked is readAt for callers that already hold mu (or the exclusive
// FlexDB lock).
func (vl *valueLog) readAtLocked(buf []byte, off int64, what string) error {
	if vl.copyFromBufLocked(buf, off) {
		return nil
	}
	return vl.readFile(buf, off, what)
}

// readUpTo is readAt for a read that may run past the end of the log: it
// fills buf from off up to the log's end (including bytes still in the
// append buffer) and returns how many bytes it read. A reader that knows
// only an upper bound of an entry's length reads that much.
func (vl *valueLog) readUpTo(buf []byte, off int64, what string) (int, error) {
	if off+int64(len(buf)) <= vl.wbufOff.Load() {
		return len(buf), vl.readFile(buf, off, what)
	}
	vl.mu.Lock()
	defer vl.mu.Unlock()
	return vl.readUpToLocked(buf, off, what)
}

func (vl *valueLog) readUpToLocked(buf []byte, off int64, what string) (int, error) {
	end := vl.tail
	if vl.writing.Load() {
		// A batch's entries, from writeStart, are still being written
		// (startWrite): not in the file yet.
		end = min(end, vl.writeStart.Load())
	}
	n := min(int64(len(buf)), max(end-off, 0))
	buf = buf[:n]
	fileEnd := off + n
	if ws := vl.wbufOff.Load(); len(vl.wbuf) > 0 && off+n > ws {
		from := max(off, ws)
		fileEnd = from
		copy(buf[from-off:], vl.wbuf[from-ws:])
	}
	if fileEnd > off {
		if err := vl.readFile(buf[:fileEnd-off], off, what); err != nil {
			return 0, err
		}
	}
	return int(n), nil
}

func (vl *valueLog) copyFromBufLocked(buf []byte, off int64) bool {
	start := vl.wbufOff.Load()
	if len(vl.wbuf) == 0 || off < start {
		return false
	}
	rel := off - start
	if rel+int64(len(buf)) > int64(len(vl.wbuf)) {
		return false
	}
	copy(buf, vl.wbuf[rel:])
	return true
}

// append writes a value to the VLOG and returns a VPtr.
// Does NOT fsync - caller must call sync() when durability is needed.
// Thread-safe (serialized by mu).
func (vl *valueLog) append(value []byte, hlc HLC) (VPtr, error) {
	vl.mu.Lock()
	defer vl.mu.Unlock()
	return vl.appendLocked(value, hlc)
}

// appendLocked appends a value while mu is already held.
func (vl *valueLog) appendLocked(value []byte, hlc HLC) (VPtr, error) {
	if vl.writing.Load() {
		// A batch's entries are being written below the tail: wbufOff
		// may pass them only once they are in the file (waitSync).
		if err := vl.waitSync(); err != nil {
			return VPtr{}, err
		}
	}
	var stored []byte
	var codec CompressCodec
	c, lvl := vl.codecFor(len(value))
	vl.compBuf, stored, codec = vlogStore(vl.compBuf[:0], value, c, lvl)
	valCRC, rawCRC := vlogCRCs(value, stored, codec)
	if cap(vl.compBuf) > vlogMaxRetainedBatchBuf {
		defer func() { vl.compBuf = nil }()
	}
	entrySize := vlogEntryHeaderSize + len(stored)

	offset := vl.tail
	if len(stored) > vlogDirectWrite {
		if err := vl.flushBufLocked(); err != nil {
			return VPtr{}, err
		}
		if err := vl.writeEntryDirect(len(value), stored, codec, hlc, valCRC, rawCRC, offset); err != nil {
			return VPtr{}, err
		}
		vl.wbufOff.Store(offset + int64(entrySize))
	} else {
		if len(vl.wbuf)+entrySize > vlogWriteBufCap {
			if err := vl.flushBufLocked(); err != nil {
				return VPtr{}, err
			}
		}
		if len(vl.wbuf) == 0 {
			// The file may have been extended directly (batch appends,
			// snapshot staging); the buffer always starts at the tail.
			vl.wbufOff.Store(offset)
			if vl.wbuf == nil {
				vl.wbuf = make([]byte, 0, vlogWriteBufCap)
			}
		}
		vl.wbuf = appendVLOGEntryToBuffer(vl.wbuf, len(value), stored, codec, hlc, valCRC, rawCRC)
	}
	atomic.AddInt64(&vl.VLOGBytesWritten, int64(entrySize))
	vl.tail = offset + int64(entrySize)

	return VPtr{
		Offset: uint64(offset),
		Length: uint64(len(value)),
	}, nil
}

// vlogMaxRetainedBatchBuf caps the batch write buffer a valueLog keeps
// for reuse between batches.
const vlogMaxRetainedBatchBuf = 4 << 20

// vlogDirectWrite: an entry whose stored bytes are larger is written from
// them where they are (its header, then the stored bytes) instead of being
// copied into a write buffer with its header.
const vlogDirectWrite = 256 << 10

// writeEntryDirect writes an entry at off: the header, then the stored
// bytes from where they are. Like a buffered entry, a torn write is caught
// by the header and value checksums on read.
func (vl *valueLog) writeEntryDirect(vlen int, stored []byte, codec CompressCodec, hlc HLC, valCRC, rawCRC uint32, off int64) error {
	var hdr [vlogEntryHeaderSize]byte
	encodeVLOGHeader(hdr[:], vlen, stored, codec, hlc, valCRC, rawCRC)
	if err := writeAtFull(vl.fd, hdr[:], off, "vlog header"); err != nil {
		return err
	}
	return writeAtFull(vl.fd, stored, off+vlogEntryHeaderSize, "vlog value")
}

// appendVLOGEntryToBuffer appends an entry; buf must have room for it.
func appendVLOGEntryToBuffer(buf []byte, vlen int, stored []byte, codec CompressCodec, hlc HLC, valCRC, rawCRC uint32) []byte {
	start := len(buf)
	entrySize := vlogEntryHeaderSize + len(stored)
	buf = buf[:start+entrySize]
	entry := buf[start : start+entrySize]

	encodeVLOGHeader(entry[:vlogEntryHeaderSize], vlen, stored, codec, hlc, valCRC, rawCRC)
	copy(entry[vlogEntryHeaderSize:], stored)
	return buf
}

// appendAndSync writes a value to the VLOG, fsyncs, and returns a VPtr.
// This ensures the value is durable before the caller writes the VPtr to WAL.
// If x is true, the caller holds exclusive database access and vl.mu is elided.
func (vl *valueLog) appendAndSync(value []byte, hlc HLC, skipSync bool, x bool) (VPtr, error) {
	if !x {
		vl.mu.Lock()
		defer vl.mu.Unlock()
	}
	return vl.appendAndSyncLocked(value, hlc, skipSync)
}

func (vl *valueLog) appendAndSyncLocked(value []byte, hlc HLC, skipSync bool) (VPtr, error) {
	vp, err := vl.appendLocked(value, hlc)
	if err != nil {
		return vp, err
	}
	if !skipSync {
		if err := vl.syncFile(); err != nil {
			return vp, fmt.Errorf("vlog: sync: %w", err)
		}
	}
	return vp, nil
}

// appendGroupSync is appendAndSync for one of many concurrent writers.
// The append is under mu; the fsync is not, and one fsync serves every
// writer whose entry it covers, so N writers cost about one fsync instead
// of N in turn.
func (vl *valueLog) appendGroupSync(value []byte, hlc HLC, skipSync bool) (VPtr, error) {
	vp, end, err := vl.appendGroup(value, hlc)
	if err != nil || skipSync {
		return vp, err
	}
	if err := vl.syncThrough(end); err != nil {
		return vp, fmt.Errorf("vlog: sync: %w", err)
	}
	return vp, nil
}

// appendGroup is appendGroupSync's append: syncThrough(end) makes it
// durable.
func (vl *valueLog) appendGroup(value []byte, hlc HLC) (vp VPtr, end int64, err error) {
	vl.mu.Lock()
	vp, err = vl.appendLocked(value, hlc)
	end = vl.tail
	vl.mu.Unlock()
	return vp, end, err
}

// syncThrough returns once every byte below end has been fsynced.
func (vl *valueLog) syncThrough(end int64) error {
	if vl.syncedTo.Load() >= end {
		return nil
	}
	vl.syncMu.Lock()
	defer vl.syncMu.Unlock()
	if vl.syncedTo.Load() >= end {
		return nil // an fsync that started after our append covered it
	}
	vl.mu.Lock()
	err := vl.flushBufLocked()
	target := vl.tail
	fd := vl.fd
	vl.mu.Unlock()
	if err != nil {
		return err
	}
	if err := fd.Sync(); err != nil {
		return err
	}
	atomic.AddInt64(&vl.VLOGFsyncs, 1)
	vl.syncedTo.Store(target) // only the holder of syncMu raises it
	return nil
}

// appendBatchOneHLCAsync appends values, all with the same hlc, and
// returns their VPtrs as soon as the entries are laid out: they are
// written, and fsynced if doSync, in the background (startWrite), so the
// caller must waitSync before it lets anyone read them, as it must
// anyway before it reports them durable. The entries are laid out on
// several cores. A batch with a value larger than vlogDirectWrite is
// written as appendBatchOneHLCAndSync does, without copying such values,
// and only its fsync is in the background.
// If x is true, the caller holds exclusive database access and vl.mu is elided.
func (vl *valueLog) appendBatchOneHLCAsync(values [][]byte, hlc HLC, doSync bool, x bool) ([]VPtr, error) {
	if !x {
		vl.mu.Lock()
		defer vl.mu.Unlock()
	}
	// The previous batch's buffers are free, and its errors known.
	if err := vl.waitSync(); err != nil {
		return nil, err
	}
	for _, v := range values {
		if len(v) > vlogDirectWrite {
			ptrs, err := vl.appendBatchOneHLCAndSyncLocked(values, hlc, true)
			if err == nil && doSync {
				err = vl.startSync()
			}
			return ptrs, err
		}
	}
	if err := vl.flushBufLocked(); err != nil {
		return nil, err
	}
	bufs, rel, per := vl.packBatch(values, hlc)
	start := vl.tail
	ptrs := make([]VPtr, len(values))
	base := start
	for w, b := range bufs {
		for i := w * per; i < min((w+1)*per, len(values)); i++ {
			ptrs[i] = VPtr{Offset: uint64(base + rel[i]), Length: uint64(len(values[i]))}
		}
		base += int64(len(b))
	}
	if err := vl.startWrite(bufs, start, doSync); err != nil {
		return nil, err
	}
	written := base - start
	atomic.AddInt64(&vl.VLOGBytesWritten, written)
	vl.tail = base
	// wbufOff stays: the entries are not in the file until waitSync.
	return ptrs, nil
}

// appendBatchOneHLCAndSync appends values, all with the same hlc, in
// one go: they are compressed and checksummed on several cores, and
// written with as few writes as possible. Returns one VPtr per value.
// If x is true, the caller holds exclusive database access and vl.mu is elided.
func (vl *valueLog) appendBatchOneHLCAndSync(values [][]byte, hlc HLC, skipSync bool, x bool) ([]VPtr, error) {
	if !x {
		vl.mu.Lock()
		defer vl.mu.Unlock()
	}
	return vl.appendBatchOneHLCAndSyncLocked(values, hlc, skipSync)
}

func (vl *valueLog) appendBatchOneHLCAndSyncLocked(values [][]byte, hlc HLC, skipSync bool) ([]VPtr, error) {
	if vl.writing.Load() {
		if err := vl.waitSync(); err != nil { // as appendLocked
			return nil, err
		}
	}
	// The batch is written at the tail, after anything buffered.
	if err := vl.flushBufLocked(); err != nil {
		return nil, err
	}
	ptrs := make([]VPtr, len(values))
	startOffset := vl.tail
	vl.storeBatch(values)
	defer vl.releaseBatchStored()
	stored, codecs, crcs := vl.batchStored, vl.batchCodecs, vl.batchCRCs
	writeBufLen := 0
	for _, s := range stored {
		if len(s) <= vlogDirectWrite { // larger ones are written directly
			writeBufLen += vlogEntryHeaderSize + len(s)
		}
	}
	if cap(vl.batchBuf) < writeBufLen {
		vl.batchBuf = make([]byte, 0, writeBufLen)
	} else {
		vl.batchBuf = vl.batchBuf[:0]
	}
	writeBuf := vl.batchBuf

	// Entries are laid out from startOffset in order. Small ones are
	// gathered in writeBuf (bufAt is where it goes); a large one is
	// written from its stored bytes, after the entries gathered before it.
	at, bufAt := startOffset, startOffset
	flush := func() error {
		if len(writeBuf) == 0 {
			return nil
		}
		if err := writeAtFull(vl.fd, writeBuf, bufAt, "vlog batch"); err != nil {
			return err
		}
		writeBuf = writeBuf[:0]
		return nil
	}
	for i, v := range values {
		ptrs[i] = VPtr{Offset: uint64(at), Length: uint64(len(v))}
		s := stored[i]
		if len(s) > vlogDirectWrite {
			if err := flush(); err != nil {
				return nil, err
			}
			if err := vl.writeEntryDirect(len(v), s, codecs[i], hlc, crcs[i][0], crcs[i][1], at); err != nil {
				return nil, err
			}
			at += vlogEntryHeaderSize + int64(len(s))
			bufAt = at
			continue
		}
		writeBuf = appendVLOGEntryToBuffer(writeBuf, len(v), s, codecs[i], hlc, crcs[i][0], crcs[i][1])
		at += vlogEntryHeaderSize + int64(len(s))
	}
	if err := flush(); err != nil {
		return nil, err
	}
	vl.batchBuf = writeBuf[:0]
	if cap(vl.batchBuf) > vlogMaxRetainedBatchBuf {
		vl.batchBuf = nil // do not keep a huge batch's buffer
	}
	written := at - startOffset
	if written > 0 {
		atomic.AddInt64(&vl.VLOGBytesWritten, written)
		vl.tail = at
		vl.wbufOff.Store(at)
	}
	if written > 0 && !skipSync {
		if err := vl.syncFile(); err != nil {
			return nil, fmt.Errorf("vlog: batch sync: %w", err)
		}
	}
	return ptrs, nil
}

var ErrTomb = fmt.Errorf("error tombstone found")

func validateVPtrForRead(vp VPtr) error {
	if vp.Length == rawVlenTombstone {
		return ErrTomb
	}
	if vp.Length <= vlogInlineThreshold {
		return fmt.Errorf("vlog: invalid VPtr length %d: inline values are not stored in VLOG", vp.Length)
	}
	maxInt := int(^uint(0) >> 1)
	maxValueLen := uint64(maxInt - vlogEntryHeaderSize)
	if vp.Length > maxValueLen {
		return fmt.Errorf("vlog: VPtr length too large: %d > %d", vp.Length, maxValueLen)
	}
	return nil
}

// vlogReadPool holds point-read buffers of up to vlogReadPoolMax bytes.
var vlogReadPool = sync.Pool{New: func() any { return new([]byte) }}

const vlogReadPoolMax = 64 << 10

// read reads a value from the VLOG at the given VPtr, checking the header
// CRC, and the value CRCs of its stored and decoded bytes. The value is a
// fresh slice.
// Thread-safe (uses pread).
func (vl *valueLog) read(vp VPtr) ([]byte, error) {
	if err := validateVPtrForRead(vp); err != nil {
		return nil, err
	}
	// INVAR: vp.Length != rawVlenTombstone, since validateVPtrForRead(vp) would have errored out.

	// The entry is at most this long; one read gets all of it.
	need := vlogEntryHeaderSize + int(vp.Length)
	if need > vlogReadPoolMax {
		return vl.readLarge(vp)
	}
	bp := vlogReadPool.Get().(*[]byte)
	defer vlogReadPool.Put(bp)
	if cap(*bp) < need {
		*bp = make([]byte, vlogReadPoolMax)
	}
	buf := (*bp)[:need]
	n, err := vl.readUpTo(buf, int64(vp.Offset), "vlog")
	if err != nil {
		return nil, err
	}
	out, _, err := vlogAppendEntryValue(make([]byte, 0, vp.Length), buf[:n], vp)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// readLarge is read for a large value: it reads the header, then exactly
// the stored bytes, so a raw value is read straight into the slice
// returned and a compressed one costs its stored bytes besides.
func (vl *valueLog) readLarge(vp VPtr) ([]byte, error) {
	var hdr [vlogEntryHeaderSize]byte
	if n, err := vl.readUpTo(hdr[:], int64(vp.Offset), "vlog header"); err != nil {
		return nil, err
	} else if n < len(hdr) {
		return nil, fmt.Errorf("vlog: short entry at offset %d: %d bytes", vp.Offset, n)
	}
	h, err := parseVLOGHeader(hdr[:], vp)
	if err != nil {
		return nil, err
	}
	stored := make([]byte, h.stored)
	if n, err := vl.readUpTo(stored, int64(vp.Offset)+vlogEntryHeaderSize, "vlog"); err != nil {
		return nil, err
	} else if n < len(stored) {
		return nil, fmt.Errorf("vlog: short entry at offset %d: %d of %d stored bytes", vp.Offset, n, len(stored))
	}
	if c := crc32.Checksum(stored, crc32cTable); c != h.valCRC {
		return nil, fmt.Errorf("vlog: value CRC mismatch at offset %d: stored %08x, computed %08x", vp.Offset, h.valCRC, c)
	}
	val := stored
	if h.codec != CompressNone {
		if val, err = vlogDecodeAppend(make([]byte, 0, vp.Length), stored, h, vp); err != nil {
			return nil, err
		}
		if err := vlogCheckRawCRC(val, h, vp); err != nil {
			return nil, err
		}
	}
	return val, nil
}

// sync fsyncs the VLOG file.
func (vl *valueLog) sync() error {
	return vl.syncFile()
}

func (vl *valueLog) syncFile() error {
	// Entries a batch commit is still writing in the background must
	// be in the file before the fsync that is to cover them.
	if err := vl.waitSync(); err != nil {
		return err
	}
	if err := vl.flushBufLocked(); err != nil {
		return err
	}
	if err := vl.fd.Sync(); err != nil {
		return err
	}
	atomic.AddInt64(&vl.VLOGFsyncs, 1)
	return nil
}

// startSync starts an fsync of everything written to the file so far, on
// another goroutine, and returns. A batch commit uses it to do its other
// work, which needs no I/O, while its values are made durable; anything
// that could persist a reference to them (a MEMWAL write, a FlexSpace sync)
// first calls waitSync, and so does the commit before it returns. The
// fsync is counted now, so a commit's metrics include it. The caller has
// exclusive access to the VLOG (nothing appends until waitSync).
func (vl *valueLog) startSync() error {
	if err := vl.waitSync(); err != nil {
		return err
	}
	if err := vl.flushBufLocked(); err != nil {
		return err
	}
	vl.syncWaitMu.Lock()
	defer vl.syncWaitMu.Unlock()
	if vl.syncResult == nil {
		vl.syncResult = make(chan error, 1)
	}
	vl.syncPending = true
	atomic.AddInt64(&vl.VLOGFsyncs, 1)
	fd, res := vl.fd, vl.syncResult
	go func() { res <- fd.Sync() }()
	return nil
}

// startWrite writes bufs to the file one after another from at, on
// another goroutine, then fsyncs it if doSync, and returns at once.
// waitSync returns when that is done, with its error. Until then the
// entries are not in the file: the caller holds exclusive access, keeps
// readers away from them, and calls waitSync before it lets any in;
// whatever persists something that points at them waits for it too
// (FlexDB.flushVLOGBuf, syncFile).
func (vl *valueLog) startWrite(bufs [][]byte, at int64, doSync bool) error {
	if err := vl.waitSync(); err != nil {
		return err
	}
	vl.syncWaitMu.Lock()
	defer vl.syncWaitMu.Unlock()
	if vl.syncResult == nil {
		vl.syncResult = make(chan error, 1)
	}
	vl.syncPending = true
	if doSync {
		atomic.AddInt64(&vl.VLOGFsyncs, 1)
	}
	end := at
	for _, b := range bufs {
		end += int64(len(b))
	}
	vl.writeEnd = end
	vl.writeStart.Store(at)
	vl.writing.Store(true)
	fd, res := vl.fd, vl.syncResult
	go func() {
		for _, b := range bufs {
			if err := writeAtFull(fd, b, at, "vlog batch"); err != nil {
				res <- err
				return
			}
			at += int64(len(b))
		}
		if doSync {
			res <- fd.Sync()
			return
		}
		res <- nil
	}()
	return nil
}

// waitSync returns once no fsync started by startSync is running, with its
// error (or an earlier one).
func (vl *valueLog) waitSync() error {
	vl.syncWaitMu.Lock()
	defer vl.syncWaitMu.Unlock()
	if vl.syncPending {
		err := <-vl.syncResult
		if err != nil && vl.syncErr == nil {
			vl.syncErr = fmt.Errorf("vlog: batch sync: %w", err)
		}
		vl.syncPending = false
		if vl.writeEnd != 0 {
			// The batch's entries are in the file now, unless the write
			// failed: then wbufOff stays below them, and the error stays.
			if err == nil && vl.writeEnd > vl.wbufOff.Load() {
				vl.wbufOff.Store(vl.writeEnd)
			}
			vl.writeEnd = 0
			vl.writing.Store(false)
		}
	}
	return vl.syncErr
}

// close closes the VLOG file.
func (vl *valueLog) close() (onDiskFootprintBytes int64, err error) {
	vl.mu.Lock()
	defer vl.mu.Unlock()
	return vl.closeLocked()
}

func (vl *valueLog) closeLocked() (onDiskFootprintBytes int64, err error) {
	vl.dropMapping()
	if vl.fd == nil || isNil(vl.fd) {
		return vl.tail, nil
	}
	if err := vl.flushBufLocked(); err != nil {
		return 0, err
	}
	onDiskFootprintBytes = mustStatFileSize(vl.fd)
	err = vl.fd.Close()
	if err == nil {
		vl.fd = nil
	}
	return
}

// size returns the current VLOG file size.
func (vl *valueLog) size() int64 {
	return vl.tail
}

// reopen closes the current fd and reopens at the given path.
// Used by VacuumVLOG after renaming the new VLOG file into place.
func (vl *valueLog) reopen(path string) error {
	vl.mu.Lock()
	defer vl.mu.Unlock()
	if err := vl.waitSync(); err != nil { // nothing still writing to the old file
		return err
	}
	if _, err := vl.closeLocked(); err != nil {
		return err
	}
	//fd, err := vl.vfs.OpenFile(path, os.O_RDWR|os.O_CREATE, 0644)
	fd, err := vl.vfs.OpenReadWrite(path, vfs.WriteCategoryUnspecified)

	if err != nil {
		return err
	}
	fi, err := fd.Stat()
	if err != nil {
		fd.Close()
		return err
	}
	vl.fd = fd
	vl.startMapping(fd)
	vl.tail = fi.Size()
	vl.syncedTo.Store(0)
	vl.gen.Store(vlogGenCounter.Add(1))
	vl.wbuf = vl.wbuf[:0]
	vl.wbufOff.Store(vl.tail)
	return nil
}

// vlogReadahead is a scan's adaptive VLOG read window (like OS readahead).
// Each value starts as a single-entry read. When successive values are
// (nearly) adjacent in the VLOG in the scan's direction - as after
// VacuumVLOG, which lays live values out in key order - the window doubles
// up to vlogReadaheadMax, and later values are served from one large read.
// A non-sequential access drops back to single-entry reads, so a scattered
// VLOG is never over-read. Every entry's length, header CRC and value CRC
// are verified before its value is returned, and a decoded value's CRC
// too. Not safe for concurrent use: one per iterator.
type vlogReadahead struct {
	buf       []byte
	off       int64 // file offset of buf[0]
	n         int64 // valid bytes in buf
	gen       int64 // valueLog.gen the buffer was read from
	win       int64 // current window; 0 = single-entry reads
	lastStart int64
	lastEnd   int64
	have      bool // lastStart/lastEnd valid
	pooled    bool // buf came from a value log's free list (vlogRAFree)
}

// vlogRAFreeMax bounds the read-ahead buffers a value log keeps free for
// its iterators: 32 of vlogReadaheadMax bytes, 8MB.
const vlogRAFreeMax = 32

// vlogRAFree is a value log's free list of read-ahead buffers of
// vlogReadaheadMax bytes: an iterator takes one when its window first
// grows and gives it back on Close (vlogReadahead.release), so a short
// scan per iterator does not allocate a quarter megabyte each time. A
// free list, not a sync.Pool, so the buffers outlast a GC.
type vlogRAFree struct {
	mu   sync.Mutex
	bufs [][]byte
}

func (f *vlogRAFree) get() []byte {
	f.mu.Lock()
	if n := len(f.bufs); n > 0 {
		b := f.bufs[n-1]
		f.bufs[n-1] = nil
		f.bufs = f.bufs[:n-1]
		f.mu.Unlock()
		return b
	}
	f.mu.Unlock()
	return make([]byte, 0, vlogReadaheadMax)
}

func (f *vlogRAFree) put(b []byte) {
	f.mu.Lock()
	if len(f.bufs) < vlogRAFreeMax {
		f.bufs = append(f.bufs, b[:0])
	}
	f.mu.Unlock()
}

// grow returns ra.buf with length need, from vl's free list if it fits a
// listed buffer.
func (ra *vlogReadahead) grow(vl *valueLog, need int) []byte {
	if cap(ra.buf) >= need {
		return ra.buf[:need]
	}
	ra.release(vl)
	if need <= vlogReadaheadMax {
		ra.buf = vl.raFree.get()[:need]
		ra.pooled = true
		return ra.buf
	}
	ra.buf = make([]byte, need)
	return ra.buf
}

// release gives a listed buffer back to vl (nil: drop it). The values
// served from it were copied out (vlogAppendEntryValue appends to the
// caller's buffer).
func (ra *vlogReadahead) release(vl *valueLog) {
	if ra.pooled && vl != nil {
		vl.raFree.put(ra.buf)
	}
	ra.buf, ra.n, ra.pooled = nil, 0, false
}

const (
	vlogReadaheadMin = 16 << 10
	vlogReadaheadMax = 256 << 10
	// vlogReadaheadGap tolerates small holes (dead or skipped entries)
	// between consecutive values that still count as sequential.
	vlogReadaheadGap = 4 << 10
)

// inOrder reports whether a forward scan's read of vp is served by the
// readahead: vp's header is in the window, or vp's entry starts at, or
// just after, where the last one read ended.
func (ra *vlogReadahead) inOrder(vp VPtr) bool {
	start := int64(vp.Offset)
	if ra.n > 0 && start >= ra.off && start+vlogEntryHeaderSize <= ra.off+ra.n {
		return true
	}
	return ra.have && start >= ra.lastEnd && start-ra.lastEnd <= vlogReadaheadGap
}

// readAhead returns vp's value (a fresh copy the caller may keep), reading
// through ra. backward is the scan direction (descending keys).
func (vl *valueLog) readAhead(vp VPtr, ra *vlogReadahead, backward bool) ([]byte, error) {
	return vl.readAheadAppend(nil, vp, ra, backward)
}

// readAheadAppend is readAhead that appends vp's value to dst and returns
// the extended slice: pass nil for a fresh slice, or buf[:0] to reuse
// buf. A value that is not served from the readahead window is read into
// ra.buf (reused as scratch), so neither path allocates once ra.buf and
// dst are large enough. dst must not alias ra.buf.
//
// An entry's length is known only from its header; until then a read
// covers its longest possible extent, the header plus vp.Length.
func (vl *valueLog) readAheadAppend(dst []byte, vp VPtr, ra *vlogReadahead, backward bool) ([]byte, error) {
	if err := validateVPtrForRead(vp); err != nil {
		return dst, err
	}
	start := int64(vp.Offset)
	maxEnd := start + vlogEntryHeaderSize + int64(vp.Length)
	gen := vl.gen.Load()
	if ra.gen != gen {
		*ra = vlogReadahead{buf: ra.buf, gen: gen, pooled: ra.pooled}
	}
	if ra.n > 0 && start >= ra.off && start+vlogEntryHeaderSize <= ra.off+ra.n {
		// The header is in the window; is the whole entry? (The stored
		// size is checked against the header CRC when the entry is read.)
		e := ra.buf[start-ra.off : ra.n]
		end := start + vlogEntryHeaderSize + int64(min(binary.LittleEndian.Uint64(e[vlogHdrStored:]), vp.Length))
		if end <= ra.off+ra.n {
			return vl.readAheadServe(dst, e[:end-start], vp, ra, start)
		}
	}

	seq := false
	if ra.have {
		if backward {
			// The entry ends where the previous one starts, if adjacent.
			seq = start < ra.lastStart && ra.lastStart <= maxEnd+vlogReadaheadGap
		} else {
			seq = start >= ra.lastEnd && start-ra.lastEnd <= vlogReadaheadGap
		}
	}
	if seq {
		ra.win = min(max(2*ra.win, vlogReadaheadMin), vlogReadaheadMax)
	} else {
		ra.win = 0
	}

	// Only the already-written region of the file is read in chunks;
	// entries still in the append buffer take the single-entry path.
	limit := vl.wbufOff.Load()
	if ra.win == 0 || maxEnd > limit {
		// Single-entry read into ra.buf as scratch. The window is not
		// kept (ra.n = 0): the entry may have come from the append buffer.
		need := int(maxEnd - start)
		ra.n = 0
		ra.buf = ra.grow(vl, need)
		n, err := vl.readUpTo(ra.buf, start, "vlog")
		if err != nil {
			return dst, err
		}
		return vl.readAheadServe(dst, ra.buf[:n], vp, ra, start)
	}
	var cs, ce int64
	if backward {
		ce = maxEnd
		cs = max(ce-max(ra.win, ce-start), 0)
	} else {
		cs = start
		ce = min(start+max(ra.win, maxEnd-start), limit)
	}
	need := int(ce - cs)
	ra.buf = ra.grow(vl, need)
	if err := vl.readFile(ra.buf, cs, "vlog readahead"); err != nil {
		ra.n = 0
		return dst, err
	}
	ra.off, ra.n = cs, int64(need)
	return vl.readAheadServe(dst, ra.buf[start-cs:need], vp, ra, start)
}

// readAheadServe verifies the entry at the start of e (which may run past
// it), appends its value to dst and records where the entry lies.
func (vl *valueLog) readAheadServe(dst, e []byte, vp VPtr, ra *vlogReadahead, start int64) ([]byte, error) {
	out, entryLen, err := vlogAppendEntryValue(dst, e, vp)
	if err != nil {
		return dst, err
	}
	ra.lastStart, ra.lastEnd, ra.have = start, start+entryLen, true
	return out, nil
}
