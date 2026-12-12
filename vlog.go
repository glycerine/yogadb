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
// Each VLOG entry is a 66-byte header and the value's stored bytes,
// compressed or raw; vlog_codec.go has the layout and the CompressCodec
// values.
//
// The blake3 checksum enables cheap dedup: before appending a new VLOG entry,
// we can read just the header of the old entry and compare blake3
// checksums. If they match (and lengths match), the value is unchanged and
// we can skip the VLOG write entirely, reusing the old VPtr.
//
// IMPORTANT: HLC STALENESS IN VLOG HEADERS
//
// When dedup reuses an old VPtr, the HLC stored in the VLOG entry header
// becomes stale - it reflects the original write, not the latest overwrite.
// This is intentional and correct. The AUTHORITATIVE HLC for any key-value
// pair lives in the KV128 encoding in FLEXSPACE.KV.SLOT_BLOCKS (and in the
// memtable/WAL before flush). The VLOG header HLC is NOT authoritative.
// It is only consulted by VacuumVLOG when rewriting entries, at which point
// the KV128's HLC should be used instead. This design avoids bloating the
// VLOG with duplicate value bytes just because the HLC changed.
//
// The two-CRC design allows validating the header (HLC + lengths + codec +
// blake3) without reading the value bytes.
//
// The KV encoding in FlexSpace stores a "value pointer" (VPtr) instead of inline
// value bytes when the value is in VLOG. VPtr is 16 bytes: 8-byte offset + 8-byte length.

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	///"os"
	"sync"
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

	vfs  vfs.FS
	fd   vfs.File
	mu   sync.Mutex // protects writes (appends are serialized)
	tail int64      // next write offset (logical end: file size + len(wbuf))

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

	// Group commit for concurrent writers (appendDedupGroupSync): every
	// byte below syncedTo has been fsynced, and syncMu, taken before mu,
	// lets one fsync run at a time. syncedTo is reset when the file is
	// replaced, and each time the exclusive FlexDB lock is released.
	syncMu   sync.Mutex
	syncedTo atomic.Int64

	batchBuf        []byte
	batchB3s        [][32]byte
	batchDedup      []bool
	headerBatchBufs [][]byte // per worker of markBatchDedupHits
	batchStored     [][]byte
	batchCodecs     []CompressCodec
	batchArenas     [][]byte // per compressing worker
	compBuf         []byte   // compressed bytes of a single append

	// A batch commit's fsync, run in the background while the commit goes
	// on (startSync), and its result (waitSync). An error stays: a failed
	// fsync leaves the file's durability unknown.
	syncWaitMu  sync.Mutex
	syncPending bool
	syncResult  chan error
	syncErr     error

	// Blake3 dedup header reads of batch commits, and the most of them
	// that ran at once (markBatchDedupHits; for tests).
	dedupReads            atomic.Int64
	dedupReadsInFlight    atomic.Int64
	dedupReadsMaxInFlight atomic.Int64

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
		return readAtFull(vl.fd, buf, off, what)
	}
	vl.mu.Lock()
	if ok := vl.copyFromBufLocked(buf, off); ok {
		vl.mu.Unlock()
		return nil
	}
	vl.mu.Unlock()
	return readAtFull(vl.fd, buf, off, what)
}

// readAtLocked is readAt for callers that already hold mu (or the exclusive
// FlexDB lock).
func (vl *valueLog) readAtLocked(buf []byte, off int64, what string) error {
	if vl.copyFromBufLocked(buf, off) {
		return nil
	}
	return readAtFull(vl.fd, buf, off, what)
}

// readUpTo is readAt for a read that may run past the end of the log: it
// fills buf from off up to the log's end (including bytes still in the
// append buffer) and returns how many bytes it read. A reader that knows
// only an upper bound of an entry's length reads that much.
func (vl *valueLog) readUpTo(buf []byte, off int64, what string) (int, error) {
	if off+int64(len(buf)) <= vl.wbufOff.Load() {
		return len(buf), readAtFull(vl.fd, buf, off, what)
	}
	vl.mu.Lock()
	defer vl.mu.Unlock()
	return vl.readUpToLocked(buf, off, what)
}

func (vl *valueLog) readUpToLocked(buf []byte, off int64, what string) (int, error) {
	n := min(int64(len(buf)), max(vl.tail-off, 0))
	buf = buf[:n]
	fileEnd := off + n
	if ws := vl.wbufOff.Load(); len(vl.wbuf) > 0 && off+n > ws {
		from := max(off, ws)
		fileEnd = from
		copy(buf[from-off:], vl.wbuf[from-ws:])
	}
	if fileEnd > off {
		if err := readAtFull(vl.fd, buf[:fileEnd-off], off, what); err != nil {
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
	return vl.appendLockedWithHash(value, hlc, blake3checksum32(value))
}

// appendLockedWithHash is like appendLocked but accepts a pre-computed blake3
// hash to avoid recomputing it when the caller already has it (e.g., dedup path).
func (vl *valueLog) appendLockedWithHash(value []byte, hlc HLC, b3 [32]byte) (VPtr, error) {
	var stored []byte
	var codec CompressCodec
	vl.compBuf, stored, codec = vlogStore(vl.compBuf[:0], value, vl.codec)
	if cap(vl.compBuf) > vlogMaxRetainedBatchBuf {
		defer func() { vl.compBuf = nil }()
	}
	entrySize := vlogEntryHeaderSize + len(stored)

	offset := vl.tail
	if len(stored) > vlogDirectWrite {
		if err := vl.flushBufLocked(); err != nil {
			return VPtr{}, err
		}
		if err := vl.writeEntryDirect(len(value), stored, codec, hlc, b3, offset); err != nil {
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
		vl.wbuf = appendVLOGEntryToBuffer(vl.wbuf, len(value), stored, codec, hlc, b3)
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
func (vl *valueLog) writeEntryDirect(vlen int, stored []byte, codec CompressCodec, hlc HLC, b3 [32]byte, off int64) error {
	var hdr [vlogEntryHeaderSize]byte
	encodeVLOGHeader(hdr[:], vlen, stored, codec, hlc, b3)
	if err := writeAtFull(vl.fd, hdr[:], off, "vlog header"); err != nil {
		return err
	}
	return writeAtFull(vl.fd, stored, off+vlogEntryHeaderSize, "vlog value")
}

// appendVLOGEntryToBuffer appends an entry; buf must have room for it.
func appendVLOGEntryToBuffer(buf []byte, vlen int, stored []byte, codec CompressCodec, hlc HLC, b3 [32]byte) []byte {
	start := len(buf)
	entrySize := vlogEntryHeaderSize + len(stored)
	buf = buf[:start+entrySize]
	entry := buf[start : start+entrySize]

	encodeVLOGHeader(entry[:vlogEntryHeaderSize], vlen, stored, codec, hlc, b3)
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

// appendDedupAndSync checks if the new value matches the old VLOG entry at
// oldVP (by comparing the blake3 checksums in the headers). If the value
// is unchanged, it returns the old VPtr without writing anything. Otherwise
// it appends the new value normally.
//
// The caller provides the pre-computed blake3 of the new value to avoid
// computing it twice (once here, once in appendLocked).
//
// See "HLC STALENESS IN VLOG HEADERS" comment at the top of this file:
// when dedup reuses an old VPtr, the VLOG header HLC becomes stale.
// The authoritative HLC lives in KV.SLOT_BLOCKS / memtable / WAL.
// If x is true, the caller holds exclusive database access and vl.mu is elided.
func (vl *valueLog) appendDedupAndSync(value []byte, hlc HLC, oldVP VPtr, skipSync bool, x bool) (VPtr, bool, error) {
	newB3 := blake3checksum32(value)

	if !x {
		vl.mu.Lock()
		defer vl.mu.Unlock()
	}
	return vl.appendDedupAndSyncLocked(value, hlc, oldVP, skipSync, newB3)
}

// appendDedupGroupSync is appendDedupAndSync for one of many concurrent
// writers. The append is under mu; the fsync is not, and one fsync serves
// every writer whose entry it covers, so N writers cost about one fsync
// instead of N in turn.
func (vl *valueLog) appendDedupGroupSync(value []byte, hlc HLC, oldVP VPtr, skipSync bool) (VPtr, bool, error) {
	newB3 := blake3checksum32(value)
	vl.mu.Lock()
	vp, reused, err := vl.appendDedupAndSyncLocked(value, hlc, oldVP, true, newB3)
	end := vl.tail
	vl.mu.Unlock()
	if err != nil || reused || skipSync {
		return vp, reused, err
	}
	if err := vl.syncThrough(end); err != nil {
		return vp, false, fmt.Errorf("vlog: sync: %w", err)
	}
	return vp, false, nil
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

func (vl *valueLog) appendDedupAndSyncLocked(value []byte, hlc HLC, oldVP VPtr, skipSync bool, newB3 [32]byte) (VPtr, bool, error) {
	// Check if old entry has the same blake3. Length match is implied by
	// the caller only calling us when oldVP.Length == len(value).
	if oldVP.Length > 0 {
		oldB3, err := vl.readBlake3Locked(oldVP)
		if err == nil && newB3 == oldB3 {
			// Value unchanged - reuse old VPtr, skip VLOG write.
			return oldVP, true, nil
		}
	}

	// Value changed (or old entry unreadable) - append new entry.
	vp, err := vl.appendLockedWithHash(value, hlc, newB3)
	if err != nil {
		return vp, false, err
	}
	if !skipSync {
		if err := vl.syncFile(); err != nil {
			return vp, false, fmt.Errorf("vlog: sync: %w", err)
		}
	}
	return vp, false, nil
}

// appendBatchDedupAndSync is like appendBatchAndSync but skips VLOG writes
// for values whose blake3 matches the existing entry at oldVPs[i].
// An oldVP with Length==0 means "no previous entry" (always append).
// Returns one VPtr per value and the count of dedup hits.
// If x is true, the caller holds exclusive database access and vl.mu is elided.
func (vl *valueLog) appendBatchDedupAndSync(values [][]byte, hlc HLC, oldVPs []VPtr, skipSync bool, x bool) ([]VPtr, int, error) {
	if !x {
		vl.mu.Lock()
		defer vl.mu.Unlock()
	}
	return vl.appendBatchDedupAndSyncLocked(values, hlc, oldVPs, skipSync)
}

func (vl *valueLog) appendBatchDedupAndSyncLocked(values [][]byte, hlc HLC, oldVPs []VPtr, skipSync bool) ([]VPtr, int, error) {
	if cap(vl.batchB3s) < len(values) {
		vl.batchB3s = make([][32]byte, len(values))
	} else {
		vl.batchB3s = vl.batchB3s[:len(values)]
	}
	b3s := vl.batchB3s

	// The old headers are read from the file: nothing stays buffered.
	if err := vl.flushBufLocked(); err != nil {
		return nil, 0, err
	}
	ptrs := make([]VPtr, len(values))
	dedupHits := 0
	startOffset := vl.tail
	hasDedupCandidates := false
	for i, v := range values {
		if oldVPs[i].Length == uint64(len(v)) && oldVPs[i].Length > 0 {
			hasDedupCandidates = true
		}
	}
	var dedup []bool
	if hasDedupCandidates {
		if cap(vl.batchDedup) < len(values) {
			vl.batchDedup = make([]bool, len(values))
		} else {
			vl.batchDedup = vl.batchDedup[:len(values)]
			clear(vl.batchDedup)
		}
		dedup = vl.batchDedup
	}
	// Each worker hashes its values and, for those that may be the same
	// as the key's old value, reads the old header to compare checksums:
	// the reads go to random places in the file, a pread each, so they
	// are spread over the workers too.
	workers := batchWorkers(values)
	for len(vl.headerBatchBufs) < workers {
		vl.headerBatchBufs = append(vl.headerBatchBufs, nil)
	}
	forValueChunks(values, workers, func(w, lo, hi int) {
		for i := lo; i < hi; i++ {
			b3s[i] = blake3checksum32(values[i])
		}
		if dedup != nil {
			vl.headerBatchBufs[w] = vl.markBatchDedupHits(values[lo:hi], b3s[lo:hi], oldVPs[lo:hi], dedup[lo:hi], vl.headerBatchBufs[w])
		}
	})
	vl.storeBatch(values, dedup)
	defer vl.releaseBatchStored()
	stored, codecs := vl.batchStored, vl.batchCodecs
	writeBufLen := 0
	for i, s := range stored {
		if (dedup == nil || !dedup[i]) && len(s) <= vlogDirectWrite { // larger ones are written directly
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
		if hasDedupCandidates && dedup[i] {
			ptrs[i] = oldVPs[i]
			dedupHits++
			continue
		}
		// Append new entry.
		ptrs[i] = VPtr{Offset: uint64(at), Length: uint64(len(v))}
		s := stored[i]
		if len(s) > vlogDirectWrite {
			if err := flush(); err != nil {
				return nil, dedupHits, err
			}
			if err := vl.writeEntryDirect(len(v), s, codecs[i], hlc, b3s[i], at); err != nil {
				return nil, dedupHits, err
			}
			at += vlogEntryHeaderSize + int64(len(s))
			bufAt = at
			continue
		}
		writeBuf = appendVLOGEntryToBuffer(writeBuf, len(v), s, codecs[i], hlc, b3s[i])
		at += vlogEntryHeaderSize + int64(len(s))
	}
	if err := flush(); err != nil {
		return nil, dedupHits, err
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
			return nil, dedupHits, fmt.Errorf("vlog: batch sync: %w", err)
		}
	}
	return ptrs, dedupHits, nil
}

// markBatchDedupHits sets dedup[i] when values[i] is the same as the
// entry at oldVPs[i], by its checksum b3s[i]. It reads headers into buf,
// and returns it to be used again. It may run on several goroutines at
// once, for different values, while the append buffer is empty.
func (vl *valueLog) markBatchDedupHits(values [][]byte, b3s [][32]byte, oldVPs []VPtr, dedup []bool, buf []byte) []byte {
	const minCoalesceHeaders = 8
	const maxCoalescedOverread = 4

	for i := 0; i < len(values); {
		if oldVPs[i].Length != uint64(len(values[i])) || oldVPs[i].Length == 0 {
			i++
			continue
		}

		start := i
		spanStart := oldVPs[i].Offset
		spanEnd := oldVPs[i].Offset + vlogEntryHeaderSize
		prev := oldVPs[i]
		i++
		for i < len(values) &&
			oldVPs[i].Length == uint64(len(values[i])) &&
			oldVPs[i].Length > 0 &&
			// The next entry starts within prev's longest possible extent
			// (stored bytes are at most the value length).
			oldVPs[i].Offset > prev.Offset &&
			oldVPs[i].Offset <= prev.Offset+uint64(vlogEntryHeaderSize)+prev.Length {
			spanEnd = oldVPs[i].Offset + vlogEntryHeaderSize
			prev = oldVPs[i]
			i++
		}

		count := i - start
		headerBytes := count * vlogEntryHeaderSize
		spanLen64 := spanEnd - spanStart
		maxInt := int(^uint(0) >> 1)
		if count >= minCoalesceHeaders &&
			spanLen64 <= uint64(maxInt) &&
			int(spanLen64) <= headerBytes*maxCoalescedOverread {
			spanLen := int(spanLen64)
			if cap(buf) < spanLen {
				buf = make([]byte, spanLen)
			} else {
				buf = buf[:spanLen]
			}
			vl.dedupReadBegin()
			err := readAtFull(vl.fd, buf, int64(spanStart), "vlog batch readBlake3")
			vl.dedupReadEnd()
			if err == nil {
				for j := start; j < i; j++ {
					off := int(oldVPs[j].Offset - spanStart)
					if vlogHeaderMatchesB3(buf[off:off+vlogEntryHeaderSize], oldVPs[j], b3s[j]) {
						dedup[j] = true
					}
				}
				continue
			}
		}

		for j := start; j < i; j++ {
			vl.dedupReadBegin()
			oldB3, err := vl.readBlake3Locked(oldVPs[j])
			vl.dedupReadEnd()
			if err == nil && b3s[j] == oldB3 {
				dedup[j] = true
			}
		}
	}
	return buf
}

// dedupReadBegin and dedupReadEnd bracket a dedup header read, counting
// it and how many run at once. A pread costs far more than these.
func (vl *valueLog) dedupReadBegin() {
	vl.dedupReads.Add(1)
	n := vl.dedupReadsInFlight.Add(1)
	for {
		most := vl.dedupReadsMaxInFlight.Load()
		if n <= most || vl.dedupReadsMaxInFlight.CompareAndSwap(most, n) {
			return
		}
	}
}

func (vl *valueLog) dedupReadEnd() { vl.dedupReadsInFlight.Add(-1) }

func vlogHeaderMatchesB3(hdr []byte, vp VPtr, b3 [32]byte) bool {
	_ = hdr[vlogEntryHeaderSize-1]
	if ok, _, _ := vlogHeaderCRCOK(hdr); !ok {
		return false
	}
	if binary.LittleEndian.Uint64(hdr[vlogHdrLen:]) != vp.Length {
		return false
	}
	return equal32(hdr[vlogHdrB3:vlogEntryHeaderSize], b3[:])
}

// appendBatchAndSync writes multiple values to the VLOG with a single fsync.
// Returns one VPtr per value. Thread-safe unless x is true, in which case the
// caller must already hold exclusive database access.
func (vl *valueLog) appendBatchAndSync(values [][]byte, hlcs []HLC, skipSync bool, x bool) ([]VPtr, error) {
	if !x {
		vl.mu.Lock()
		defer vl.mu.Unlock()
	}
	return vl.appendBatchAndSyncLocked(values, hlcs, skipSync)
}

func (vl *valueLog) appendBatchAndSyncLocked(values [][]byte, hlcs []HLC, skipSync bool) ([]VPtr, error) {
	ptrs := make([]VPtr, len(values))
	for i, v := range values {
		vp, err := vl.appendLocked(v, hlcs[i])
		if err != nil {
			return nil, err
		}
		ptrs[i] = vp
	}
	if !skipSync {
		if err := vl.syncFile(); err != nil {
			return nil, fmt.Errorf("vlog: batch sync: %w", err)
		}
	}
	return ptrs, nil
}

// equal32 compares a 32-byte slice with a 32-byte array without allocating.
func equal32(a []byte, b []byte) bool {
	_ = a[31]
	_ = b[31]
	for i := 0; i < 32; i++ {
		if a[i] != b[i] {
			return false
		}
	}
	return true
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
// and value CRCs and the value's blake3. The value is a fresh slice.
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
	out, _, err := vlogAppendEntryValue(make([]byte, 0, vp.Length), buf[:n], vp, true)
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
	}
	b3 := blake3checksum32(val)
	if !equal32(hdr[vlogHdrB3:], b3[:]) {
		return nil, fmt.Errorf("vlog: blake3 mismatch at offset %d", vp.Offset)
	}
	return val, nil
}

// Blake3_OnScan selects whether scans (iterator value reads, through
// vlogReadahead) verify each VLOG value's blake3 hash in addition to its
// header and value CRC32Cs. Point reads (Get, FetchLarge) always check
// blake3. Off because blake3 of a 256-byte value costs ~420ns, about 77%
// of a full-scan row, while the CRC32Cs cost ~26ns and still detect
// on-disk corruption; turning it on cut full-scan throughput from ~10.9M
// to ~1.9M rows/s (1M keys, 256B values).
const Blake3_OnScan = false

// readBlake3 reads just the header of a VLOG entry and returns the
// 32-byte blake3 checksum without reading the value bytes. This is used for
// dedup checks: if the blake3 of the new value matches, we can skip the write.
func (vl *valueLog) readBlake3(vp VPtr) ([32]byte, error) {
	var hdr [vlogEntryHeaderSize]byte
	if err := vl.readAt(hdr[:], int64(vp.Offset), "vlog readBlake3"); err != nil {
		return [32]byte{}, err
	}
	return vlogHeaderBlake3(hdr[:], vp)
}

// readBlake3Locked is readBlake3 for callers holding mu or the exclusive
// FlexDB lock.
func (vl *valueLog) readBlake3Locked(vp VPtr) ([32]byte, error) {
	var hdr [vlogEntryHeaderSize]byte
	if err := vl.readAtLocked(hdr[:], int64(vp.Offset), "vlog readBlake3"); err != nil {
		return [32]byte{}, err
	}
	return vlogHeaderBlake3(hdr[:], vp)
}

func vlogHeaderBlake3(hdr []byte, vp VPtr) ([32]byte, error) {
	var b3 [32]byte

	// Verify hdrCRC before trusting the blake3 bytes.
	if ok, _, _ := vlogHeaderCRCOK(hdr); !ok {
		return b3, fmt.Errorf("vlog: readBlake3 hdrCRC mismatch at offset %d", vp.Offset)
	}

	copy(b3[:], hdr[vlogHdrB3:vlogEntryHeaderSize])
	return b3, nil
}

// sync fsyncs the VLOG file.
func (vl *valueLog) sync() error {
	return vl.syncFile()
}

func (vl *valueLog) syncFile() error {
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

// waitSync returns once no fsync started by startSync is running, with its
// error (or an earlier one).
func (vl *valueLog) waitSync() error {
	vl.syncWaitMu.Lock()
	defer vl.syncWaitMu.Unlock()
	if vl.syncPending {
		if err := <-vl.syncResult; err != nil && vl.syncErr == nil {
			vl.syncErr = fmt.Errorf("vlog: batch sync: %w", err)
		}
		vl.syncPending = false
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
// are verified before its value is returned, and its blake3 hash only if
// Blake3_OnScan is set. Not safe for concurrent use: one per
// iterator.
type vlogReadahead struct {
	buf       []byte
	off       int64 // file offset of buf[0]
	n         int64 // valid bytes in buf
	gen       int64 // valueLog.gen the buffer was read from
	win       int64 // current window; 0 = single-entry reads
	lastStart int64
	lastEnd   int64
	have      bool // lastStart/lastEnd valid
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
		*ra = vlogReadahead{buf: ra.buf, gen: gen}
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
		if cap(ra.buf) < need {
			ra.buf = make([]byte, need)
		}
		ra.buf = ra.buf[:need]
		ra.n = 0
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
	if cap(ra.buf) < need {
		ra.buf = make([]byte, need, max(need, int(vlogReadaheadMax)))
	}
	ra.buf = ra.buf[:need]
	if err := readAtFull(vl.fd, ra.buf, cs, "vlog readahead"); err != nil {
		ra.n = 0
		return dst, err
	}
	ra.off, ra.n = cs, int64(need)
	return vl.readAheadServe(dst, ra.buf[start-cs:need], vp, ra, start)
}

// readAheadServe verifies the entry at the start of e (which may run past
// it), appends its value to dst and records where the entry lies. It
// serves scans, so it checks blake3 only if Blake3_OnScan.
func (vl *valueLog) readAheadServe(dst, e []byte, vp VPtr, ra *vlogReadahead, start int64) ([]byte, error) {
	out, entryLen, err := vlogAppendEntryValue(dst, e, vp, Blake3_OnScan)
	if err != nil {
		return dst, err
	}
	ra.lastStart, ra.lastEnd, ra.have = start, start+entryLen, true
	return out, nil
}
