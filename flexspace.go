package yogadb

// flexspace.go - Go port of flexspace/flexfile.c
// Paper: "Building an Efficient Key-Value Store in a Flexible Address Space"
// Chen, Zhong, Wu (EuroSys 2022)
//
// FlexSpace is a log-structured file abstraction on top of FlexTree.
// It provides insert-range, collapse-range, read, write, sync, and GC.
// NOT thread-safe.

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	//"os"
	"path/filepath"
	"sync/atomic"

	"github.com/glycerine/vfs"
)

// ======================== Constants ========================

const (
	// the address space that flexspace.go manages
	FLEXSPACE_MAX_OFFSET = 800 << 30 // 800 GB logical address space

	// block config
	FLEXSPACE_BLOCK_BITS  = 22                                           // 4 MB blocks
	FLEXSPACE_BLOCK_SIZE  = 1 << FLEXSPACE_BLOCK_BITS                    // 4_194_304 bytes
	FLEXSPACE_BLOCK_COUNT = FLEXSPACE_MAX_OFFSET >> FLEXSPACE_BLOCK_BITS // 204800 blocks

	FLEXSPACE_MAX_EXTENT_BIT  = 5
	FLEXSPACE_MAX_EXTENT_SIZE = FLEXSPACE_BLOCK_SIZE >> FLEXSPACE_MAX_EXTENT_BIT // 131_072 bytes == 128 KB (1/32)

	// logical logging
	FLEXSPACE_LOG_MEM_CAP  = 8 << 20 // 8 MB in-memory log buffer
	FLEXSPACE_LOG_MAX_SIZE = 2 << 30 // 2 GB max on-disk log

	// garbage collector
	FLEXSPACE_GC_QUEUE_DEPTH = 8192
	FLEXSPACE_GC_THRESHOLD   = 64 // free blocks below this triggers GC

	// block manager
	FLEXSPACE_BM_BLKDIST_BITS = 16
	FLEXSPACE_BM_BLKDIST_SIZE = (FLEXSPACE_BLOCK_SIZE >> FLEXSPACE_BM_BLKDIST_BITS) + 1 // 65 buckets

	flexLogVersionSize = 12 // 8-byte version + 4-byte CRC32C
	flexLogEntrySize   = 20 // 16-byte packed entry + 4-byte CRC32C
)

func init() {
	static_assert(FLEXSPACE_MAX_OFFSET >= (4<<30), "dont manage small space")
	static_assert(FLEXSPACE_BLOCK_BITS < 32, "one u32 to track one block")
	static_assert(FLEXSPACE_BLOCK_COUNT < (1<<48), "no more than 2^48 blocks")

	// io_uring, not doing atm:
	// static_assert(FLEXSPACE_BM_DEPTH <= 512, "no more than 512 blocks in a ring")

	static_assert(FLEXSPACE_GC_THRESHOLD >= (1<<FLEXSPACE_MAX_EXTENT_BIT), "need some blocks to do the final gc")

	static_assert(memtableWalBufCap >= 4*(MaxKeySize+256), "a fresh memtable buffer must have room for a couple of new keys, even of MaxKeySize")
}

// ======================== Log Entry ========================

type flexOp uint8

const (
	flexOpTreeInsert    flexOp = 0
	flexOpTreeCollapseN flexOp = 1
	flexOpGC            flexOp = 2
	flexOpSetTag        flexOp = 3
)

// encodeLogEntry encodes a 20-byte packed log entry into dst.
// Layout: [8-byte word0][8-byte word1][4-byte CRC32C]
// Packed little-endian bitfields in words: op:2 | p1:48 | p2:48 | p3:30
func encodeLogEntry(dst []byte, op flexOp, p1, p2, p3 uint64) {
	p1 &= 0xffffffffffff
	p2 &= 0xffffffffffff
	p3 &= 0x3fffffff
	word0 := uint64(op) | (p1 << 2) | ((p2 & 0x3fff) << 50)
	word1 := (p2 >> 14) | (p3 << 34)
	binary.LittleEndian.PutUint64(dst[0:8], word0)
	binary.LittleEndian.PutUint64(dst[8:16], word1)
	binary.LittleEndian.PutUint32(dst[16:20], crc32.Checksum(dst[0:16], crc32cTable))
}

// decodeLogEntry decodes a 20-byte packed log entry from src, verifying CRC32C.
func decodeLogEntry(src []byte) (op flexOp, p1, p2, p3 uint64, ok bool) {
	if crc32.Checksum(src[0:16], crc32cTable) != binary.LittleEndian.Uint32(src[16:20]) {
		return
	}
	word0 := binary.LittleEndian.Uint64(src[0:8])
	word1 := binary.LittleEndian.Uint64(src[8:16])
	op = flexOp(word0 & 0x3)
	p1 = (word0 >> 2) & 0xffffffffffff
	p2 = ((word0 >> 50) & 0x3fff) | ((word1 & 0x3ffffffff) << 14)
	p3 = word1 >> 34
	ok = true
	return
}

// ======================== GC Context ========================

type gcQueueItem struct {
	node *LeafNode // leaf node containing the extent (stable during GC)
	poff uint64    // original physical offset of the extent
	len  uint32    // extent length in bytes
	idx  uint32    // index within node.Extents
	buf  []byte    // data read from this extent
}

type gcCtx struct {
	loff               uint64
	queue              [FLEXSPACE_GC_QUEUE_DEPTH]gcQueueItem
	count              uint32
	writeBetweenStages bool
}

// ======================== Block Manager ========================

type blockManager struct {
	file       *FlexSpace
	blkid      uint64   // current block being written
	blkoff     uint64   // offset within current block (0..FLEXSPACE_BLOCK_SIZE)
	flushedOff uint64   // how much of the current block has been written to disk
	buf        []byte   // single 4 MB write buffer
	blkusage   []uint32 // [FLEXSPACE_BLOCK_COUNT] bytes used per block
	blkdist    []uint64 // [FLEXSPACE_BM_BLKDIST_SIZE] usage histogram buckets
	freeBlocks uint64   // count of completely empty blocks

	// deferWrite: the flusher is installing with the readers stopped, so
	// nextBlock leaves the full block's write to it (writePending, after
	// it lets the readers go) instead of writing 4 MB with them waiting.
	deferWrite bool
	// pend is a full block whose bytes are still to be written to disk,
	// if !pend.written; read() serves it from memory either way. Only
	// nextBlock, with the readers stopped, changes which block pend is.
	pend pendingBlock
}

// pendingBlock is a full block left by nextBlock for writePending.
type pendingBlock struct {
	buf      []byte // nil: none
	blkid    uint64
	from, to uint64 // buf[from:to] is to be written
	written  bool
}

// writePending writes the pending block, if any is unwritten. Only the
// flusher, or a caller with the database to itself, calls it.
func (bm *blockManager) writePending() {
	p := &bm.pend
	if p.buf == nil || p.written {
		return
	}
	if testHookPendingWrite != nil {
		testHookPendingWrite()
	}
	if p.to > p.from {
		off := int64(p.blkid*FLEXSPACE_BLOCK_SIZE) + int64(p.from)
		panicOn(writeAtFull(bm.file.fdKV128blocks, p.buf[p.from:p.to], off, "flexspace block manager pending block"))
		atomic.AddInt64(&bm.file.KV128BytesWritten, int64(p.to-p.from))
	}
	p.written = true
}

// testHookPendingWrite, if set, runs as writePending starts a write.
var testHookPendingWrite func()

// dropPending forgets the pending block, written or not, for a caller
// that replaces the file's contents and has the database to itself.
func (bm *blockManager) dropPending() {
	bm.pend = pendingBlock{}
}

func (bm *blockManager) offset() uint64 {
	return bm.blkid*FLEXSPACE_BLOCK_SIZE + bm.blkoff
}

func (bm *blockManager) updateBlkUsage(blkid uint64, delta int32) uint32 {
	oidx := bm.blkusage[blkid] >> FLEXSPACE_BM_BLKDIST_BITS
	bm.blkdist[oidx]--
	if bm.blkusage[blkid] == 0 {
		bm.freeBlocks--
	}
	bm.blkusage[blkid] = uint32(int32(bm.blkusage[blkid]) + delta)
	nidx := bm.blkusage[blkid] >> FLEXSPACE_BM_BLKDIST_BITS
	bm.blkdist[nidx]++
	if bm.blkusage[blkid] == 0 {
		bm.freeBlocks++
	}
	return bm.blkusage[blkid]
}

// findEmptyBlock searches for a block with zero usage.
// Prefers recycled blocks (before fromBlkid) to avoid growing the file.
// If isGC is false, may call GC first to free up blocks.
func (bm *blockManager) findEmptyBlock(fromBlkid uint64, isGC bool) uint64 {
	if !isGC {
		bm.file.GC()
	}
	// An unwritten pending block's place on disk is not free yet.
	busy := ^uint64(0)
	if bm.pend.buf != nil && !bm.pend.written {
		busy = bm.pend.blkid
	}
	// Phase 1: prefer recycled blocks - search from block 0 up to fromBlkid
	for i := uint64(0); i < fromBlkid; i++ {
		if bm.blkusage[i] == 0 && i != busy {
			return i
		}
	}
	// Phase 2: search forward from fromBlkid (extends file if needed)
	for i := fromBlkid; i < FLEXSPACE_BLOCK_COUNT; i++ {
		if bm.blkusage[i] == 0 && i != busy {
			return i
		}
	}
	panic(errors.New("flexspace: cannot find any empty block to write"))
}

// blockFit returns true if size bytes fit in the current block without crossing
// the block boundary.
func (bm *blockManager) blockFit(size uint64) bool {
	return (FLEXSPACE_BLOCK_SIZE - bm.blkoff) >= size
}

// write copies up to min(size, FLEXSPACE_MAX_EXTENT_SIZE, blockRemain) bytes from buf
// into the current block's in-memory buffer, updates usage, and moves to the
// next block if the buffer is full.
// Returns the number of bytes actually written.
func (bm *blockManager) write(buf []byte, size uint64, isGC bool) uint64 {
	remain := uint64(FLEXSPACE_BLOCK_SIZE) - bm.blkoff
	osize := size
	if osize > remain {
		osize = remain
	}
	if osize > FLEXSPACE_MAX_EXTENT_SIZE {
		osize = FLEXSPACE_MAX_EXTENT_SIZE
	}
	copy(bm.buf[bm.blkoff:], buf[:osize])
	bm.blkoff += osize
	bm.updateBlkUsage(bm.blkid, int32(osize))
	if bm.blkoff == FLEXSPACE_BLOCK_SIZE {
		bm.nextBlock(isGC)
	}
	return osize
}

// nextBlock flushes the current block to disk and switches to a new empty block.
// Called only when the current block is full (from write()).
func (bm *blockManager) nextBlock(isGC bool) {
	if !isGC {
		// GC first: it appends what it moves, and may move to a new
		// block itself, so the block to leave is the one after it.
		bm.file.GC()
	}
	oldBlkid := bm.blkid
	newBlkid := uint64(0)
	newBlkid = bm.findEmptyBlock(oldBlkid, true)
	if oldBlkid == newBlkid {
		return // current block is already empty (blkoff==0), nothing to do
	}
	// At most one block waits for its write: an earlier one is written
	// now.
	bm.writePending()
	if bm.deferWrite {
		// The old block becomes the pending one, still read from
		// memory; the buffer of the last pending block, written, is
		// the new block's.
		spare := bm.pend.buf
		if spare == nil {
			spare = make([]byte, FLEXSPACE_BLOCK_SIZE)
		}
		bm.pend = pendingBlock{buf: bm.buf, blkid: oldBlkid, from: bm.flushedOff, to: bm.blkoff}
		bm.buf = spare
	} else if bm.blkoff > bm.flushedOff {
		// Write only the unflushed portion of the current block to disk
		off := int64(oldBlkid*FLEXSPACE_BLOCK_SIZE) + int64(bm.flushedOff)
		panicOn(writeAtFull(bm.file.fdKV128blocks, bm.buf[bm.flushedOff:bm.blkoff], off, "flexspace block manager nextBlock"))
		atomic.AddInt64(&bm.file.KV128BytesWritten, int64(bm.blkoff-bm.flushedOff))
	}
	bm.blkid = newBlkid
	bm.blkoff = 0
	bm.flushedOff = 0
}

// flush persists the current in-memory block's dirty data to disk and syncs.
// Unlike nextBlock, flush does NOT move to a new block - it continues
// filling the current block across sync boundaries.
func (bm *blockManager) flush(isGC bool) {
	bm.writePending()
	if bm.blkoff > bm.flushedOff {
		off := int64(bm.blkid*FLEXSPACE_BLOCK_SIZE) + int64(bm.flushedOff)
		panicOn(writeAtFull(bm.file.fdKV128blocks, bm.buf[bm.flushedOff:bm.blkoff], off, "flexspace block manager flush"))
		atomic.AddInt64(&bm.file.KV128BytesWritten, int64(bm.blkoff-bm.flushedOff))
		bm.flushedOff = bm.blkoff
	}
	panicOn(bm.file.fdKV128blocks.Sync())
	atomic.AddInt64(&bm.file.KV128Fsyncs, 1)
}

// read attempts to satisfy a read from the in-memory buffer.
// Returns number of bytes served (0 if the block is not the current in-memory block).
func (bm *blockManager) read(dst []byte, poff, size uint64) uint64 {
	blkid := poff >> FLEXSPACE_BLOCK_BITS
	buf := bm.buf
	if blkid != bm.blkid {
		// The pending block, written or not, is the same bytes in
		// memory as on disk once written.
		if bm.pend.buf == nil || blkid != bm.pend.blkid {
			return 0
		}
		buf = bm.pend.buf
	}
	blkoff := poff & (FLEXSPACE_BLOCK_SIZE - 1)
	remain := uint64(FLEXSPACE_BLOCK_SIZE) - blkoff
	osize := size
	if osize > remain {
		osize = remain
	}
	copy(dst[:osize], buf[blkoff:])
	return osize
}

// bmCreate allocates a new block manager for ff.
func bmCreate(ff *FlexSpace) *blockManager {
	bm := &blockManager{
		file:       ff,
		blkusage:   make([]uint32, FLEXSPACE_BLOCK_COUNT),
		blkdist:    make([]uint64, FLEXSPACE_BM_BLKDIST_SIZE),
		buf:        make([]byte, FLEXSPACE_BLOCK_SIZE),
		freeBlocks: FLEXSPACE_BLOCK_COUNT,
	}
	bm.blkdist[0] = FLEXSPACE_BLOCK_COUNT // all blocks start in bucket 0 (empty)
	return bm
}

// bmInit reconstructs the block manager state by scanning the FlexTree extents.
func bmInit(bm *blockManager, tree *FlexTree, fd ...vfs.File) {
	bm.dropPending() // the file's contents are being replaced
	bm.blkdist[0] = FLEXSPACE_BLOCK_COUNT
	bm.freeBlocks = FLEXSPACE_BLOCK_COUNT
	maxBlkid := uint64(0)

	// Track the highest physical end offset within each block so we
	// can resume writing at the tail of a partially-filled block
	// instead of always allocating a new empty one.
	var blkHighWater [FLEXSPACE_BLOCK_COUNT]uint64

	nodeID := tree.LeafHead
	for !nodeID.IsIllegal() {
		le := tree.GetLeaf(nodeID)
		for i := uint32(0); i < le.Count; i++ {
			ext := &le.Extents[i]
			if ext.IsHole() {
				continue // holes have no physical storage
			}
			// Handle extents that may span multiple blocks (legacy data).
			poff := ext.Address() // 47-bit physical address (no hole flag)
			remaining := uint64(ext.Len)
			for remaining > 0 {
				blkid := poff >> FLEXSPACE_BLOCK_BITS
				blkEnd := (blkid + 1) << FLEXSPACE_BLOCK_BITS
				inBlock := blkEnd - poff
				if inBlock > remaining {
					inBlock = remaining
				}
				if blkid > maxBlkid {
					maxBlkid = blkid
				}
				bm.updateBlkUsage(blkid, int32(inBlock))
				endInBlock := (poff + inBlock) - (blkid << FLEXSPACE_BLOCK_BITS)
				if endInBlock > blkHighWater[blkid] {
					blkHighWater[blkid] = endInBlock
				}
				poff += inBlock
				remaining -= inBlock
			}
		}
		nodeID = le.Next
	}

	// Find the best block to continue writing in: prefer a partially-filled
	// block with the most remaining space over allocating a new empty one.
	// This avoids the pathology where a handful of small ff.Update calls
	// after reopen allocate a new 4 MB block each time.
	bestBlk := uint64(0)
	bestFree := uint64(0)
	foundPartial := false
	for bid := uint64(0); bid <= maxBlkid; bid++ {
		hw := blkHighWater[bid]
		if hw > 0 && hw < FLEXSPACE_BLOCK_SIZE {
			free := FLEXSPACE_BLOCK_SIZE - hw
			if free > bestFree {
				bestFree = free
				bestBlk = bid
				foundPartial = true
			}
		}
	}

	if foundPartial {
		bm.blkid = bestBlk
		bm.blkoff = blkHighWater[bestBlk]
		bm.flushedOff = blkHighWater[bestBlk]
		// Load existing data into the write buffer so that bm.read()
		// and bm.flush() work correctly for the partial block.
		if len(fd) > 0 && fd[0] != nil {
			blkStart := int64(bestBlk << FLEXSPACE_BLOCK_BITS)
			panicOn(readAtFull(fd[0], bm.buf[:bm.blkoff], blkStart, "flexspace block manager init"))
		}
	} else {
		// isGC=true to avoid recursive GC call during initialization
		bm.blkid = bm.findEmptyBlock(maxBlkid, true)
		bm.blkoff = 0
		bm.flushedOff = 0
	}
}

// ======================== FlexSpace ========================

// FlexSpace is a log-structured file-like address space providing
// insert-range, collapse-range, read, write, and GC operations.
// Corresponds to struct flexfile in flexfile.h/flexfile.c.
//
// FlexSpace itself does no internal locking. Clients must
// guarantee single user at a time; e.g. via FlexDB.ffMu.
//
// The main data file within the FLEXSPACE directory, the file
// that holds all the keys + small values is "FLEXSPACE.KV.SLOT_BLOCKS".
//
// Here's how the block management works:
//
// The FLEXSPACE.KV.SLOT_BLOCKS file is divided into 4 MB blocks. The block
// manager (blockManager) keeps one 4 MB in-memory write buffer and
// appends data into it sequentially:
//
// 1. Writing: When FlexDB flushes a memtable, it calls
// putPassthrough which calls ff.Insert(). Insert copies the
// kv128-encoded bytes into the block manager's buffer at
// the current offset (bm.buf[blkoff:]). If the current block
// can't fit the data, nextBlock() writes the filled buffer to
// disk at blkid × 4MB and moves to the next empty block.
//
// 2. Mapping: Each chunk written gets a physical offset
// (poff = blkid × 4MB + blkoff). That poff is inserted into the
// FlexTree, which maps logical offset -> physical offset. So
// the FlexTree is the indirection layer that lets you read
// kv128 intervals by logical position even though they're
// scattered across 4 MB blocks on disk.
//
// 3. GC: The block manager tracks per-block usage (blkusage[]).
// When data is deleted (Collapse), the block's usage count
// decreases. GC reclaims blocks with low utilization by
// rewriting their live extents into the current write
// block, then freeing the old block.
//
// So "block-managed" means the FLEXSPACE.KV.SLOT_BLOCKS file is a pool of 4 MB blocks
// with an append-only write cursor, a FlexTree for logical -> physical
// mapping, and a GC that reclaims fragmented blocks. It's
// essentially a log-structured store at the block level - writes
// always go to the current block, never overwrite in place.
type FlexSpace struct {
	// beforeSync, if set, runs at the start of every sync, before any
	// FlexSpace data, redo log, or tree checkpoint is written. FlexDB uses it
	// to push buffered VLOG entries to the OS first, so persisted VPtrs never
	// reference VLOG bytes that were lost.
	beforeSync func()

	Path          string
	vfs           vfs.FS
	tree          *FlexTree
	gcGen         atomic.Uint64 // bumped as each GC starts (lowerMiss)
	fdKV128blocks vfs.File      // data file, "FLEXSPACE.KV.SLOT_BLOCKS"
	redoLogFD     vfs.File      // redo log file, "FLEXSPACE.REDO.LOG".
	logBuf        []byte        // in-memory log buffer (cap = FLEXSPACE_LOG_MEM_CAP)
	syncDue       bool          // syncLogFull put off a sync (finishDeferred)
	logBufSize    uint32
	logTotalSize  uint32 // bytes persisted to the log file (including header)
	bm            *blockManager
	gc            gcCtx

	// globalEpoch invalidates per-reader sequential IO cursors.
	globalEpoch uint64

	omitRedoLog bool // when true, skip redo log writes and SyncCoW on every Sync

	// Write-byte counters (accessed atomically)
	KV128BytesWritten   int64 // FLEXSPACE.KV.SLOT_BLOCKS file bytes written
	REDOLogBytesWritten int64 // redo LOG bytes written
	KV128Fsyncs         int64 // FLEXSPACE.KV.SLOT_BLOCKS Sync calls
	REDOLogFsyncs       int64 // FLEXSPACE.REDO.LOG Sync calls

	// Debug counters for bloat investigation (accessed atomically)
	updateCount        int64
	updateGarbageBytes int64
	insertCount        int64
	insertBytes        int64
}

type flexSpaceReadCursor struct {
	pos   Pos
	epoch uint64
	// locate, if set, asks readR for the extents it read (ext), and
	// whether all were on disk (offDisk false): a location a reader with
	// no lock may use (anchorLoc).
	locate  bool
	offDisk bool
	ext     []Offlen
}

// onDisk reports whether the physical bytes [poff, poff+n) are on disk:
// not in the write buffer past what was written out, nor in a pending
// block not yet written. Its caller is the writer, or holds it off.
func (ff *FlexSpace) onDisk(poff, n uint64) bool {
	bm := ff.bm
	b := poff >> FLEXSPACE_BLOCK_BITS
	end := (poff & (FLEXSPACE_BLOCK_SIZE - 1)) + n
	return !((b == bm.blkid && end > bm.flushedOff) ||
		(bm.pend.buf != nil && b == bm.pend.blkid && !bm.pend.written))
}

// ReadLocated is ReadFragmentation that also returns where the bytes are
// on disk, if all are (ok).
func (ff *FlexSpace) ReadLocated(buf []byte, loff, length uint64) (n int, frag uint64, ext []Offlen, ok bool, err error) {
	cursor := flexSpaceReadCursor{locate: true}
	n, err = ff.readR(buf, loff, length, &frag, &cursor)
	return n, frag, cursor.ext, err == nil && !cursor.offDisk, err
}

// ======================== Log helpers ========================

// logMemCap is FLEXSPACE_LOG_MEM_CAP; tests lower it to fill the log.
var logMemCap uint32 = FLEXSPACE_LOG_MEM_CAP

// logFull returns true if the in-memory log buffer is full.
func (ff *FlexSpace) logFull() bool {
	return ff.logBufSize >= logMemCap
}

// logWrite appends a 20-byte log entry to the in-memory buffer.
// Caller guarantees the buffer is not full.
func (ff *FlexSpace) logWrite(op flexOp, p1, p2, p3 uint64) {
	if int(ff.logBufSize)+flexLogEntrySize > len(ff.logBuf) {
		// A record can cross the threshold, and syncLogFull can defer
		// the sync. Allocate the extra space only when needed.
		buf := make([]byte, max(2*len(ff.logBuf), int(ff.logBufSize)+flexLogEntrySize))
		copy(buf, ff.logBuf[:ff.logBufSize])
		ff.logBuf = buf
	}
	encodeLogEntry(ff.logBuf[ff.logBufSize:], op, p1, p2, p3)
	ff.logBufSize += flexLogEntrySize
}

// logSync writes the in-memory buffer to the log file and fdatasyncs.
func (ff *FlexSpace) redoLogFlushAndSync() {
	if ff.logBufSize == 0 {
		return
	}
	panicOn(writeAtFull(ff.redoLogFD, ff.logBuf[:ff.logBufSize], int64(ff.logTotalSize), "flexspace redo log"))
	atomic.AddInt64(&ff.REDOLogBytesWritten, int64(ff.logBufSize))
	ff.logTotalSize += ff.logBufSize
	ff.logBufSize = 0
	ff.redoLogSync()
}

func (ff *FlexSpace) redoLogSync() {
	panicOn(ff.redoLogFD.Sync())
	atomic.AddInt64(&ff.REDOLogFsyncs, 1)
}

// logTruncate resets the log file to zero length.
func (ff *FlexSpace) logTruncate() {
	panicOn(ff.redoLogFD.Truncate(0))
}

// writeLogVersion writes the current tree version as the 12-byte log header
// (8-byte version + 4-byte CRC32C).
func (ff *FlexSpace) writeLogVersion() {
	var buf [12]byte
	binary.LittleEndian.PutUint64(buf[:8], ff.tree.PersistentVersion)
	binary.LittleEndian.PutUint32(buf[8:12], crc32.Checksum(buf[:8], crc32cTable))
	panicOn(writeAtFull(ff.redoLogFD, buf[:], 0, "flexspace redo log version"))
	atomic.AddInt64(&ff.REDOLogBytesWritten, flexLogVersionSize)
	ff.logTotalSize = flexLogVersionSize
	ff.logBufSize = 0
}

// logRedo replays log entries when the log version matches the tree checkpoint.
// After replay it saves the flextree checkpoint.
func (ff *FlexSpace) logRedo() {
	entryBuf := make([]byte, flexLogEntrySize)
	i := uint64(0)
	// Leaf list cursor for GC redo
	gcNodeID := ff.tree.LeafHead
	gcLeaf := (*LeafNode)(nil)
	gcIdx := uint32(0)
	if !gcNodeID.IsIllegal() {
		gcLeaf = ff.tree.GetLeaf(gcNodeID)
	}

	for {
		off := int64(uint64(flexLogVersionSize) + i*uint64(flexLogEntrySize))
		if err := readAtFull(ff.redoLogFD, entryBuf, off, "flexspace redo log"); err != nil {
			break
		}
		op, p1, p2, p3, ok := decodeLogEntry(entryBuf)
		if !ok {
			break // CRC32C mismatch - stop replay
		}
		switch op {
		case flexOpTreeInsert:
			ff.tree.Insert(p1, p2, uint32(p3))
		case flexOpTreeCollapseN:
			ff.tree.Delete(p1, p2)
		case flexOpGC:
			// GC redo: find the extent with poff==p1 (old poff), len==p3,
			// then update its poff to p2 (new poff) in-place.
			if gcLeaf == nil {
				panic("flexspace: invalid GC log - no leaf nodes")
			}
		gcRedoSearch:
			for {
				if gcIdx >= gcLeaf.Count {
					if gcLeaf.Next.IsIllegal() {
						gcLeaf = ff.tree.GetLeaf(ff.tree.LeafHead)
						gcIdx = 0
					} else {
						gcLeaf = ff.tree.GetLeaf(gcLeaf.Next)
						gcIdx = 0
					}
				}
				ext := &gcLeaf.Extents[gcIdx]
				if ext.Poff() == p1 {
					if uint64(ext.Len) != p3 {
						panic("flexspace: GC log inconsistency: len mismatch")
					}
					ext.SetPoff(p2)
					gcLeaf.Dirty = true
					gcIdx++
					break gcRedoSearch
				}
				gcIdx++
			}
		case flexOpSetTag:
			ff.tree.SetTag(p1, uint16(p2))
		default:
			panic("flexspace: log corrupted - unknown op")
		}
		i++
	}
	// Save the replayed state as a new checkpoint
	panicOn(ff.tree.SyncCoW())
}

// VacuumKV replaces two things that must change together: the file of
// intervals, by a rename, and the FlexTree that says where in the file
// each interval is, by a checkpoint. Neither order of the two is safe
// against a crash between them, so a marker says which file goes with
// which tree. The steps, each durable before the next:
//
//  1. the new file, FLEXSPACE.KV.SLOT_BLOCKS.vacuum, complete;
//  2. the marker, FLEXSPACE.KV.SLOT_BLOCKS.vacuum.ready: the version the
//     new tree's checkpoint will have, and the new file's size;
//  3. the new tree's checkpoint: from here the vacuum has happened;
//  4. the rename of the new file over the old;
//  5. the marker removed.
//
// recoverVacuumKV: with both the new file and the marker there, the
// tree's version tells a crash after step 3 (the rename is done now) from
// one before it (the new file is dropped). A new file with no marker is
// not complete; a marker with no new file is step 4 done. The marker is
// gone, durably, before anything else checkpoints the tree: the redo of
// the log here would give the old tree the version the marker names.
const (
	vacuumKVSuffix      = ".vacuum"
	vacuumKVReadySuffix = ".vacuum.ready"
	vacuumKVMagic       = uint64(0x59474b5656414352) // "YGKVVACR"
	vacuumKVMarkerSize  = 28
)

func writeVacuumKVMarker(fs vfs.FS, readyPath string, treeVersion uint64, size int64) error {
	var buf [vacuumKVMarkerSize]byte
	binary.LittleEndian.PutUint64(buf[0:8], vacuumKVMagic)
	binary.LittleEndian.PutUint64(buf[8:16], treeVersion)
	binary.LittleEndian.PutUint64(buf[16:24], uint64(size))
	binary.LittleEndian.PutUint32(buf[24:28], crc32.Checksum(buf[:24], crc32cTable))
	f, err := fs.Create(readyPath, vfs.WriteCategoryUnspecified)
	if err != nil {
		return err
	}
	if _, err := f.Write(buf[:]); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func readVacuumKVMarker(fs vfs.FS, readyPath string) (treeVersion uint64, size int64, ok bool) {
	f, err := fs.Open(readyPath)
	if err != nil {
		return 0, 0, false
	}
	defer f.Close()
	var buf [vacuumKVMarkerSize]byte
	if _, err := io.ReadFull(f, buf[:]); err != nil {
		return 0, 0, false
	}
	if binary.LittleEndian.Uint64(buf[0:8]) != vacuumKVMagic ||
		binary.LittleEndian.Uint32(buf[24:28]) != crc32.Checksum(buf[:24], crc32cTable) {
		return 0, 0, false
	}
	return binary.LittleEndian.Uint64(buf[8:16]), int64(binary.LittleEndian.Uint64(buf[16:24])), true
}

// recoverVacuumKV is called with the data file and the tree open, before
// the redo log is replayed. A passive open changes no file: it reads the
// new file where it lies.
func (ff *FlexSpace) recoverVacuumKV(passive bool) error {
	fs := ff.vfs
	dataPath := filepath.Join(ff.Path, "FLEXSPACE.KV.SLOT_BLOCKS")
	vacuumPath := dataPath + vacuumKVSuffix
	readyPath := dataPath + vacuumKVReadySuffix
	hasNew := fileExists(fs, vacuumPath)
	hasReady := fileExists(fs, readyPath)
	if !hasNew && !hasReady {
		return nil
	}
	forward := false
	if hasNew && hasReady {
		ver, size, ok := readVacuumKVMarker(fs, readyPath)
		if ok && ver == ff.tree.PersistentVersion {
			fi, err := fs.Stat(vacuumPath)
			if err != nil {
				return fmt.Errorf("flexspace: recover vacuum: stat new file: %w", err)
			}
			if fi.Size() != size {
				return fmt.Errorf("flexspace: recover vacuum: the tree (version %d) is the vacuum's, and the new file has %d bytes, not %d",
					ver, fi.Size(), size)
			}
			forward = true
		}
	}
	reopen := func(path string) error {
		ff.fdKV128blocks.Close()
		fd, err := fs.OpenReadWrite(path, vfs.WriteCategoryUnspecified)
		if err != nil {
			return fmt.Errorf("flexspace: recover vacuum: reopen %s: %w", path, err)
		}
		ff.fdKV128blocks = fd
		return nil
	}
	if passive {
		if forward {
			return reopen(vacuumPath)
		}
		return nil
	}
	if forward {
		if err := fs.Rename(vacuumPath, dataPath); err != nil {
			return fmt.Errorf("flexspace: recover vacuum: rename: %w", err)
		}
		if err := syncDir(fs, ff.Path); err != nil {
			return fmt.Errorf("flexspace: recover vacuum: sync directory: %w", err)
		}
		if err := reopen(dataPath); err != nil {
			return err
		}
	}
	// The marker first: the new file with no marker is taken for
	// incomplete, the marker with no new file for a rename done.
	if hasReady {
		if err := fs.Remove(readyPath); err != nil {
			return fmt.Errorf("flexspace: recover vacuum: remove marker: %w", err)
		}
	}
	if hasNew && !forward {
		if err := fs.Remove(vacuumPath); err != nil {
			return fmt.Errorf("flexspace: recover vacuum: remove new file: %w", err)
		}
	}
	if err := syncDir(fs, ff.Path); err != nil {
		return fmt.Errorf("flexspace: recover vacuum: sync directory: %w", err)
	}
	return nil
}

// OpenFlexSpaceCoW opens or creates a FlexSpace using CoW page-based persistence
// for the FlexTree instead of greenpack full-tree serialization.
// The directory will contain: FLEXSPACE.KV.SLOT_BLOCKS, FLEXTREE.COMMIT, FLEXTREE.PAGES, FLEXSPACE.REDO.LOG.
// When omitRedoLog is true, redo log writes are skipped and SyncCoW is called on every Sync.
func OpenFlexSpaceCoW(path string, omitRedoLog bool, fs vfs.FS) (*FlexSpace, error) {
	return openFlexSpaceMode(path, omitRedoLog, fs, false)
}

func openFlexSpaceMode(path string, omitRedoLog bool, fs vfs.FS, passive bool) (*FlexSpace, error) {
	//vv("OpenFlexSpaceCoW with fs = '%#v'", fs)

	if path == "" {
		return nil, fmt.Errorf("flexspace: null path")
	}

	if err := fs.MkdirAll(path, 0755); err != nil {
		return nil, fmt.Errorf("flexspace: mkdir %s: %w", path, err)
	}

	ff := &FlexSpace{
		Path:        path,
		vfs:         fs,
		omitRedoLog: omitRedoLog,
	}

	// Open the data file
	dataPath := filepath.Join(path, "FLEXSPACE.KV.SLOT_BLOCKS")
	//fd, err := fs.OpenFile(dataPath, os.O_RDWR|os.O_CREATE, 0644)
	fd, err := fs.OpenReadWrite(dataPath, vfs.WriteCategoryUnspecified)

	if err != nil {
		return nil, fmt.Errorf("flexspace: open FLEXSPACE.KV.SLOT_BLOCKS: %w", err)
	}
	if !passive {
		if err := fd.Sync(); err != nil {
			fd.Close()
			return nil, err
		}
		atomic.AddInt64(&ff.KV128Fsyncs, 1)
	}
	ff.fdKV128blocks = fd

	// Open or create the FlexTree with CoW persistence
	tree, err := OpenFlexTreeCoW(path, fs)
	if err != nil {
		fd.Close()
		return nil, fmt.Errorf("flexspace: open CoW tree: %w", err)
	}
	ff.tree = tree
	ff.tree.MaxExtentSize = FLEXSPACE_BLOCK_SIZE // prevent cross-block extent merging

	// Finish or undo a VacuumKV that a crash interrupted. Before the
	// redo below, which checkpoints the tree.
	if err := ff.recoverVacuumKV(passive); err != nil {
		ff.fdKV128blocks.Close()
		tree.nodeFD.Close()
		tree.metaFD.Close()
		return nil, err
	}
	fd = ff.fdKV128blocks

	// Open the redo-log file
	logPath := filepath.Join(path, "FLEXSPACE.REDO.LOG")
	//redoLogFD, err := fs.OpenFile(logPath, os.O_RDWR|os.O_CREATE, 0644)
	// pebble/v2/vfs docs: "OpenReadWrite opens the named file for reading and
	// writing. If the file does not exist, it is created."
	redoLogFD, err := fs.OpenReadWrite(logPath, vfs.WriteCategoryUnspecified)

	if err != nil {
		fd.Close()
		tree.nodeFD.Close()
		tree.metaFD.Close()
		return nil, fmt.Errorf("flexspace: open FLEXSPACE.REDO.LOG: %w", err)
	}
	ff.redoLogFD = redoLogFD

	// Crash recovery: replay log if version matches the checkpoint.
	// When omitRedoLog=true there are no log entries to replay.
	if !omitRedoLog && !passive {
		logStat, err := redoLogFD.Stat()
		if err != nil {
			fd.Close()
			redoLogFD.Close()
			tree.nodeFD.Close()
			tree.metaFD.Close()
			return nil, fmt.Errorf("flexspace: stat FLEXSPACE.REDO.LOG: %w", err)
		}
		if logStat.Size() > flexLogVersionSize {
			var versionBuf [12]byte
			if err := readAtFull(redoLogFD, versionBuf[:], 0, "flexspace redo log version"); err == nil {
				logVersion := binary.LittleEndian.Uint64(versionBuf[:8])
				logCRC := binary.LittleEndian.Uint32(versionBuf[8:12])
				if logCRC == crc32.Checksum(versionBuf[:8], crc32cTable) && logVersion == tree.PersistentVersion {
					ff.logRedo()
				}
			}
		}
	}

	// Truncate log and write fresh version header
	if !passive {
		ff.logTruncate()
		ff.writeLogVersion()
		ff.redoLogSync()
	}

	// Allocate in-memory log buffer
	ff.logBuf = make([]byte, FLEXSPACE_LOG_MEM_CAP)
	ff.logBufSize = 0
	ff.logTotalSize = flexLogVersionSize

	// Initialize block manager
	ff.bm = bmCreate(ff)
	if passive {
		func() { defer snapshotIOError(&err); bmInit(ff.bm, ff.tree, ff.fdKV128blocks) }()
		if err != nil {
			ff.closeWithoutCheckpoint()
			return nil, err
		}
	} else {
		bmInit(ff.bm, ff.tree, ff.fdKV128blocks)
	}

	// Initialize GC context
	ff.gc.loff = 0
	ff.gc.count = 0
	ff.gc.writeBetweenStages = false

	ff.globalEpoch = 1

	return ff, nil
}

// Close syncs and cleanly shuts down the FlexSpace.
func (ff *FlexSpace) Close() (kvBlocksOnDiskFootprintBytes int64) {
	ff.Sync() // does syncR which does ff.bm.flush which does fsync on FLEXSPACE.KV128.BLOCKS

	// Save the tree checkpoint
	panicOn(ff.tree.SyncCoW())

	// Truncate log (all changes now in checkpoint).
	// When omitRedoLog=true, SyncCoW in Sync() already committed - skip truncate.
	if !ff.omitRedoLog {
		ff.logTruncate()
	}

	// Destroy block manager (flush remaining data)
	ff.bm.flush(false) // fsyncs FLEXSPACE.KV128.BLOCKS again! do we need to?

	kvBlocksOnDiskFootprintBytes = mustStatFileSize(ff.fdKV128blocks)

	panicOn(ff.fdKV128blocks.Close())
	panicOn(ff.redoLogFD.Close())

	// Close CoW file descriptors (SyncCoW already done above)
	ff.tree.nodeFD.Close()
	ff.tree.metaFD.Close()
	ff.tree.cowEnabled = false

	return
}

// truncateTrailingBlocks shrinks FLEXSPACE.KV.SLOT_BLOCKS by removing empty blocks at the end.
func (ff *FlexSpace) truncateTrailingBlocks() {
	// Find the highest block with non-zero usage
	highBlock := int64(-1)
	for i := int64(FLEXSPACE_BLOCK_COUNT) - 1; i >= 0; i-- {
		if ff.bm.blkusage[i] > 0 {
			highBlock = i
			break
		}
	}
	// Also account for the current write block (it may have buffered data)
	if ff.bm.blkoff > 0 && int64(ff.bm.blkid) > highBlock {
		highBlock = int64(ff.bm.blkid)
	}

	newSize := (highBlock + 1) * FLEXSPACE_BLOCK_SIZE
	if newSize < 0 {
		newSize = 0
	}

	fi, err := ff.fdKV128blocks.Stat()
	if debugTruncate {
		fmt.Printf("DEBUG truncateTrailingBlocks: highBlock=%d newSize=%d fileSize=%d blkid=%d blkoff=%d truncate=%v\n",
			highBlock, newSize, fi.Size(), ff.bm.blkid, ff.bm.blkoff, fi.Size() > newSize)
	}
	panicOn(err)
	if fi.Size() <= newSize {
		return // nothing to truncate
	}
	panicOn(ff.fdKV128blocks.Truncate(newSize))
	vv("did ff.fdKV128blocks.Truncate(newSize = %v)", newSize)

	// If the current write block is beyond the truncated file,
	// reset to the first empty block so we don't write into a gap.
	if int64(ff.bm.blkid)*FLEXSPACE_BLOCK_SIZE >= newSize {
		ff.bm.blkid = ff.bm.findEmptyBlock(0, true)
		ff.bm.blkoff = 0
		ff.bm.flushedOff = 0
	}
}

var debugTruncate = false

// syncR flushes data and log. If the log file exceeds the max size,
// it checkpoints the tree and resets the log.
// isGC=true means we're called from within GC.
func (ff *FlexSpace) syncR(isGC bool) {
	ff.syncRWithCheckpoint(isGC, false)
}

func (ff *FlexSpace) syncRWithCheckpoint(isGC bool, forceCheckpoint bool) {
	ff.syncIO(isGC, forceCheckpoint)
	ff.truncateTrailingBlocks()
}

// syncIO is Sync without truncateTrailingBlocks: it writes and fsyncs the
// current block's unflushed bytes, the redo log and, when due, the CoW
// checkpoint. Of what readers use (the FlexTree's extents and links, the
// block buffer, the block bytes in place) it changes nothing, so it may
// run while they read. truncateTrailingBlocks may move the current block,
// which bm.read consults, and so may not.
func (ff *FlexSpace) syncIO(isGC bool, forceCheckpoint bool) {
	if ff.beforeSync != nil {
		ff.beforeSync()
	}
	ff.bm.flush(isGC) // does fsync on FLEXSPACE.KV128.BLOCKS
	// so this is redundant
	//panicOn(ff.fdKV128blocks.Sync())

	if ff.omitRedoLog {
		// No redo log - always commit tree via CoW
		panicOn(ff.tree.SyncCoW())
	} else if forceCheckpoint {
		// Force a durable FlexTree checkpoint. Once SyncCoW bumps the
		// persistent tree version, reset the redo-log header to that version
		// before allowing later writes to append new redo entries.
		panicOn(ff.tree.SyncCoW())
		ff.logTruncate()
		ff.writeLogVersion()
		ff.redoLogSync()
	} else {
		// Original path: sync redo log, checkpoint only when log is large
		ff.redoLogFlushAndSync()
		if uint64(ff.logTotalSize) >= FLEXSPACE_LOG_MAX_SIZE {
			panicOn(ff.tree.SyncCoW())

			ff.logTruncate()
			ff.writeLogVersion()
			ff.redoLogSync()
		}
	}
}

// syncLogFull is Sync for an operation that has filled the in-memory log.
// While the flusher installs with the readers stopped (bm.deferWrite), the
// sync is put off to finishDeferred, which the flusher calls once it lets
// them go: it fsyncs, and may checkpoint the FlexTree.
func (ff *FlexSpace) syncLogFull() {
	if ff.bm.deferWrite {
		ff.syncDue = true
		return
	}
	ff.Sync()
}

// finishDeferred does what an install with bm.deferWrite left to do: it
// writes the pending block, and the sync syncLogFull put off. The flusher
// calls it with the readers going (syncIO's comment says why it may).
// truncateTrailingBlocks, which may not, waits for the next Sync.
func (ff *FlexSpace) finishDeferred() {
	ff.bm.writePending()
	if ff.syncDue {
		ff.syncDue = false
		if testHookDeferredSync != nil {
			testHookDeferredSync()
		}
		ff.syncIO(false, false)
	}
}

// testHookDeferredSync, if set, runs as finishDeferred starts a put-off
// sync.
var testHookDeferredSync func()

// Sync flushes all in-memory state to disk.
func (ff *FlexSpace) Sync() {
	ff.syncR(false)
}

// SyncCheckpoint flushes all in-memory state and forces a durable FlexTree
// checkpoint even when redo logging is enabled.
func (ff *FlexSpace) SyncCheckpoint() {
	ff.syncRWithCheckpoint(false, true)
}

// Size returns the current logical size of the FlexSpace.
func (ff *FlexSpace) Size() uint64 {
	return ff.tree.MaxLoff
}

// ======================== Read ========================

// Read reads len bytes from loff into buf.
// Returns bytes read or -1 on error.
func (ff *FlexSpace) Read(buf []byte, loff, length uint64) (int, error) {
	var cursor flexSpaceReadCursor
	return ff.readR(buf, loff, length, nil, &cursor)
}

// ReadFragmentation reads and also returns the number of physical extents (frag).
func (ff *FlexSpace) ReadFragmentation(buf []byte, loff, length uint64) (int, uint64, error) {
	var frag uint64
	var cursor flexSpaceReadCursor
	n, err := ff.readR(buf, loff, length, &frag, &cursor)
	return n, frag, err
}

func (ff *FlexSpace) readR(buf []byte, loff, length uint64, frag *uint64, cursor *flexSpaceReadCursor) (int, error) {
	if loff+length > ff.tree.MaxLoff {
		return -1, fmt.Errorf("flexspace: read out of range loff=%d len=%d maxloff=%d", loff, length, ff.tree.MaxLoff)
	}

	// Sequential IO cache: reuse pos if epoch matches and loff matches
	var fp *Pos
	if cursor == nil {
		var local flexSpaceReadCursor
		cursor = &local
	}
	if ff.globalEpoch != cursor.epoch || loff != cursor.pos.GetLoff() {
		cursor.epoch = ff.globalEpoch
		cursor.pos = ff.tree.PosGet(loff)
	}
	fp = &cursor.pos

	if !fp.Valid() {
		return -1, fmt.Errorf("flexspace: read at loff=%d: no extent (maxloff=%d)", loff, ff.tree.MaxLoff)
	}

	b := buf
	tlen := length
	count := uint64(0)
	for tlen > 0 {
		count++
		if fp.node == nil {
			return -1, fmt.Errorf("flexspace: read underflow at loff=%d remaining=%d of %d", loff, tlen, length)
		}
		ext := &fp.node.Extents[fp.Idx]
		slen := uint64(ext.Len - fp.Diff)
		if slen > tlen {
			slen = tlen
		}
		poff := ext.Address() + uint64(fp.Diff)
		if cursor.locate && !cursor.offDisk {
			if ext.IsHole() || !ff.onDisk(poff, slen) {
				cursor.offDisk = true
			} else {
				cursor.ext = append(cursor.ext, Offlen{Poff: poff, Len: slen})
			}
		}

		// Try in-memory buffer first, then disk
		r := ff.bm.read(b, poff, slen)
		if r == 0 {
			if err := readAtFull(ff.fdKV128blocks, b[:slen], int64(poff), "flexspace pread"); err != nil {
				return -1, err
			}
			r = slen
		}
		fp.Forward(slen)
		b = b[slen:]
		tlen -= slen
	}
	if frag != nil {
		*frag = count
	}
	return int(length), nil
}

// ======================== Insert ========================

// insertWithTagR writes len bytes at loff, shifting subsequent data. If tag is
// non-zero, it is applied to the first inserted extent.
// If commit is true, syncs when the log buffer is full.
func (ff *FlexSpace) insertWithTagR(buf []byte, loff, length uint64, tag uint16, commit bool) (int, error) {
	if loff > ff.tree.MaxLoff {
		return -1, fmt.Errorf("flexspace: insert loff=%d > maxloff=%d (no holes)", loff, ff.tree.MaxLoff)
	}
	ff.gc.writeBetweenStages = true
	ff.globalEpoch++

	b := buf
	olen := length
	oloff := loff

	// Ensure the first write fits within a block
	if !ff.bm.blockFit(olen) {
		ff.bm.nextBlock(false)
	}

	for olen > 0 {
		poff := ff.bm.offset()
		tlen := ff.bm.write(b, olen, false)
		extentTag := uint16(0)
		if oloff == loff {
			extentTag = tag
		}
		var r int
		if oloff == ff.tree.MaxLoff {
			r = ff.tree.InsertWTagAppend(poff, uint32(tlen), extentTag)
		} else {
			r = ff.tree.InsertWTag(oloff, poff, uint32(tlen), extentTag)
		}
		if r != 0 {
			return -1, fmt.Errorf("flexspace: insert loff=%d poff=%d len=%d tag=0x%04x failed",
				oloff, poff, tlen, extentTag)
		}
		if !ff.omitRedoLog {
			ff.logWrite(flexOpTreeInsert, oloff, poff, tlen)
			if extentTag != 0 {
				ff.logWrite(flexOpSetTag, oloff, uint64(extentTag), 0)
			}
		}
		oloff += tlen
		olen -= tlen
		b = b[tlen:]
	}
	if !ff.omitRedoLog && commit && ff.logFull() {
		ff.syncLogFull()
	}
	return int(length), nil
}

// insertR writes len bytes at loff, shifting subsequent data.
func (ff *FlexSpace) insertR(buf []byte, loff, length uint64, commit bool) (int, error) {
	return ff.insertWithTagR(buf, loff, length, 0, commit)
}

// Insert inserts len bytes at loff, shifting all subsequent extents right.
func (ff *FlexSpace) Insert(buf []byte, loff, length uint64) (int, error) {
	atomic.AddInt64(&ff.insertCount, 1)
	atomic.AddInt64(&ff.insertBytes, int64(length))
	return ff.insertR(buf, loff, length, true)
}

// InsertWTag inserts len bytes at loff and applies tag to the first inserted
// extent. A non-zero tag prevents the new logical boundary from being merged
// into the previous extent.
func (ff *FlexSpace) InsertWTag(buf []byte, loff, length uint64, tag uint16) (int, error) {
	atomic.AddInt64(&ff.insertCount, 1)
	atomic.AddInt64(&ff.insertBytes, int64(length))
	return ff.insertWithTagR(buf, loff, length, tag, true)
}

// ======================== Collapse ========================

// collapseR deletes len bytes starting at loff, shifting subsequent data left.
func (ff *FlexSpace) collapseR(loff, length uint64, commit bool) error {
	if loff+length > ff.tree.MaxLoff {
		return fmt.Errorf("flexspace: collapse loff=%d len=%d > maxloff=%d", loff, length, ff.tree.MaxLoff)
	}
	ff.gc.writeBetweenStages = true
	ff.globalEpoch++

	// Query extents being collapsed to update block usage.
	// Extents may span multiple blocks (FlexTree merges sequential extents),
	// so split the usage decrement across block boundaries.
	rr := ff.tree.Query(loff, length)
	if rr != nil {
		for i := uint64(0); i < rr.Count; i++ {
			poff := rr.V[i].Poff
			remaining := uint64(rr.V[i].Len)
			for remaining > 0 {
				blkid := poff >> FLEXSPACE_BLOCK_BITS
				blkEnd := (blkid + 1) << FLEXSPACE_BLOCK_BITS
				inBlock := blkEnd - poff
				if inBlock > remaining {
					inBlock = remaining
				}
				ff.bm.updateBlkUsage(blkid, -int32(inBlock))
				poff += inBlock
				remaining -= inBlock
			}
		}
	}
	ff.tree.Delete(loff, length)
	if !ff.omitRedoLog {
		ff.logWrite(flexOpTreeCollapseN, loff, length, 0)
	}

	if !ff.omitRedoLog && commit && ff.logFull() {
		ff.syncLogFull()
	}
	return nil
}

// Collapse deletes len bytes at loff, shifting subsequent extents left.
func (ff *FlexSpace) Collapse(loff, length uint64) error {
	return ff.collapseR(loff, length, true)
}

// ======================== Write ========================

// Write overwrites len bytes at loff. Semantics:
//   - if loff == size: equivalent to Insert (append)
//   - if loff + len > size: truncate tail then Insert
//   - otherwise: Update (collapse old + insert new, same size)
func (ff *FlexSpace) Write(buf []byte, loff, length uint64) (int, error) {
	size := ff.Size()
	if loff > size {
		return -1, fmt.Errorf("flexspace: write loff=%d > size=%d", loff, size)
	}
	if loff == size {
		return ff.Insert(buf, loff, length)
	}
	if loff+length > size {
		if err := ff.Collapse(loff, size-loff); err != nil {
			return -1, err
		}
		return ff.Insert(buf, loff, length)
	}
	return ff.Update(buf, loff, length, length)
}

// ======================== SetTag / GetTag ========================

func (ff *FlexSpace) setTagR(loff uint64, tag uint16, commit bool) error {
	ff.gc.writeBetweenStages = true
	ff.globalEpoch++
	r := ff.tree.SetTag(loff, tag)
	if !ff.omitRedoLog {
		ff.logWrite(flexOpSetTag, loff, uint64(tag), 0)
	}
	if !ff.omitRedoLog && commit && ff.logFull() {
		ff.syncLogFull()
	}
	if r != 0 {
		return fmt.Errorf("flexspace: SetTag loff=%d: not found", loff)
	}
	return nil
}

// SetTag sets the 16-bit tag on the extent at loff.
func (ff *FlexSpace) SetTag(loff uint64, tag uint16) error {
	return ff.setTagR(loff, tag, true)
}

// GetTag returns the tag at loff, or an error if not found.
func (ff *FlexSpace) GetTag(loff uint64) (uint16, error) {
	tag, r := ff.tree.GetTag(loff)
	if r != 0 {
		return 0, fmt.Errorf("flexspace: GetTag loff=%d: not found", loff)
	}
	return tag, nil
}

// ======================== Update ========================

func (ff *FlexSpace) updateR(buf []byte, loff, length, olen uint64, tag uint16) (int, error) {
	if loff+olen > ff.tree.MaxLoff {
		return -1, fmt.Errorf("flexspace: update out of range")
	}
	atomic.AddInt64(&ff.updateCount, 1)
	atomic.AddInt64(&ff.updateGarbageBytes, int64(olen))

	if err := ff.collapseR(loff, olen, false); err != nil {
		return -1, err
	}
	n, err := ff.insertWithTagR(buf, loff, length, tag, false)
	if err != nil {
		return -1, err
	}
	if !ff.omitRedoLog && ff.logFull() {
		ff.syncLogFull()
	}
	return n, nil
}

// Update atomically replaces olen bytes at loff with len bytes from buf.
// The tag (if any) is preserved.
func (ff *FlexSpace) Update(buf []byte, loff, length, olen uint64) (int, error) {
	tag, _ := ff.GetTag(loff)
	return ff.updateR(buf, loff, length, olen, tag)
}

// ======================== Overwrite ========================

// Overwrite writes buf directly to the physical location backing the extent
// at loff, without mutating the FlexTree or writing redo log entries.
// The extent at loff must already exist and have length == len(buf).
// This creates zero garbage - the same physical blocks are reused in-place.
func (ff *FlexSpace) Overwrite(buf []byte, loff uint64, length uint64) error {
	if length == 0 {
		return nil
	}
	if loff+length > ff.tree.MaxLoff {
		return fmt.Errorf("flexspace: overwrite out of range loff=%d len=%d maxloff=%d", loff, length, ff.tree.MaxLoff)
	}

	fp := ff.tree.PosGet(loff)
	if !fp.Valid() {
		return fmt.Errorf("flexspace: overwrite at loff=%d len=%d: no extent (maxloff=%d)", loff, length, ff.tree.MaxLoff)
	}

	b := buf
	remain := length
	for remain > 0 {
		if fp.node == nil {
			return fmt.Errorf("flexspace: overwrite underflow at loff=%d remaining=%d of %d", loff, remain, length)
		}
		ext := &fp.node.Extents[fp.Idx]
		slen := uint64(ext.Len - fp.Diff)
		if slen > remain {
			slen = remain
		}
		poff := ext.Address() + uint64(fp.Diff)

		// Write to in-memory block buffer if it's the current block,
		// otherwise write directly to disk.
		blkid := poff >> FLEXSPACE_BLOCK_BITS
		if blkid == ff.bm.blkid {
			blkoff := poff & (FLEXSPACE_BLOCK_SIZE - 1)
			copy(ff.bm.buf[blkoff:], b[:slen])
			// If we're modifying the already-flushed region of the current
			// block, we must also write to disk since flush() only writes
			// buf[flushedOff:blkoff] (the new data appended after flushedOff).
			if blkoff < ff.bm.flushedOff {
				if err := writeAtFull(ff.fdKV128blocks, b[:slen], int64(poff), "flexspace overwrite"); err != nil {
					return err
				}
			}
		} else {
			if p := &ff.bm.pend; p.buf != nil && blkid == p.blkid {
				// read() serves it from memory: keep that copy right.
				// The disk is written too, whether or not the pending
				// write has been.
				copy(p.buf[poff&(FLEXSPACE_BLOCK_SIZE-1):], b[:slen])
			}
			if err := writeAtFull(ff.fdKV128blocks, b[:slen], int64(poff), "flexspace overwrite"); err != nil {
				return err
			}
		}
		atomic.AddInt64(&ff.KV128BytesWritten, int64(slen))
		fp.Forward(slen)
		b = b[slen:]
		remain -= slen
	}
	return nil
}

// ======================== Defrag ========================

// Defrag rewrites the len bytes at loff as a fresh contiguous physical extent.
func (ff *FlexSpace) Defrag(buf []byte, loff, length uint64) error {
	n, err := ff.Update(buf, loff, length, length)
	if err != nil {
		return err
	}
	if uint64(n) != length {
		return fmt.Errorf("flexspace: defrag partial write")
	}
	return nil
}

// ======================== Fallocate / Ftruncate ========================

// Fallocate pre-allocates size bytes starting at loff by inserting zero data.
// Bug fix: C code used FLEXSPACE_MAX_EXTENT_BIT (5) instead of FLEXSPACE_MAX_EXTENT_SIZE (131072).
func (ff *FlexSpace) Fallocate(loff, size uint64) error {
	remain := size
	off := uint64(0)
	buf := make([]byte, FLEXSPACE_MAX_EXTENT_SIZE)
	for remain > 0 {
		tsize := uint64(FLEXSPACE_MAX_EXTENT_SIZE)
		if tsize > remain {
			tsize = remain
		}
		n, err := ff.Insert(buf[:tsize], loff+off, tsize)
		if err != nil {
			return err
		}
		off += uint64(n)
		remain -= uint64(n)
	}
	return nil
}

// Ftruncate truncates the FlexSpace to size bytes by collapsing the tail.
func (ff *FlexSpace) Ftruncate(size uint64) error {
	fsize := ff.Size()
	if fsize <= size {
		return nil
	}
	return ff.Collapse(size, fsize-size)
}

// ======================== Handler API ========================

// FlexSpaceHandler is a stateful read-only cursor over a FlexSpace.
// Corresponds to struct flexfile_handler.
type FlexSpaceHandler struct {
	file *FlexSpace
	fp   Pos // cached FlexTree position
}

// GetHandler returns a handler positioned at loff.
func (ff *FlexSpace) GetHandler(loff uint64) FlexSpaceHandler {
	return FlexSpaceHandler{
		file: ff,
		fp:   ff.tree.PosGet(loff),
	}
}

// Read reads len bytes from the handler's current position into buf.
func (fh *FlexSpaceHandler) Read(buf []byte, length uint64) (int, error) {
	tlen := length
	b := buf
	tfh := *fh // local copy for advancing
	for tlen > 0 {
		if !tfh.fp.Valid() {
			return -1, fmt.Errorf("flexspace: handler read past end")
		}
		ext := &tfh.fp.node.Extents[tfh.fp.Idx]
		slen := uint64(ext.Len - tfh.fp.Diff)
		if slen > tlen {
			slen = tlen
		}
		poff := ext.Address() + uint64(tfh.fp.Diff)
		ff := tfh.file

		r := ff.bm.read(b, poff, slen)
		if r == 0 {
			if err := readAtFull(ff.fdKV128blocks, b[:slen], int64(poff), "flexspace handler pread"); err != nil {
				return -1, err
			}
		}
		b = b[slen:]
		tlen -= slen
		tfh.fp.Forward(slen)
	}
	return int(length), nil
}

// Forward advances the handler's position by step bytes.
func (fh *FlexSpaceHandler) Forward(step uint64) {
	fh.fp.Forward(step)
}

// ForwardExtent advances the handler to the start of the next extent.
func (fh *FlexSpaceHandler) ForwardExtent() {
	fh.fp.ForwardExtent()
}

// Backward moves the handler's position backward by step bytes.
func (fh *FlexSpaceHandler) Backward(step uint64) {
	fh.fp.Backward(step)
}

// Valid returns true if the handler points to a valid extent.
func (fh *FlexSpaceHandler) Valid() bool {
	return fh.fp.Valid()
}

// Loff returns the current logical offset.
func (fh *FlexSpaceHandler) Loff() uint64 {
	return fh.fp.GetLoff()
}

// Poff returns the current physical offset.
func (fh *FlexSpaceHandler) Poff() uint64 {
	return fh.fp.GetPoff()
}

// GetTag returns the tag at the handler's current position.
func (fh *FlexSpaceHandler) GetTag() (uint16, error) {
	tag, ok := fh.fp.GetTag()
	if !ok {
		return 0, fmt.Errorf("flexspace: handler GetTag: not at extent start")
	}
	return tag, nil
}

// ======================== GC ========================

// garbageMetrics scans the block usage array and returns:
//   - totalLiveBytes: sum of live bytes across all non-empty blocks
//   - totalGarbageBytes: sum of dead bytes across all non-empty blocks
//   - blocksInUse: count of non-empty blocks
//   - lowUtilBlocks: count of non-empty blocks with utilization below threshold
//
// lowUtilPct is a fraction in (0,1]; e.g. 0.25 means blocks with < 25% utilization.
func (ff *FlexSpace) garbageMetrics(lowUtilPct float64) (totalLiveBytes, totalGarbageBytes, blocksInUse, lowUtilBlocks int64) {
	threshold := uint32(float64(FLEXSPACE_BLOCK_SIZE) * lowUtilPct)
	for i := uint64(0); i < FLEXSPACE_BLOCK_COUNT; i++ {
		usage := ff.bm.blkusage[i]
		if usage == 0 {
			continue // empty block, already free
		}
		blocksInUse++
		totalLiveBytes += int64(usage)
		totalGarbageBytes += int64(FLEXSPACE_BLOCK_SIZE) - int64(usage)
		if usage < threshold {
			lowUtilBlocks++
		}
	}
	return
}

// gcNeeded returns true if free blocks are below the threshold.
func (ff *FlexSpace) gcNeeded() bool {
	return ff.bm.freeBlocks < FLEXSPACE_GC_THRESHOLD
}

// gcFindTargets marks blocks in bitmap whose usage is <= threshold.
// Returns the count of blocks marked.
func (ff *FlexSpace) gcFindTargets(bitmap []bool, histBitmap []bool, round int, nfblks uint64) uint64 {
	// Clear bitmap
	for i := range bitmap {
		bitmap[i] = false
	}
	var threshold uint64
	if round == 0 {
		threshold = FLEXSPACE_BLOCK_SIZE - 2*FLEXSPACE_MAX_EXTENT_SIZE
	} else {
		threshold = uint64(FLEXSPACE_BLOCK_SIZE) >> round
	}
	var onfblks uint64
	if round == 0 {
		onfblks = 1 << FLEXSPACE_MAX_EXTENT_BIT // 32
	} else {
		onfblks = (nfblks * uint64((1<<round)-1)) >> round
	}

	count := uint64(0)
	for i := uint64(0); i < FLEXSPACE_BLOCK_COUNT && count < onfblks; i++ {
		usage := uint64(ff.bm.blkusage[i])
		if usage != 0 && usage <= threshold && !bitmap[i] && !histBitmap[i] {
			bitmap[i] = true
			count++
		}
	}
	if round == 0 && count != onfblks {
		// The final round must find exactly 32 blocks or we log and continue
		// (C code panics here; we continue to avoid crashing)
		vv("flexspace: gc final round found %v / %v target blocks", count, onfblks)
	}
	return count
}

// gcAsyncPrepare scans one leaf node's extents and buffers those in target blocks.
func (ff *FlexSpace) gcAsyncPrepare(bitmap []bool) {
	if ff.gc.count >= FLEXSPACE_GC_QUEUE_DEPTH {
		return
	}
	if ff.gc.loff >= ff.Size() {
		ff.gc.loff = 0
	}
	// If writes happened between stages, discard the stale queue
	if ff.gc.writeBetweenStages && ff.gc.count > 0 {
		for i := uint32(0); i < ff.gc.count; i++ {
			ff.gc.queue[i].buf = nil
		}
		ff.gc.count = 0
		ff.gc.loff = 0
	}
	ff.gc.writeBetweenStages = false

	fp := ff.tree.PosGet(ff.gc.loff)
	if !fp.Valid() {
		return
	}
	// Rewind to start of current leaf node
	fp.Rewind()
	ff.gc.loff = fp.GetLoff()

	le := fp.node
	for i := uint32(0); i < le.Count; i++ {
		ext := &le.Extents[i]
		poff := ext.Address()
		length := uint32(ext.Len)
		blkid := poff >> FLEXSPACE_BLOCK_BITS

		ff.gc.loff += uint64(length)

		// Skip extents that cross block boundaries (legacy merged extents).
		// They'll be cleaned up naturally as their individual blocks are GC'd.
		if blkid != (poff+uint64(length)-1)>>FLEXSPACE_BLOCK_BITS {
			continue
		}
		if !bitmap[blkid] {
			continue // not a GC target block
		}

		idx := ff.gc.count
		ff.gc.count++
		ff.gc.queue[idx].node = le
		ff.gc.queue[idx].poff = poff
		ff.gc.queue[idx].len = length
		ff.gc.queue[idx].idx = i

		// Read the data now (before we move it)
		buf := make([]byte, length)
		r := ff.bm.read(buf, poff, uint64(length))
		if r == 0 {
			panicOn(readAtFull(ff.fdKV128blocks, buf, int64(poff), "flexspace gc read"))
		}
		ff.gc.queue[idx].buf = buf

		if ff.gc.count >= FLEXSPACE_GC_QUEUE_DEPTH {
			break
		}
	}
	if ff.gc.loff >= ff.Size() {
		ff.gc.loff = 0 // wrap: we've scanned the whole address space
	}
}

// gcAsyncExecute writes buffered GC items to new locations, logging each move.
// Returns the count of blocks that became completely free.
func (ff *FlexSpace) gcAsyncExecute(histBitmap []bool, commit bool) int {
	if ff.gc.count == 0 {
		return 0
	}
	ff.gc.writeBetweenStages = false
	rblocks := 0

	for i := uint32(0); i < ff.gc.count; i++ {
		item := &ff.gc.queue[i]
		opoff := item.poff
		length := item.len

		// Write to a new block location
		if !ff.bm.blockFit(uint64(length)) {
			ff.bm.nextBlock(true /* isGC */)
		}
		newPoff := ff.bm.offset()
		newBlkid := ff.bm.blkid
		ff.bm.write(item.buf, uint64(length), true /* isGC */)
		histBitmap[newBlkid] = true // blacklist new GC block from future rounds

		// Decrement old block usage (handle cross-block extents from legacy data)
		{
			p := opoff
			rem := uint64(length)
			for rem > 0 {
				oblkid := p >> FLEXSPACE_BLOCK_BITS
				blkEnd := (oblkid + 1) << FLEXSPACE_BLOCK_BITS
				inBlock := blkEnd - p
				if inBlock > rem {
					inBlock = rem
				}
				newUsage := ff.bm.updateBlkUsage(oblkid, -int32(inBlock))
				if newUsage == 0 {
					rblocks++
				}
				p += inBlock
				rem -= inBlock
			}
		}

		// Log the move: p1=old_poff, p2=new_poff, p3=len
		// Use the CURRENT poff from the leaf (which equals opoff since no writes between stages)
		if !ff.omitRedoLog {
			currPoff := item.node.Extents[item.idx].Poff()
			ff.logWrite(flexOpGC, currPoff, newPoff, uint64(length))
		}

		// Update the leaf node in-place
		item.node.Extents[item.idx].SetPoff(newPoff)
		item.node.Dirty = true

		item.buf = nil
	}

	// Propagate dirty flags up: if any child is dirty, mark the parent dirty
	// so SyncCoW can reach all dirty leaves. This is O(tree nodes) but GC
	// is already an expensive operation so the cost is negligible.
	ff.tree.propagateDirtyUp(ff.tree.Root)

	ff.gc.count = 0

	if commit {
		ff.syncR(true)
	}
	return rblocks
}

// gcAsyncQueueFull returns true if the GC queue is full.
func (ff *FlexSpace) gcAsyncQueueFull() bool {
	return ff.gc.count >= FLEXSPACE_GC_QUEUE_DEPTH
}

// GC runs garbage collection if free blocks are below the threshold.
// Iterates up to 4 rounds of decreasing aggressiveness.
func (ff *FlexSpace) GC() {
	if !ff.gcNeeded() {
		return
	}
	// Before anything moves: a reader with no lock drops a page it read
	// from where an anchor's published location said (lowerMiss).
	ff.gcGen.Add(1)
	vv("FlexSpace.GC running")

	// Discard any pending GC queue (we're starting fresh)
	for i := uint32(0); i < ff.gc.count; i++ {
		ff.gc.queue[i].buf = nil
	}
	ff.gc.count = 0
	ff.gc.loff = 0

	bitmap := make([]bool, FLEXSPACE_BLOCK_COUNT)
	histBitmap := make([]bool, FLEXSPACE_BLOCK_COUNT)

	// Four rounds from most conservative (round=3) to most aggressive (round=0).
	// Use int to avoid unsigned-wrap infinite loop (C had u8 i=3; i>=0 bug).
	for _, round := range []int{3, 2, 1, 0} {
		for ff.gcNeeded() &&
			ff.gcFindTargets(bitmap, histBitmap, round, ff.bm.freeBlocks) > 1 {

			ff.gcAsyncPrepare(bitmap)
			for ff.gc.loff != 0 {
				ff.gcAsyncPrepare(bitmap)
				if ff.gcAsyncQueueFull() {
					ff.gcAsyncExecute(histBitmap, false)
				}
			}
			ff.gcAsyncExecute(histBitmap, true)
		}
	}

	if ff.gcNeeded() {
		vv("flexspace: GC failed to reclaim enough blocks (free=%d threshold=%d)",
			ff.bm.freeBlocks, uint64(FLEXSPACE_GC_THRESHOLD))
	}
}

/* note on fixes 2025 March 11, to get gc_test.go
Test_GC1K_write_1k_keys_with_large_values green. (atop 1fc1b32)

Fixes in flexspace.go

1. blockManager struct - Added flushedOff uint64
field to track how much of the current block has
been written to disk.

2. flush() - Changed from nextBlock() (allocate new block)
to writing only the dirty portion buf[flushedOff:blkoff]
and staying on the current block. Blocks now advance only
when genuinely full (via write() -> nextBlock()).

3. nextBlock() - Updated to only write the unflushed
portion and reset flushedOff when advancing.

4. Overwrite() - When overwriting data in the
already-flushed region of the current block (blkoff < flushedOff), also
write directly to disk. Without this, overwrites (e.g.,
from delete tombstones) in the flushed region would be lost
since flush() only writes buf[flushedOff:blkoff].

5. collapseR() - Fixed a latent bug where
cross-block extents (created by FlexTree's extent merging)
caused blkusage underflow. Now splits the usage
decrement across block boundaries.

6. truncateTrailingBlocks() - Reset bm.blkid to the
first empty block when truncation eliminates the current write
block, preventing writes into a gap.

Test updates in flexspace_test.go

Updated TestFlexspace_BlockRecycling and
TestFlexspace_TruncateTrailingBlocks to fill blocks
completely (32 × 128KB = 4MB) rather than relying
on sync to advance blocks.

---
after adding tests, additional fixes were applied:

  flexspace.go - 4 fixes, atop 8f9775a

  1. Set MaxExtentSize = FLEXSPACE_BLOCK_SIZE on open (line ~520): Prevents FlexTree from merging extents across 4MB block boundaries by setting the merge bin size to exactly one
   block.
  2. Fixed bmInit cross-block accounting (line ~282): Replaced single updateBlkUsage(blkid, length) call with a loop that splits the usage increment across block boundaries,
  handling legacy cross-block extents correctly.
  3. Fixed gcAsyncPrepare panic (line ~1218): Replaced panic("GC found extent crossing block boundary") with continue - cross-block extents are skipped and cleaned up naturally
  as individual blocks are GC'd.
  4. Fixed gcAsyncExecute cross-block decrement (line ~1274): Replaced single-block updateBlkUsage with the same cross-block split loop used in collapseR, preventing blkusage
  underflow on legacy data.

  flexspace_test.go - 2 helpers + 8 tests

  Helpers:
  - verifyBlkUsageInvariant(t, ff) - walks all leaf extents, computes expected per-block usage, compares with bm.blkusage[]
  - verifyNoBlockCrossing(t, ff) - verifies no extent spans multiple 4MB blocks

  Tests (all passing):
  1. TestFlexspace_BlkUsageInvariant_InsertCollapse - insert/collapse cycles with full collapse to zero
  2. TestFlexspace_BlkUsageInvariant_OverwriteInFlushedRegion - overwrite in flushed region + reopen
  3. TestFlexspace_BlkUsageInvariant_MultiBlockFill - fill 3 blocks, collapse middle, reuse
  4. TestFlexspace_BlkUsageInvariant_MultiSyncSameBlock - multiple syncs in same block (GC1K scenario)
  5. TestFlexspace_BlkUsageInvariant_Recovery - blkusage correctness after close/reopen cycles
  6. TestFlexspace_BlkUsageInvariant_GC - blkusage after partial collapse
  7. TestFlexspace_NoBlockCrossing_AfterMaxExtentSizeFix - proves MaxExtentSize=4MB prevents cross-block merging
  8. TestFlexspace_BlkUsageInvariant_RandomOps - 500 random insert/collapse/overwrite/sync ops with periodic invariant checks + reopen verification

*/

// Close the files of an incomplete open without advancing recovery state.
func (ff *FlexSpace) closeWithoutCheckpoint() error {
	return errors.Join(ff.fdKV128blocks.Close(), ff.redoLogFD.Close(), ff.tree.nodeFD.Close(), ff.tree.metaFD.Close())
}
