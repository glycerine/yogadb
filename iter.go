package yogadb

import (
	"fmt"
	"sort"
	"sync/atomic"
)

// iterPreFetchKeyCount is the number of keys to prefetch into the iterator's
// span buffer during a single lock acquisition. Subsequent Next() calls
// serve from spans with only an atomic HLC check (no lock).
// With spans, larger values reduce refill frequency with minimal overhead
// since fill is O(intervals) not O(keys).
const iterPreFetchKeyCount = 512 // 512

// tuning notes:
// ; 2048=>11.25; 1024=>10.24; 512=>9.961 nsec; 400=>9.742 nsec; 350=>11.90; 450=>12.69; 600=>10.58; 550=>10.38; 500=>10.08; 400=>12.82; 512=>9.816; 1=>17.5;
// 1=>21.49 'InlineFast=0 ServePrefetch=0 InlineRefill1=93789 InlineRefill2=0 FullRefill=6211 SlowPath=0 HLCStale=0 SnapshotZero=0'
// 2=>13.89, 21.24 'InlineFast=49693 ServePrefetch=0 InlineRefill1=44096 InlineRefill2=0 FullRefill=6211 SlowPath=0 HLCStale=0 SnapshotZero=0'
// 4=>13.28 'InlineFast=74540 ServePrefetch=0 InlineRefill1=19249 InlineRefill2=0 FullRefill=6211 SlowPath=0 HLCStale=0 SnapshotZero=0'
// 8=>10.45 (with:'InlineFast=86963 ServePrefetch=0 InlineRefill1=6826 InlineRefill2=0 FullRefill=6211 SlowPath=0 HLCStale=0 SnapshotZero=0'
// 16=>10.77 InlineFast=93175 ServePrefetch=0 InlineRefill1=3512 InlineRefill2=0 FullRefill=3313 SlowPath=0 HLCStale=0 SnapshotZero=0'
// 32=>9.903,12.69  'InlineFast=93388 ServePrefetch=2204 InlineRefill1=2204 InlineRefill2=0 FullRefill=2204 SlowPath=0 HLCStale=0 SnapshotZero=0'
// 64=>10.65 'InlineFast=93403 ServePrefetch=3958 InlineRefill1=1319 InlineRefill2=0 FullRefill=1320 SlowPath=0 HLCStale=0 SnapshotZero=0'
// 128=>10.83,11.83 'InlineFast=93432 ServePrefetch=5109 InlineRefill1=729 InlineRefill2=0 FullRefill=730 SlowPath=0 HLCStale=0 SnapshotZero=0'
// 256=>10.99 'InlineFast=93513 ServePrefetch=5724 InlineRefill1=381 InlineRefill2=0 FullRefill=382 SlowPath=0 HLCStale=0 SnapshotZero=0'
// 320=>15.44, 'InlineFast=93537 ServePrefetch=5848 InlineRefill1=307 InlineRefill2=0 FullRefill=308 SlowPath=0 HLCStale=0 SnapshotZero=0'
// 350=>12.69 'InlineFast=93507 ServePrefetch=5928 InlineRefill1=282 InlineRefill2=0 FullRefill=283 SlowPath=0 HLCStale=0 SnapshotZero=0'
// 400=>10.82 'InlineFast=93789 ServePrefetch=5714 InlineRefill1=248 InlineRefill2=0 FullRefill=249 SlowPath=0 HLCStale=0 SnapshotZero=0'
// 450=>14.22 'InlineFast=93789 ServePrefetch=5714 InlineRefill1=248 InlineRefill2=0 FullRefill=249 SlowPath=0 HLCStale=0 SnapshotZero=0'
// 512=>9.998 'InlineFast=93789 ServePrefetch=5714 InlineRefill1=248 InlineRefill2=0 FullRefill=249 SlowPath=0 HLCStale=0 SnapshotZero=0'
// 1024=>12.95 'InlineFast=93789 ServePrefetch=5714 InlineRefill1=248 InlineRefill2=0 FullRefill=249 SlowPath=0 HLCStale=0 SnapshotZero=0'
// 5120=>9.898 'InlineFast=93789 ServePrefetch=5714 InlineRefill1=248 InlineRefill2=0 FullRefill=249 SlowPath=0 HLCStale=0 SnapshotZero=0'

// flexCursor holds the stateful position within FlexSpace's sparse index tree.
// Instead of re-seeking from the root on every Next(), it maintains a pointer
// to the current leaf node, anchor index, and position within the cached interval.
type flexCursor struct {
	node      *memSparseIndexTreeNode // current leaf in sparse index tree
	anchorIdx int                     // index within node.anchors[]
	shift     int64                   // accumulated shift for this node
	fce       *intervalCacheEntry     // currently loaded interval cache entry
	partition *intervalCachePartition // partition owning fce (for release)
	kvIdx     int                     // position within rows
	// rows: the current interval's rows, never written while the cursor
	// has them (fce's kvs[:count] when it was positioned).
	rows       []KV
	positioned bool // true if cursor has a valid position
	// lf: a View's cursor, with no lock (iter_lockfree.go); anchor is
	// the interval rows are of.
	lf     bool
	anchor *dbAnchor
	// rit, over reader index ritOf, is at anchor (lfIter).
	rit   ridxIter
	ritOf *readerIndex
}

// release drops the reference on the currently held cache entry.
func (fc *flexCursor) release() {
	fc.rows = nil
	if fc.fce != nil && fc.partition != nil {
		fc.partition.releaseEntry(fc.fce)
		fc.fce = nil
		fc.partition = nil
	}
}

// reset clears all cursor state.
func (fc *flexCursor) reset() {
	fc.release()
	fc.node = nil
	fc.anchorIdx = 0
	fc.shift = 0
	fc.kvIdx = 0
	fc.positioned = false
}

// maxPrefetchSpans is the max number of interval spans per prefetch fill.
// With ~32 keys per interval and 512 keys to prefetch: ceil(512/32)+1 = 17.
// We use 24 for safety (empty intervals, tombstone-only intervals, etc.).
const maxPrefetchSpans = 24

// prefetchSpan records a contiguous range within one interval's kvs slice.
// Used to defer per-KV access from prefetchFill (under lock) to servePrefetch (no lock).
type prefetchSpan struct {
	kvs []KV // slice into cache interval, pre-sliced to [:count] for BCE
	pos int  // next index to serve
	end int  // forward: pos < end; reverse: pos >= end (end is lower bound)
}

// ====================== Iterator ======================
//
// Iter is a stateful, prefetching iterator over the merged view of:
//   - Active memtable (highest priority)
//   - Inactive memtable (currently does not exists; it removed
//     completely for simplicity and correctness)
//   - FlexSpace via sparse index (lowest priority)
//
// Iterators are created within a transaction via rwDB.NewIter() or
// roDB.NewIter(). The transaction holds the lock; the iterator does
// not manage locks itself. Multiple iterators can coexist within
// one transaction. All iterators are auto-closed when the transaction
// callback returns, but may be closed earlier via it.Close().
//
// Zero-copy access to cache memory and the memtable key arena is safe because
// the transaction holds a lock (write lock for Update, read lock for View).
//
// Large values (stored in VLOG) are not fetched by default. Use
// Large() to check and FetchV() to fetch on demand.
// iterIOErr is a sentinel panic value for FlexSpace I/O errors during
// iteration. Update/View/Find/Get recover it and return as error.
type iterIOErr struct{ err error }

func iterIOPanic(err error) { panic(iterIOErr{err}) }

// Iter is an iterator, used to traverse key-value pairs in sorted order.
//
// Policy on VLOG large values: by default, an iteration should never automatically pull in
// big values. Let the user do that in the code that uses the iterator, only
// if they so wish.
//
// db.go internals set Iter.skipValues and Iter.lazyLarge flags, but they
// are never read anywhere in the iterator routines, at the moment.
type Iter struct {
	db *FlexDB
	// ses is the session of the transaction the iterator belongs to:
	// in debug mode its methods check the calling goroutine.
	ses *SessionPerGoro

	x bool // true iff we have exclusive write access to the db. as in: under a WriteTx.

	// pKV points to the current key-value pair. It may point directly into
	// cache memory or hold a key borrowed from the memtable key arena, so
	// user-facing accessors must not write through it or retain borrowed fields.
	pKV *KV

	valid      bool
	dir        int // 1=forward, -1=backward (informational)
	closed     bool
	lazyLarge  bool
	skipValues bool

	// Hot in Seek and Next: ahead of the big fields, as a fresh Iter
	// misses on each line it first touches.
	pfSpanCount int // number of recorded spans
	pfSpanIdx   int // current span being served

	// Stateful FlexSpace cursor for O(1) amortized forward iteration.
	fc flexCursor

	// S is the snapshot the iterator reads the memtables at (MVCC.md,
	// step 3b): hlcLatest under a WriteTx or with the writers stopped.
	S HLC
	// mem, if set, is the memtables the iterator reads: its View's. Else
	// it reads the current ones (curMem).
	mem *memView

	// lease: a View's iterator, reading while writers, rotations and
	// installs go on (MVCC.md, step 3c). It holds a read stripe only while
	// it touches the lower layer (lowerEnter), and when it finds the lower
	// layer changed since (lowerGen), it finds its place there again by
	// key (lp*: the key its lower-layer cursor is at, recorded on leaving).
	lease       bool
	lowerHeld   bool
	lowerStripe uint32
	lowerGen    uint64
	lpOK        bool
	lpRev       bool
	lpStrict    bool
	lpKey       string

	// memEmptyAtS caches, for a read-only iterator, whether the memtables
	// had nothing when first asked (memEmpty).
	memEmptyKnown, memEmptyAtS bool

	// HLC snapshot for fast-path version detection.
	// If db.hlc hasn't changed since snapshotHLC, no mutations occurred
	// and the FlexSpace cursor remains valid - use the fast path.
	snapshotHLC HLC

	// memMerge: a forward scan over non-empty memtables (mergedNext).
	// FlexSpace's rows come from the prefetch spans, as when the
	// memtables are empty, and the memtables' from mc, which is at the
	// smallest of their entries not yet served.
	memMerge bool
	mc       memCursors
	// gmc is where the gathering of a memMerge scan's batches has got to
	// in the memtables (gatherVPtrs).
	gmc *memCursors

	// Reusable buffers for key/value copies to avoid allocation per Next().
	keyBuf []byte
	valBuf []byte
	kvBuf  KV

	// fetchBuf holds the VLOG value FetchV/GetAnySize return, borrowed
	// until the iterator moves, so a scan reading every value reuses
	// one buffer instead of allocating per row.
	fetchBuf []byte

	// mergedKV and mergedVal hold the entry a memtable+FlexSpace merged
	// seek returns, reused from row to row: the callers save the
	// current key before seeking again, and values are borrowed until
	// the iterator moves.
	mergedKV  KV
	mergedVal []byte

	// Lazy value resolution. When pKV points into interval-cache memory,
	// valueNeedsCopy is true and the first value accessor copies into valBuf.
	// When pKV is an owned merged result, accessors can return pKV.Value
	// directly. In either case, key-only scans do no value work.
	valueResolved  bool
	valueNeedsCopy bool

	// Diagnostic counters for profiling Next() path distribution.
	// Check with it.PathCounts() after iteration.
	// cntInlineFast    int64 // served from inline fast path (common case)
	// cntServePrefetch int64 // served from servePrefetch (tombstone/span boundary)
	// cntInlineRefill1 int64 // inline refill within fast path (same interval)
	// cntInlineRefill2 int64 // inline refill at refill entry (same interval)
	// cntFullRefill    int64 // called prefetchFillFlexSpaceOnly
	// cntSlowPath      int64 // hit releaseIterState slow path
	// cntHLCStale      int64 // HLC mismatch invalidated prefetch
	// cntSnapshotZero  int64 // snapshotHLC was 0 at refill check

	// Prefetch spans: recorded during fill (under lock), served lazily.
	// Each span references a contiguous range within a cache interval's kvs[].
	// Fill is O(intervals), not O(keys) - just records slice boundaries.
	// Per-KV access (tombstone check, pointer deref) deferred to servePrefetch.
	pfSpans [maxPrefetchSpans]prefetchSpan

	// Sequential VLOG readahead for value scans (see vlogReadahead).
	ra vlogReadahead

	// Parallel reads of scattered VLOG values ahead of a forward scan
	// (see vlogScatter). Sequential scans need only ra. sc2 is the
	// batch read ahead of sc's (scatterExtend), served once sc is done.
	sc            *vlogScatter
	sc2           *vlogScatter
	scatterMisses int // consecutive values outside the readahead window
	// scatterStarts counts the batches started for a value the scan
	// already wanted: those not read ahead. singleReads counts the values
	// a forward scan read on its own goroutine, outside any batch.
	scatterStarts int
	singleReads   int
}

// PathCounts returns diagnostic counters showing which Next() code paths were taken.
// func (it *Iter) PathCounts() string {
// 	return fmt.Sprintf(
// 		"InlineFast=%d ServePrefetch=%d InlineRefill1=%d InlineRefill2=%d FullRefill=%d SlowPath=%d HLCStale=%d SnapshotZero=%d",
// 		it.cntInlineFast, it.cntServePrefetch, it.cntInlineRefill1, it.cntInlineRefill2,
// 		it.cntFullRefill, it.cntSlowPath, it.cntHLCStale, it.cntSnapshotZero)
// }

// ---- a View's iterator and the lower layer (MVCC.md, step 3c) ----

// lowerEnter takes a read stripe for a leased iterator about to touch the
// lower layer, unless it holds one; it reports whether it took one, for
// lowerExit. If the lower layer was changed since the iterator last held
// a stripe (an install, under a sweep of the read stripes), the
// iterator's lower-layer cursor is found again by key. What the iterator
// keeps meanwhile does not change: its memtables (View's, intact:
// reuse_safe), its ordered-index slices, and the interval rows its spans
// cover (changed copy-on-write while a View is open). Reading the lower
// layer as it is now gives, at S, what it gave before (lookup_newest,
// cand_stable).
func (it *Iter) lowerEnter() bool {
	if !it.lease || it.lowerHeld || it.fc.lf {
		return false
	}
	l := &it.db.topMutRW
	it.lowerStripe = l.lockRead()
	it.lowerHeld = true
	if g := l.lowerGen.Load(); g != it.lowerGen {
		it.lowerGen = g
		it.refindLower()
	}
	return true
}

func (it *Iter) lowerExit(took bool) {
	if !took {
		return
	}
	it.noteLowerPlace()
	it.lowerHeld = false
	it.db.topMutRW.unlockRead(it.lowerStripe)
}

// noteLowerPlace records, as a key, where the lower-layer cursor is: the
// key it is at, or past the last key of its interval when it has used
// them all. Caller holds a read stripe.
func (it *Iter) noteLowerPlace() {
	fc := &it.fc
	if !fc.positioned || fc.rows == nil {
		it.lpOK = false
		return
	}
	n := len(fc.rows)
	if n == 0 {
		return // keep the last place
	}
	it.lpOK, it.lpRev = true, it.dir < 0
	switch {
	case !it.lpRev && fc.kvIdx < n:
		it.lpKey, it.lpStrict = fc.rows[max(fc.kvIdx, 0)].Key, false
	case !it.lpRev:
		it.lpKey, it.lpStrict = fc.rows[n-1].Key, true
	case fc.kvIdx >= 0 && fc.kvIdx < n:
		it.lpKey, it.lpStrict = fc.rows[fc.kvIdx].Key, false
	case fc.kvIdx < 0:
		it.lpKey, it.lpStrict = fc.rows[0].Key, true
	default:
		it.lpKey, it.lpStrict = fc.rows[n-1].Key, false
	}
}

// refindLower positions the lower-layer cursor again at the place
// noteLowerPlace recorded, in the lower layer as it is now. Caller holds a
// read stripe.
func (it *Iter) refindLower() {
	fc := &it.fc
	if !fc.positioned || !it.lpOK {
		return
	}
	fc.reset()
	var err error
	if it.lpRev {
		err = it.db.flexCursorSeekLE(fc, it.lpKey, it.lpStrict)
	} else {
		err = it.db.flexCursorSeekGE(fc, it.lpKey, it.lpStrict)
	}
	if err != nil {
		fc.positioned = false
		iterIOPanic(err)
	}
}

// nextLeased is Next's common case for a leased iterator, forward over
// spans and memtable cursors, which takes a read stripe only to refill
// the spans. It reports false for every other case, which Next does
// holding a stripe.
func (it *Iter) nextLeased() bool {
	if it.dir != 1 || it.snapshotHLC == 0 {
		return false
	}
	if it.memMerge {
		it.mergedNext() // spanPeek refills under a stripe
		return true
	}
	if it.pfSpanIdx >= it.pfSpanCount {
		return false
	}
	if it.servePrefetch() {
		return true
	}
	it.prefetchFillFlexSpaceOnly()
	if !it.serveRefilling() {
		it.valid = false
	}
	return true
}

// readOnly: the iterator reads at a snapshot of a View, with the writers
// running (MVCC.md, step 3b). What it can see does not change.
func (it *Iter) readOnly() bool { return it.S != hlcLatest }

// clock is what the iterator watches to notice a change to what it reads:
// the HLC, for an iterator that sees writes as they are made (its own,
// under a WriteTx). For a read-only one nothing it can see changes
// (vis_stable, newest_kept and cand_stable in
// formal/lean/NewLocking/MVCC.lean; in step 3b the lower layer is fixed
// for the View's lifetime), so it is a constant, never zero.
func (it *Iter) clock() HLC {
	if it.readOnly() {
		return it.S + 1
	}
	return it.db.hlc.Aload()
}

// memEmpty reports that the memtables hold nothing the iterator can
// see. For a read-only iterator, memtables found empty after its
// snapshot was taken hold nothing at or below it from then on: every
// write at or below the snapshot was in them already.
func (it *Iter) memEmpty() bool {
	if !it.readOnly() {
		return it.db.memEmpty()
	}
	if !it.memEmptyKnown {
		it.memEmptyAtS, it.memEmptyKnown = it.mems().empty(), true
	}
	return it.memEmptyAtS
}

// mems is the memtables the iterator reads.
func (it *Iter) mems() memView {
	if it.mem != nil {
		return *it.mem
	}
	return it.db.curMem()
}

// releaseIterState releases all stateful cursor resources.
func (it *Iter) releaseIterState() {
	it.fc.reset()
	it.snapshotHLC = 0
	// mc and gmc hold something only after a merged seek; zeroing them
	// otherwise would write a dozen lines of a fresh Iter for nothing.
	if it.memMerge {
		it.mc.reset()
		if it.gmc != nil {
			it.gmc.reset()
		}
	}
	it.memMerge = false
	// Nil out span kvs slices so the GC can collect evicted cache entries
	// that these spans may be the sole remaining reference to.
	for i := it.pfSpanIdx; i < it.pfSpanCount; i++ {
		it.pfSpans[i].kvs = nil
	}
	it.pfSpanCount = 0
	it.pfSpanIdx = 0
}

// prefetchFillFlexSpaceOnly records span descriptors for upcoming KV entries
// by walking the FlexSpace cursor forward. O(intervals) not O(keys) - just
// saves slice boundaries (~3 spans), no per-KV data access under the lock.
// Per-KV work (tombstone check, pointer deref) is deferred to servePrefetch.
// Caller must hold topMutRW.RLock().
func (it *Iter) prefetchFillFlexSpaceOnly() {
	took := it.lowerEnter()
	defer it.lowerExit(took)
	it.pfSpanCount = 0
	it.pfSpanIdx = 0
	it.prefetchFillFrom(0)
}

// prefetchExtend appends the spans of up to iterPreFetchKeyCount more
// entries after the ones not yet served, which it first moves to the
// front, and returns the index of the first new span. Caller must hold
// topMutRW.RLock().
func (it *Iter) prefetchExtend() int {
	took := it.lowerEnter()
	defer it.lowerExit(took)
	n := copy(it.pfSpans[:], it.pfSpans[it.pfSpanIdx:it.pfSpanCount])
	for i := n; i < it.pfSpanCount; i++ {
		it.pfSpans[i].kvs = nil
	}
	it.pfSpanIdx, it.pfSpanCount = 0, n
	it.prefetchFillFrom(n)
	return n
}

// prefetchFillFrom records spans from index nSpans on.
func (it *Iter) prefetchFillFrom(nSpans int) {
	total := 0

	for total < iterPreFetchKeyCount && nSpans < maxPrefetchSpans {
		if !it.fc.positioned || it.fc.rows == nil {
			break
		}
		count := len(it.fc.rows)
		idx := it.fc.kvIdx
		if idx >= count {
			if err := it.db.flexCursorNextInterval(&it.fc); err != nil {
				iterIOPanic(err)
				break
			}
			continue
		}

		// How many entries to claim from this interval.
		n := count - idx
		if n > iterPreFetchKeyCount-total {
			n = iterPreFetchKeyCount - total
		}

		it.pfSpans[nSpans] = prefetchSpan{
			kvs: it.fc.rows[:count], // BCE hint: pre-sliced
			pos: idx,
			end: idx + n,
		}
		nSpans++
		total += n

		it.fc.kvIdx = idx + n
		if it.fc.kvIdx >= count {
			if err := it.db.flexCursorNextInterval(&it.fc); err != nil {
				iterIOPanic(err)
				break
			}
		}
	}
	it.pfSpanCount = nSpans
}

// servePrefetch walks forward through prefetch spans, skipping tombstones,
// and sets pKV to the next valid entry. Returns true if an entry was served.
// Runs outside the lock.
//
// The common case (next entry in current span, not a tombstone) is inlined
// into Next() via servePrefetchInline to avoid function call overhead.
// This full version handles span exhaustion and tombstone runs.
func (it *Iter) servePrefetch() bool {
	for it.pfSpanIdx < it.pfSpanCount {
		span := &it.pfSpans[it.pfSpanIdx]
		pos := span.pos
		// Reslice to span.end so the compiler can eliminate
		// bounds checks: pos < len(kvs) is proven by the loop condition.
		kvs := span.kvs[:span.end]
		for pos < len(kvs) {
			pkv := &kvs[pos] // BCE: pos < len(kvs)
			pos++
			if pkv.isTombstone() {
				continue
			}
			span.pos = pos
			it.pKV = pkv
			it.valueNeedsCopy = true
			it.valueResolved = false
			it.valid = true
			it.dir = 1
			return true
		}
		span.pos = pos
		span.kvs = nil // release reference to cache entry backing array
		it.pfSpanIdx++
	}
	// All spans exhausted (possibly all tombstones). Don't set valid=false;
	// let the caller fall through to refill.
	return false
}

// serveRefilling serves the next entry of the prefetch spans the caller
// has just filled, filling them again from the FlexSpace cursor as long
// as what they hold is all tombstones: a fill takes at most
// iterPreFetchKeyCount entries, and a run of deleted keys longer than
// that (an op log's truncated prefix) must not end the scan. It reports
// false only when a fill finds nothing more. Each fill takes at least one
// entry, so it ends.
func (it *Iter) serveRefilling() bool {
	for it.pfSpanCount > 0 {
		if it.servePrefetch() {
			return true
		}
		it.prefetchFillFlexSpaceOnly()
	}
	return false
}

// serveRefillingReverse is serveRefilling for a backward scan.
func (it *Iter) serveRefillingReverse() bool {
	for it.pfSpanCount > 0 {
		if it.servePrefetchReverse() {
			return true
		}
		it.prefetchFillFlexSpaceReverse()
	}
	return false
}

// reuseAppend appends src to buf, reusing buf's capacity when possible.
func reuseAppend(buf, src []byte) []byte {
	if cap(buf) >= len(src) {
		buf = buf[:len(src)]
		copy(buf, src)
		return buf
	}
	return append(buf[:0], src...)
}

func (it *Iter) currentValueBytes(src []byte) []byte {
	if len(src) == 0 {
		it.valueResolved = true
		return nil
	}
	if !it.valueNeedsCopy {
		return src
	}
	if !it.valueResolved {
		it.valBuf = reuseAppend(it.valBuf, src)
		it.valueResolved = true
	}
	return it.valBuf
}

// ====================== stateful FlexSpace cursor ======================

// flexCursorSeekGE positions the flexCursor at the first KV >= target in FlexSpace.
// If strict is true, skips exact matches. The cursor holds a refcounted cache entry;
// callers read the KV directly from fc.rows[fc.kvIdx] (zero-copy).
// Caller must hold topMutRW.RLock().
func (db *FlexDB) flexCursorSeekGE(fc *flexCursor, target string, strict bool) error {
	if fc.lf {
		return db.lfSeekGE(fc, target, strict)
	}
	fc.release()
	fc.positioned = false

	t := db.tree
	if t == nil || t.root == nil {
		return nil
	}

	var nh memSparseIndexTreeHandler
	var node *memSparseIndexTreeNode
	var anchorIdx int
	var shift int64

	t.findAnchorPos(target, &nh)
	node = nh.node
	anchorIdx = nh.idx
	shift = nh.shift

	if node == nil || node.count == 0 {
		return nil
	}

	for {
		if anchorIdx >= node.count {
			next := node.next
			if next == nil {
				return nil
			}
			node = next
			anchorIdx = 0
			nh2 := memSparseIndexTreeHandler{node: node}
			memSparseIndexTreeHandlerInfoUpdate(&nh2)
			shift = nh2.shift
		}

		anchor := node.anchors[anchorIdx]
		if anchor == nil || anchor.psize == 0 {
			anchorIdx++
			continue
		}

		anchorLoff := uint64(anchor.loff + shift)
		partition := db.cache.getPartition(anchor)
		fce, err := partition.getEntry(anchor, anchorLoff, db)
		if err != nil {
			partition.releaseEntry(fce)
			return err
		}

		if fce.count == 0 {
			partition.releaseEntry(fce)
			anchorIdx++
			continue
		}

		idx := sort.Search(fce.count, func(i int) bool {
			return fce.kvs[i].Key >= target
		})
		if strict && idx < fce.count && fce.kvs[idx].Key == target {
			idx++
		}
		if idx < fce.count {
			fc.node = node
			fc.anchorIdx = anchorIdx
			fc.shift = shift
			fc.fce = fce
			fc.rows = fce.kvs[:fce.count:fce.count]
			fc.partition = partition
			fc.kvIdx = idx
			fc.positioned = true
			return nil
		}

		partition.releaseEntry(fce)
		anchorIdx++
	}
}

// flexCursorAdvance moves the flexCursor to the next position.
// After calling, check fc.positioned and read fc.rows[fc.kvIdx] directly.
// Caller must hold topMutRW.RLock().
func (db *FlexDB) flexCursorAdvance(fc *flexCursor) error {
	if !fc.positioned {
		return nil
	}

	// Try next entry in current interval - the common fast path (no alloc, no function call overhead)
	fc.kvIdx++
	if fc.rows != nil && fc.kvIdx < len(fc.rows) {
		return nil // still in same interval, zero-copy
	}

	return db.flexCursorNextInterval(fc)
}

// flexCursorNextInterval crosses an interval boundary: releases the current
// cache entry and advances to the next anchor. Called when we know kvIdx >= count.
// Caller must hold topMutRW.RLock().
func (db *FlexDB) flexCursorNextInterval(fc *flexCursor) error {
	if fc.lf {
		return db.lfNextInterval(fc)
	}
	// Inline release - skip nil checks since callers ensure fce is set.
	fc.rows = nil
	if fc.fce != nil {
		fc.partition.releaseEntry(fc.fce)
		fc.fce = nil
	}
	fc.anchorIdx++

	node := fc.node
	anchorIdx := fc.anchorIdx
	shift := fc.shift

	for {
		if node == nil {
			fc.positioned = false
			return nil
		}
		if anchorIdx >= node.count {
			node = node.next
			if node == nil {
				fc.positioned = false
				return nil
			}
			anchorIdx = 0
			nh2 := memSparseIndexTreeHandler{node: node}
			memSparseIndexTreeHandlerInfoUpdate(&nh2)
			shift = nh2.shift
		}

		anchor := node.anchors[anchorIdx]
		if anchor == nil || anchor.psize == 0 {
			anchorIdx++
			continue
		}

		partition := &db.cache.partitions[anchor.partitionID]

		// Lock-free fast path: if anchor already has a cached entry,
		// acquire a reference without taking the partition lock.
		fce := anchor.loadFce()
		if fce != nil {
			atomic.AddInt32(&fce.refcnt, 1)
			// Verify entry wasn't evicted between load and refcnt bump.
			// If evicted, anchor.fce is nil (or a new entry). Our refcnt
			// bump on the old entry is harmless - just undo and fall back.
			if anchor.loadFce() == fce && !fce.loading.Load() {
				if fce.loadErr != nil {
					partition.releaseEntry(fce)
					return fce.loadErr
				}
				if fce.count == 0 {
					partition.releaseEntry(fce)
					anchorIdx++
					continue
				}
				atomic.StoreInt32(&fce.access, intervalCacheEntryChance)
				fc.node = node
				fc.anchorIdx = anchorIdx
				fc.shift = shift
				fc.fce = fce
				fc.rows = fce.kvs[:fce.count:fce.count]
				fc.partition = partition
				fc.kvIdx = 0
				return nil
			}
			// Race lost or still loading - release and use locked path.
			atomic.AddInt32(&fce.refcnt, -1)
		}

		// Slow path: cache miss or loading - go through getEntry.
		anchorLoff := uint64(anchor.loff + shift)
		fce, err := partition.getEntry(anchor, anchorLoff, db)
		if err != nil {
			partition.releaseEntry(fce)
			return err
		}

		if fce.count == 0 {
			partition.releaseEntry(fce)
			anchorIdx++
			continue
		}

		fc.node = node
		fc.anchorIdx = anchorIdx
		fc.shift = shift
		fc.fce = fce
		fc.rows = fce.kvs[:fce.count:fce.count]
		fc.partition = partition
		fc.kvIdx = 0
		return nil
	}
}

// ====================== stateful FlexSpace cursor (backward) ======================

// flexCursorSeekLE positions the flexCursor at the last KV <= target in FlexSpace.
// If strict is true, skips exact matches. The cursor holds a refcounted cache entry;
// callers read the KV directly from fc.rows[fc.kvIdx] (zero-copy).
// Caller must hold topMutRW.RLock().
func (db *FlexDB) flexCursorSeekLE(fc *flexCursor, target string, strict bool) error {
	if fc.lf {
		return db.lfSeekLE(fc, target, strict)
	}
	fc.release()
	fc.positioned = false

	t := db.tree
	if t == nil || t.root == nil {
		return nil
	}

	var node *memSparseIndexTreeNode
	var anchorIdx int
	var shift int64

	if target == "" {
		// Navigate to last leaf, last anchor
		node = t.root
		for !node.isLeaf {
			node = node.children[node.count].node
		}
		anchorIdx = node.count - 1
		if anchorIdx < 0 {
			return nil
		}
		nh2 := memSparseIndexTreeHandler{node: node}
		memSparseIndexTreeHandlerInfoUpdate(&nh2)
		shift = nh2.shift
	} else {
		var nh memSparseIndexTreeHandler
		t.findAnchorPos(target, &nh)
		node = nh.node
		anchorIdx = nh.idx
		shift = nh.shift
	}

	if node == nil || node.count == 0 {
		return nil
	}

	for {
		if anchorIdx < 0 {
			prev := node.prev
			if prev == nil {
				return nil
			}
			node = prev
			anchorIdx = node.count - 1
			nh2 := memSparseIndexTreeHandler{node: node}
			memSparseIndexTreeHandlerInfoUpdate(&nh2)
			shift = nh2.shift
			if anchorIdx < 0 {
				return nil
			}
		}

		anchor := node.anchors[anchorIdx]
		if anchor == nil || anchor.psize == 0 {
			anchorIdx--
			continue
		}

		anchorLoff := uint64(anchor.loff + shift)
		partition := db.cache.getPartition(anchor)
		fce, err := partition.getEntry(anchor, anchorLoff, db)
		if err != nil {
			partition.releaseEntry(fce)
			return err
		}

		if fce.count == 0 {
			partition.releaseEntry(fce)
			anchorIdx--
			continue
		}

		var idx int
		if target == "" {
			idx = fce.count - 1
		} else {
			idx = sort.Search(fce.count, func(i int) bool {
				return fce.kvs[i].Key > target
			}) - 1
		}
		if strict && idx >= 0 && fce.kvs[idx].Key == target {
			idx--
		}
		if idx >= 0 {
			fc.node = node
			fc.anchorIdx = anchorIdx
			fc.shift = shift
			fc.fce = fce
			fc.rows = fce.kvs[:fce.count:fce.count]
			fc.partition = partition
			fc.kvIdx = idx
			fc.positioned = true
			return nil
		}

		partition.releaseEntry(fce)
		anchorIdx--
	}
}

// flexCursorRetreat moves the flexCursor to the previous position.
// After calling, check fc.positioned and read fc.rows[fc.kvIdx] directly.
// Caller must hold topMutRW.RLock().
func (db *FlexDB) flexCursorRetreat(fc *flexCursor) error {
	if !fc.positioned {
		return nil
	}

	// Try previous entry in current interval - the common fast path
	fc.kvIdx--
	if fc.kvIdx >= 0 {
		return nil // still in same interval, zero-copy
	}

	return db.flexCursorPrevInterval(fc)
}

// flexCursorPrevInterval crosses an interval boundary backward: releases the
// current cache entry and retreats to the previous anchor. Called when kvIdx < 0.
// Caller must hold topMutRW.RLock().
func (db *FlexDB) flexCursorPrevInterval(fc *flexCursor) error {
	if fc.lf {
		return db.lfPrevInterval(fc)
	}
	// Inline release - skip nil checks since callers ensure fce is set.
	fc.rows = nil
	if fc.fce != nil {
		fc.partition.releaseEntry(fc.fce)
		fc.fce = nil
	}
	fc.anchorIdx--

	node := fc.node
	anchorIdx := fc.anchorIdx
	shift := fc.shift

	for {
		if node == nil {
			fc.positioned = false
			return nil
		}
		if anchorIdx < 0 {
			node = node.prev
			if node == nil {
				fc.positioned = false
				return nil
			}
			anchorIdx = node.count - 1
			nh2 := memSparseIndexTreeHandler{node: node}
			memSparseIndexTreeHandlerInfoUpdate(&nh2)
			shift = nh2.shift
			if anchorIdx < 0 {
				fc.positioned = false
				return nil
			}
		}

		anchor := node.anchors[anchorIdx]
		if anchor == nil || anchor.psize == 0 {
			anchorIdx--
			continue
		}

		anchorLoff := uint64(anchor.loff + shift)
		partition := db.cache.getPartition(anchor)
		fce, err := partition.getEntry(anchor, anchorLoff, db)
		if err != nil {
			partition.releaseEntry(fce)
			return err
		}

		if fce.count == 0 {
			partition.releaseEntry(fce)
			anchorIdx--
			continue
		}

		fc.node = node
		fc.anchorIdx = anchorIdx
		fc.shift = shift
		fc.fce = fce
		fc.rows = fce.kvs[:fce.count:fce.count]
		fc.partition = partition
		fc.kvIdx = fce.count - 1
		return nil
	}
}

// ====================== merged seek with stateful FlexSpace cursor ======================

// initFlexCursorSeekGE positions the FlexSpace cursor at the first KV >= target
// and snapshots the HLC. Caller must hold topMutRW.RLock().
func (it *Iter) initFlexCursorSeekGE(target string) {
	it.fc.reset()
	if err := it.db.flexCursorSeekGE(&it.fc, target, false); err != nil {
		it.fc.positioned = false
		iterIOPanic(err)
		return
	}
	it.snapshotHLC = it.clock()
}

// initFlexCursorSeekLE positions the FlexSpace cursor at the last KV <= target
// and snapshots the HLC. Caller must hold topMutRW.RLock().
func (it *Iter) initFlexCursorSeekLE(target string) {
	it.fc.reset()
	if err := it.db.flexCursorSeekLE(&it.fc, target, false); err != nil {
		it.fc.positioned = false
		iterIOPanic(err)
		return
	}
	it.snapshotHLC = it.clock()
}

// prefetchFillFlexSpaceReverse records span descriptors for upcoming KV entries
// by walking the FlexSpace cursor backward. O(intervals) not O(keys).
// For reverse spans, pos starts high and decrements toward end (lower bound).
// Caller must hold topMutRW.RLock().
func (it *Iter) prefetchFillFlexSpaceReverse() {
	took := it.lowerEnter()
	defer it.lowerExit(took)
	it.pfSpanCount = 0
	it.pfSpanIdx = 0
	nSpans := 0
	total := 0

	for total < iterPreFetchKeyCount && nSpans < maxPrefetchSpans {
		if !it.fc.positioned || it.fc.rows == nil {
			break
		}
		count := len(it.fc.rows)
		idx := it.fc.kvIdx
		if idx < 0 {
			if err := it.db.flexCursorPrevInterval(&it.fc); err != nil {
				iterIOPanic(err)
				break
			}
			continue
		}

		// How many entries to claim walking backward from idx.
		n := idx + 1
		if n > iterPreFetchKeyCount-total {
			n = iterPreFetchKeyCount - total
		}
		endIdx := idx - n // one below the last entry we'll serve

		if count > len(it.fc.rows) {
			break // safety
		}
		it.pfSpans[nSpans] = prefetchSpan{
			kvs: it.fc.rows[:count], // BCE hint
			pos: idx,                // start high (first to serve = highest key)
			end: endIdx,             // lower sentinel (pos > end means more entries)
		}
		nSpans++
		total += n

		it.fc.kvIdx = endIdx // one below what we claimed
		if it.fc.kvIdx < 0 {
			if err := it.db.flexCursorPrevInterval(&it.fc); err != nil {
				iterIOPanic(err)
				break
			}
		}
	}
	it.pfSpanCount = nSpans
}

// servePrefetchReverse walks backward through prefetch spans, skipping tombstones,
// and sets pKV to the next valid entry. Returns true if an entry was served.
// Runs outside the lock.
func (it *Iter) servePrefetchReverse() bool {
	for it.pfSpanIdx < it.pfSpanCount {
		span := &it.pfSpans[it.pfSpanIdx]
		pos := span.pos
		end := span.end
		kvs := span.kvs
		for pos > end {
			pkv := &kvs[pos]
			pos--
			if pkv.isTombstone() {
				continue
			}
			span.pos = pos
			it.pKV = pkv
			it.valueNeedsCopy = true
			it.valueResolved = false
			it.valid = true
			it.dir = -1
			return true
		}
		span.pos = pos
		span.kvs = nil // release reference to cache entry backing array
		it.pfSpanIdx++
	}
	return false
}

// mergedSeekGE finds the smallest key >= target across memtable + FlexSpace,
// resolving duplicates by priority (memtable > FlexSpace) and skipping
// tombstones. If strict is true, finds the smallest key > target.
//
// The memtable side uses a one-shot seek. The FlexSpace side reuses
// the iterator's stateful cursor, which should already be positioned at or past
// the target. Caller must hold topMutRW.RLock().
func (it *Iter) mergedSeekGE(target string, strict bool, x bool) (kv *KV, found bool) {

	db := it.db

	// Fast path: memtable empty -> pure FlexSpace iteration.
	// Skip memtable seek and 2-way merging.
	if it.memEmpty() {
		kv, found = it.flexSpaceOnlySeekGE(target, strict)
		it.valueNeedsCopy = found
		it.valueResolved = false // value is lazy cache reference
		return
	}

	it.valueNeedsCopy = false
	it.valueResolved = true

	for {
		var candidates [2]KV
		var have [2]bool

		// Memtable: one-shot seek
		candidates[0], have[0] = it.mems().seekGE(target, strict, x, it.S)

		// FlexSpace: use stateful cursor
		it.positionFlexCursorForSeek(target, strict)
		if it.fc.positioned && it.fc.rows != nil && it.fc.kvIdx < len(it.fc.rows) {
			fkv := it.fc.rows[it.fc.kvIdx]
			candidates[1] = KV{Key: fkv.Key, Value: fkv.Value, Vptr: fkv.Vptr, Hlc: fkv.Hlc}
			have[1] = true
		}

		// Find minimum key
		var minKey string
		haveMin := false
		for i := 0; i < 2; i++ {
			if have[i] {
				if !haveMin || candidates[i].Key < minKey {
					minKey = candidates[i].Key
					haveMin = true
				}
			}
		}
		if !haveMin {
			return
		}

		// Pick highest-priority source at minKey (memtable wins)
		var bestKV KV
		haveBest := false
		for i := 0; i < 2; i++ {
			if have[i] && candidates[i].Key == minKey {
				if !haveBest {
					bestKV = candidates[i]
					haveBest = true
				}
			}
		}

		// Advance FlexSpace cursor if it was consumed
		if have[1] && candidates[1].Key == minKey {
			if err := db.flexCursorAdvance(&it.fc); err != nil {
				iterIOPanic(err)
				return
			}
		}

		if !haveBest || bestKV.isTombstone() {
			target = minKey
			strict = true
			continue
		}

		// iter should not pull in big values. let the user do that in code if they want them.
		return it.mergedResult(minKey, &bestKV), true
	}
}

// mergedResult copies a merged seek's winning entry into the
// iterator's reused KV: its inline value into mergedVal (a nil value
// stays nil, an empty one non-nil), so a scan over a non-empty memtable
// does not allocate per row.
func (it *Iter) mergedResult(key string, best *KV) *KV {
	v := best.Value
	if v != nil {
		it.mergedVal = reuseAppend(it.mergedVal, v)
		if it.mergedVal == nil {
			it.mergedVal = make([]byte, 0, 64)
		}
		v = it.mergedVal
	}
	it.mergedKV = KV{Key: key, Value: v, Vptr: best.Vptr, Hlc: best.Hlc}
	return &it.mergedKV
}

// flexSpaceOnlySeekGE is the ultra-fast path when the memtable is empty.
// Steps through the FlexSpace cursor with zero memtable overhead and returns a
// pointer directly into the cache entry's KV slice (zero-copy). Skips tombstones.
// Caller must hold topMutRW.RLock().
func (it *Iter) flexSpaceOnlySeekGE(target string, strict bool) (kv *KV, found bool) {
	it.positionFlexCursorForSeek(target, strict)

	for it.fc.positioned && it.fc.rows != nil && it.fc.kvIdx < len(it.fc.rows) {
		// Read directly from cache entry - zero-copy reference
		kv = &it.fc.rows[it.fc.kvIdx]

		// Advance cursor position for next call (inline, no dupBytes)
		if err := it.db.flexCursorAdvance(&it.fc); err != nil {
			iterIOPanic(err)
			return
		}

		if kv.isTombstone() {
			continue
		}
		found = true
		it.valueNeedsCopy = true
		it.valueResolved = false
		if kv.HasVPtr() {
			return
		}
		// Lazy value: store direct reference into cache memory (GC-safe).
		// The actual copy into valBuf is deferred to Value().
		return
	}
	return
}

// flexSpaceOnlySeekLE is the ultra-fast reverse path when the memtable is empty.
// Steps backward through the FlexSpace cursor with zero memtable overhead and
// returns a pointer directly into the cache entry's KV slice. Skips tombstones.
// Caller must hold topMutRW.RLock().
func (it *Iter) flexSpaceOnlySeekLE(target string, strict bool) (kv *KV, found bool) {
	it.positionFlexCursorForSeekLE(target, strict)

	for it.fc.positioned && it.fc.rows != nil && it.fc.kvIdx >= 0 && it.fc.kvIdx < len(it.fc.rows) {
		kv = &it.fc.rows[it.fc.kvIdx]

		if err := it.db.flexCursorRetreat(&it.fc); err != nil {
			iterIOPanic(err)
			return
		}

		if kv.isTombstone() {
			continue
		}
		found = true
		it.valueNeedsCopy = true
		it.valueResolved = false
		if kv.HasVPtr() {
			return
		}
		return
	}
	return
}

// positionFlexCursorForSeek ensures the FlexSpace cursor is at or past the target.
func (it *Iter) positionFlexCursorForSeek(target string, strict bool) {
	if !it.fc.positioned || it.fc.rows == nil || it.fc.kvIdx >= len(it.fc.rows) {
		return
	}
	fkv := it.fc.rows[it.fc.kvIdx]
	if fkv.Key > target || (fkv.Key == target && !strict) {
		return // cursor is already past target
	}
	// Cursor is behind; advance it
	it.advanceFlexCursorPast(target, strict)
}

// positionFlexCursorForSeekLE ensures the FlexSpace cursor is at or before the target.
func (it *Iter) positionFlexCursorForSeekLE(target string, strict bool) {
	if !it.fc.positioned || it.fc.rows == nil || it.fc.kvIdx < 0 || it.fc.kvIdx >= len(it.fc.rows) {
		return
	}
	// Empty target means "start from the last key" for descending seeks.
	if target == "" {
		return
	}
	fkv := it.fc.rows[it.fc.kvIdx]
	if fkv.Key < target || (fkv.Key == target && !strict) {
		return // cursor is already before target
	}
	// Cursor is ahead; retreat it.
	it.retreatFlexCursorBefore(target, strict)
}

// advanceFlexCursorPast advances the FlexSpace cursor past target.
// If strict, past keys > target; otherwise past keys >= target.
func (it *Iter) advanceFlexCursorPast(target string, strict bool) {
	for it.fc.positioned {
		if it.fc.rows != nil && it.fc.kvIdx < len(it.fc.rows) {
			fkv := it.fc.rows[it.fc.kvIdx]
			if fkv.Key > target || (fkv.Key == target && !strict) {
				return
			}
		}
		if err := it.db.flexCursorAdvance(&it.fc); err != nil {
			it.fc.positioned = false
			iterIOPanic(err)
			return
		}
	}
}

// retreatFlexCursorBefore retreats the FlexSpace cursor before target.
// If strict, to keys < target; otherwise to keys <= target.
func (it *Iter) retreatFlexCursorBefore(target string, strict bool) {
	for it.fc.positioned {
		if it.fc.rows != nil && it.fc.kvIdx >= 0 {
			fkv := it.fc.rows[it.fc.kvIdx]
			if fkv.Key < target || (fkv.Key == target && !strict) {
				return
			}
		}
		if err := it.db.flexCursorRetreat(&it.fc); err != nil {
			it.fc.positioned = false
			iterIOPanic(err)
			return
		}
	}
}

// mergedSeekLE finds the largest key <= target across memtable + FlexSpace,
// resolving duplicates by priority (memtable > FlexSpace) and skipping
// tombstones. If strict is true, finds the largest key < target.
//
// The memtable side uses a one-shot active-memtable seek. The FlexSpace side reuses
// the iterator's stateful cursor, which should already be positioned at or
// before the target. Caller must hold topMutRW.RLock().
func (it *Iter) mergedSeekLE(target string, strict bool, x bool) (kv *KV, found bool) {
	db := it.db

	// Fast path: memtable empty -> pure FlexSpace iteration.
	// Skip memtable seek and 2-way merging.
	if it.memEmpty() {
		kv, found = it.flexSpaceOnlySeekLE(target, strict)
		it.valueNeedsCopy = found
		it.valueResolved = false // value is lazy cache reference
		return
	}

	it.valueNeedsCopy = false
	it.valueResolved = true

	for {
		var candidates [2]KV
		var have [2]bool

		candidates[0], have[0] = it.mems().seekLE(target, strict, x, it.S)

		// FlexSpace: use stateful cursor
		it.positionFlexCursorForSeekLE(target, strict)
		if it.fc.positioned && it.fc.rows != nil && it.fc.kvIdx >= 0 && it.fc.kvIdx < len(it.fc.rows) {
			fkv := it.fc.rows[it.fc.kvIdx]
			candidates[1] = KV{Key: fkv.Key, Value: fkv.Value, Vptr: fkv.Vptr, Hlc: fkv.Hlc}
			have[1] = true
		}

		// Find maximum key
		var maxKey string
		haveMax := false
		for i := 0; i < 2; i++ {
			if have[i] {
				if !haveMax || candidates[i].Key > maxKey {
					maxKey = candidates[i].Key
					haveMax = true
				}
			}
		}
		if !haveMax {
			return
		}

		// Pick highest-priority source at maxKey (memtable wins)
		var bestKV KV
		haveBest := false
		for i := 0; i < 2; i++ {
			if have[i] && candidates[i].Key == maxKey {
				if !haveBest {
					bestKV = candidates[i]
					haveBest = true
				}
			}
		}

		// Retreat FlexSpace cursor if it was consumed.
		if have[1] && candidates[1].Key == maxKey {
			if err := db.flexCursorRetreat(&it.fc); err != nil {
				iterIOPanic(err)
				return
			}
		}

		if !haveBest || bestKV.isTombstone() {
			target = maxKey
			strict = true
			continue // skip tombstone, seek past it
		}

		// return a copy of the maxKey KV
		return it.mergedResult(maxKey, &bestKV), true
	}
}

// ====================== Public Iterator Methods ======================

// Seek positions the iterator at the first key >= target.
func (it *Iter) Seek(target string) {
	it.ses.checkOwner() // debug mode; not in Next and Prev, the hot path
	if it.closed {
		return
	}
	took := it.lowerEnter()
	defer it.lowerExit(took)
	it.releaseIterState()
	it.initFlexCursorSeekGE(target)

	// Prefetch fast path: memtable empty -> fill buffer from FlexSpace.
	if it.memEmpty() {
		it.prefetchFillFlexSpaceOnly()
		if !it.serveRefilling() {
			it.valid = false
		}
		return
	}

	it.startMergedForward(target, false)
}

// startMergedForward starts a forward scan over non-empty memtables from
// the first key >= target (> target if strict); the FlexSpace cursor is
// already at the first key >= target. Caller must hold topMutRW.RLock().
func (it *Iter) startMergedForward(target string, strict bool) {
	if strict {
		it.positionFlexCursorForSeek(target, true)
	}
	it.prefetchFillFlexSpaceOnly()
	it.mc.seek(it.mems(), target, strict, it.x, it.S)
	it.memMerge = true
	it.dir = 1
	it.mergedNext()
}

// mergedNext serves the next row of a memMerge scan: the smaller of
// the next FlexSpace row and the memtables' next, the memtables' entry
// when both have the key, skipping tombstones. A FlexSpace row is served in place
// from its span, so its value is read as on the memtables-empty path
// (and read ahead with the values after it: scatterAhead).
func (it *Iter) mergedNext() {
	for {
		s := it.spanPeek()
		mp := it.mc.peek()
		if s == nil && mp == nil {
			it.valid, it.pKV = false, nil
			return
		}
		if mp != nil && (s == nil || mp.Key <= s.Key) {
			if s != nil && s.Key == mp.Key {
				it.pfSpans[it.pfSpanIdx].pos++ // shadowed
			}
			m := *mp
			it.mc.next(m.Key)
			if m.isTombstone() {
				continue
			}
			it.pKV = it.mergedResult(m.Key, &m)
			it.valueNeedsCopy, it.valueResolved, it.valid = false, true, true
			return
		}
		it.pfSpans[it.pfSpanIdx].pos++
		if s.isTombstone() {
			continue
		}
		it.pKV = s
		it.valueNeedsCopy, it.valueResolved, it.valid = true, false, true
		return
	}
}

// spanPeek returns the next FlexSpace row of the prefetch spans, which
// it refills when they run out, or nil after the last. The row's span is
// pfSpans[pfSpanIdx], and its index there the span's pos.
func (it *Iter) spanPeek() *KV {
	for {
		for it.pfSpanIdx < it.pfSpanCount {
			sp := &it.pfSpans[it.pfSpanIdx]
			if sp.pos < sp.end {
				return &sp.kvs[sp.pos]
			}
			sp.kvs = nil
			it.pfSpanIdx++
		}
		if !it.fc.positioned || it.fc.rows == nil {
			return nil
		}
		it.prefetchFillFlexSpaceOnly()
		if it.pfSpanCount == 0 {
			return nil
		}
	}
}

// seekLE positions the iterator at the last key <= target, with backward prefetch.
func (it *Iter) seekLE(target string, strict bool) {
	if it.closed {
		return
	}
	took := it.lowerEnter()
	defer it.lowerExit(took)
	it.releaseIterState()
	it.initFlexCursorSeekLE(target)

	// Prefetch fast path: memtable empty -> fill buffer backward from FlexSpace.
	if it.memEmpty() {
		if strict && target != "" {
			it.retreatFlexCursorBefore(target, true)
		}
		it.prefetchFillFlexSpaceReverse()
		if !it.serveRefillingReverse() {
			it.valid = false
		}
		return
	}

	it.pKV, it.valid = it.mergedSeekLE(target, strict, it.x)
	it.dir = -1
	it.valueNeedsCopy = false
	it.valueResolved = true
}

// SeekFirst positions the iterator at the first key.
func (it *Iter) SeekFirst() {
	it.ses.checkOwner() // debug mode; not in Next and Prev, the hot path
	it.Seek("")
}

// SeekLast positions the iterator at the last key.
func (it *Iter) SeekLast() {
	it.ses.checkOwner() // debug mode; not in Next and Prev, the hot path
	if it.closed {
		return
	}
	took := it.lowerEnter()
	defer it.lowerExit(took)
	it.releaseIterState()
	it.initFlexCursorSeekLE("")

	// Prefetch fast path: memtable empty -> fill buffer backward from FlexSpace.
	if it.memEmpty() {
		it.prefetchFillFlexSpaceReverse()
		if !it.serveRefillingReverse() {
			it.valid = false
		}
		return
	}

	it.pKV, it.valid = it.mergedSeekLE("", false, it.x)
	it.dir = -1
	it.valueNeedsCopy = false
	it.valueResolved = true
}

// Next advances to the next key in ascending order.
func (it *Iter) Next() {
	if !it.valid || it.closed {
		return
	}
	if it.lease && !it.lowerHeld {
		// Inline the common case, as below: the next entry of the current
		// span, not a tombstone (servePrefetch has a loop: no inlining).
		if it.dir == 1 && !it.memMerge && it.snapshotHLC != 0 && it.pfSpanIdx < it.pfSpanCount {
			span := &it.pfSpans[it.pfSpanIdx]
			if pos := span.pos; pos < span.end {
				pkv := &span.kvs[pos]
				if pkv.Vptr.Length != rawVlenTombstone {
					span.pos = pos + 1
					it.pKV = pkv
					it.valueNeedsCopy = true
					it.valueResolved = false
					return
				}
			}
		}
		if it.nextLeased() {
			return
		}
	}
	took := it.lowerEnter()
	defer it.lowerExit(took)

	currentHLC := it.clock()

	if it.memMerge && it.dir == 1 && it.snapshotHLC == currentHLC && it.snapshotHLC != 0 {
		it.mergedNext()
		return
	}

	// Fast path: serve from prefetch spans.
	// HLC check detects mutations made via it.Put/it.Delete since last fill.
	if it.pfSpanIdx < it.pfSpanCount && it.dir == 1 && !it.memMerge {
		if it.snapshotHLC == currentHLC {
			// Inline the common case: next entry in current span, not a tombstone.
			// This avoids a function call to servePrefetch (which Go can't inline
			// because it contains loops) on every Next().
			span := &it.pfSpans[it.pfSpanIdx]
			if pos := span.pos; pos < span.end {
				pkv := &span.kvs[pos]                    // one cache-line access (64B KV)
				if pkv.Vptr.Length != rawVlenTombstone { // not tombstone
					span.pos = pos + 1
					it.pKV = pkv
					it.valueNeedsCopy = true
					it.valueResolved = false
					//it.cntInlineFast++
					return
				}
				span.pos = pos + 1 // skip tombstone so servePrefetch doesn't re-check
			}
			// Tombstone or span boundary - fall through to full loop.
			if it.servePrefetch() {
				//it.cntServePrefetch++
				return
			}
			// Spans exhausted (all remaining were tombstones).
			// Try quick inline refill: if the flex cursor still has entries
			// in the current interval, create a new span without calling
			// prefetchFillFlexSpaceOnly.
			if it.fc.rows != nil && it.fc.kvIdx < len(it.fc.rows) {
				count := len(it.fc.rows)
				idx := it.fc.kvIdx
				n := count - idx
				if n > iterPreFetchKeyCount {
					n = iterPreFetchKeyCount
				}
				it.pfSpans[0] = prefetchSpan{
					kvs: it.fc.rows[:count],
					pos: idx,
					end: idx + n,
				}
				it.pfSpanCount = 1
				it.pfSpanIdx = 0
				it.fc.kvIdx = idx + n
				// Serve the first entry from the new span.
				pkv := &it.pfSpans[0].kvs[idx]
				if pkv.Vptr.Length != rawVlenTombstone {
					it.pfSpans[0].pos = idx + 1
					it.pKV = pkv
					it.valueNeedsCopy = true
					it.valueResolved = false
					//it.cntInlineRefill1++
					return
				}
				it.pfSpans[0].pos = idx + 1
				if it.servePrefetch() {
					//it.cntInlineRefill1++
					return
				}
			}
			// Fall through to full refill.
		} else {
			// HLC changed: invalidate prefetch, fall through to slow path.
			for i := it.pfSpanIdx; i < it.pfSpanCount; i++ {
				it.pfSpans[i].kvs = nil
			}
			it.pfSpanCount = 0
			it.pfSpanIdx = 0
			//it.cntHLCStale++
		}
	}

	if it.dir == 1 && it.snapshotHLC == currentHLC && it.snapshotHLC != 0 {
		// Cursor still valid. Try prefetch refill on the FlexSpace-only fast path.
		if it.memEmpty() {
			// Inline single-interval refill: if the cursor still has entries
			// in its current interval, create a span directly without calling
			// prefetchFillFlexSpaceOnly (avoids function call + loop overhead).
			if it.fc.rows != nil && it.fc.kvIdx < len(it.fc.rows) {
				count := len(it.fc.rows)
				idx := it.fc.kvIdx
				n := count - idx
				if n > iterPreFetchKeyCount {
					n = iterPreFetchKeyCount
				}
				it.pfSpans[0] = prefetchSpan{
					kvs: it.fc.rows[:count],
					pos: idx,
					end: idx + n,
				}
				it.pfSpanCount = 1
				it.pfSpanIdx = 0
				it.fc.kvIdx = idx + n
				it.snapshotHLC = currentHLC
				// Serve first entry inline.
				pkv := &it.pfSpans[0].kvs[idx]
				if pkv.Vptr.Length != rawVlenTombstone {
					it.pfSpans[0].pos = idx + 1
					it.pKV = pkv
					it.valueNeedsCopy = true
					it.valueResolved = false
					//it.cntInlineRefill2++
					return
				}
				it.pfSpans[0].pos = idx + 1
				if it.servePrefetch() {
					//it.cntInlineRefill2++
					return
				}
				// All remaining were tombstones; fall through to full refill.
			}
			//it.cntFullRefill++
			it.prefetchFillFlexSpaceOnly()
			it.snapshotHLC = currentHLC
			if !it.serveRefilling() {
				it.valid = false
			}
			return
		}

		// Non-empty memtable: single merged seek with cursor reuse.
		curKey := it.pKV.Key // save before re-seek overwrites pKV
		it.pKV, it.valid = it.mergedSeekGE(curKey, true, it.x)
		it.valueNeedsCopy = false
		it.valueResolved = true
		return
	}

	// Slow path: HLC changed (mutation happened) or direction changed.
	curKey := it.pKV.Key // save before re-seek overwrites pKV

	// Re-seek FlexSpace cursor from scratch.
	//if it.snapshotHLC == 0 {
	//it.cntSnapshotZero++
	//}
	//it.cntSlowPath++
	it.releaseIterState()
	it.initFlexCursorSeekGE(curKey)

	// Try prefetch on fresh cursor if memtable is empty.
	if it.memEmpty() {
		// Position cursor past curKey (strict > curKey).
		it.positionFlexCursorForSeek(curKey, true)
		it.prefetchFillFlexSpaceOnly()
		if !it.serveRefilling() {
			it.valid = false
		}
		it.dir = 1
		return
	}

	it.startMergedForward(curKey, true)
}

// Prev moves to the previous key in descending order.
func (it *Iter) Prev() {
	if !it.valid || it.closed {
		return
	}
	took := it.lowerEnter()
	defer it.lowerExit(took)

	currentHLC := it.clock()

	// Fast path: serve from reverse prefetch spans.
	// HLC check detects mutations made via it.Put/it.Delete since last fill.
	if it.pfSpanIdx < it.pfSpanCount && it.dir == -1 {
		if it.snapshotHLC == currentHLC {
			span := &it.pfSpans[it.pfSpanIdx]
			if pos := span.pos; pos > span.end {
				pkv := &span.kvs[pos]
				span.pos = pos - 1
				if pkv.Vptr.Length != rawVlenTombstone {
					it.pKV = pkv
					it.valueNeedsCopy = true
					it.valueResolved = false
					return
				}
			}
			if it.servePrefetchReverse() {
				return
			}
			// Spans exhausted. Try quick inline refill from the current interval.
			if it.fc.rows != nil && it.fc.kvIdx >= 0 && it.fc.kvIdx < len(it.fc.rows) {
				count := len(it.fc.rows)
				idx := it.fc.kvIdx
				n := idx + 1
				if n > iterPreFetchKeyCount {
					n = iterPreFetchKeyCount
				}
				endIdx := idx - n
				it.pfSpans[0] = prefetchSpan{
					kvs: it.fc.rows[:count],
					pos: idx,
					end: endIdx,
				}
				it.pfSpanCount = 1
				it.pfSpanIdx = 0
				it.fc.kvIdx = endIdx
				// Serve the first entry from the new span.
				pkv := &it.pfSpans[0].kvs[idx]
				it.pfSpans[0].pos = idx - 1
				if pkv.Vptr.Length != rawVlenTombstone {
					it.pKV = pkv
					it.valueNeedsCopy = true
					it.valueResolved = false
					return
				}
				if it.servePrefetchReverse() {
					return
				}
			}
			// Fall through to full refill.
		} else {
			// HLC changed: invalidate prefetch, fall through to slow path.
			for i := it.pfSpanIdx; i < it.pfSpanCount; i++ {
				it.pfSpans[i].kvs = nil
			}
			it.pfSpanCount = 0
			it.pfSpanIdx = 0
		}
	}

	curKey := it.pKV.Key // save before any re-seek overwrites pKV

	if it.dir == -1 && it.snapshotHLC == currentHLC && it.snapshotHLC != 0 {
		// Cursor still valid. Try prefetch refill on the FlexSpace-only fast path.
		if it.memEmpty() {
			// Inline single-interval refill, mirroring the Next() fast path.
			if it.fc.rows != nil && it.fc.kvIdx >= 0 && it.fc.kvIdx < len(it.fc.rows) {
				count := len(it.fc.rows)
				idx := it.fc.kvIdx
				n := idx + 1
				if n > iterPreFetchKeyCount {
					n = iterPreFetchKeyCount
				}
				endIdx := idx - n
				it.pfSpans[0] = prefetchSpan{
					kvs: it.fc.rows[:count],
					pos: idx,
					end: endIdx,
				}
				it.pfSpanCount = 1
				it.pfSpanIdx = 0
				it.fc.kvIdx = endIdx
				it.snapshotHLC = currentHLC
				pkv := &it.pfSpans[0].kvs[idx]
				it.pfSpans[0].pos = idx - 1
				if pkv.Vptr.Length != rawVlenTombstone {
					it.pKV = pkv
					it.valueNeedsCopy = true
					it.valueResolved = false
					return
				}
				if it.servePrefetchReverse() {
					return
				}
			}
			it.prefetchFillFlexSpaceReverse()
			it.snapshotHLC = currentHLC
			if !it.serveRefillingReverse() {
				it.valid = false
			}
			return
		}

		// Non-empty memtable: single merged seek.

		it.pKV, it.valid = it.mergedSeekLE(curKey, true, it.x)
		it.valueNeedsCopy = false
		it.valueResolved = true
		return
	}

	// Slow path: HLC changed (mutation happened) or direction changed.
	// Re-seek FlexSpace cursor backward from scratch.
	it.releaseIterState()
	it.initFlexCursorSeekLE(curKey)

	// Position cursor before curKey (strict < curKey).
	if it.fc.positioned && it.fc.rows != nil && it.fc.kvIdx >= 0 {
		fkv := it.fc.rows[it.fc.kvIdx]
		if fkv.Key >= curKey {
			// Cursor is at or past curKey; retreat past it.
			it.retreatFlexCursorBefore(curKey, true)
		}
	}

	// Try prefetch on fresh cursor if memtable is empty.
	if it.memEmpty() {
		it.prefetchFillFlexSpaceReverse()
		if !it.serveRefillingReverse() {
			it.valid = false
		}
		it.dir = -1
		return
	}

	it.pKV, it.valid = it.mergedSeekLE(curKey, true, it.x)
	it.dir = -1
	it.valueNeedsCopy = false
	it.valueResolved = true
}

// Close marks the iterator as closed and releases cursor state.
// The transaction manages lock lifetime, not the iterator.
func (it *Iter) Close() {
	it.ses.checkOwner() // debug mode; not in Next and Prev, the hot path
	if it.closed {
		return
	}
	took := it.lowerEnter()
	defer it.lowerExit(took)
	it.releaseIterState()
	it.ra.release(it.db.vlog)
	if it.sc != nil {
		it.sc.reset() // no reader may still be filling in its batch
	}
	if it.sc2 != nil {
		it.sc2.reset()
	}
	it.valid = false
	it.closed = true
}

// Valid returns true if the iterator is positioned at a valid key.
func (it *Iter) Valid() bool { return it.valid }

// KV returns the current *KV with any inline value resolved (lazy-copied
// from cache memory). It does not fetch large values from the VLOG.
// The returned pointer is owned by the iterator
// and must not be retained past the next Next()/Prev()/Seek() call.
// Copy Key and Value if you need them to outlive the iterator step.
func (it *Iter) KV() *KV {
	if it.pKV == nil || !it.valid {
		return nil
	}

	it.kvBuf = *it.pKV
	if it.pKV.Value != nil {
		it.kvBuf.Value = it.currentValueBytes(it.pKV.Value)
	}
	return &it.kvBuf
}

// GetAnySize returns values large or small, if available. The returned key
// and value have the same borrowed lifetime as Key(): valid until the
// iterator moves (see FetchV). Use GetAnySizeAppend to own the value.
func (it *Iter) GetAnySize() (key string, val []byte, vtyp uint64, hlc HLC, found bool, err error) {
	if !it.valid || it.pKV == nil {
		return
	}
	found = true
	key = it.pKV.Key

	if it.pKV.HasVPtr() {
		val, vtyp, hlc, err = it.FetchV()
		return
	}
	vtyp = it.pKV.Vtyp()
	hlc = it.pKV.Hlc
	val = it.currentValueBytes(it.pKV.Value)
	return
}

// Key returns the current key. It may be borrowed from cache memory or the
// memtable key arena. Call strings.Clone(it.Key()) if you need to keep a copy
// beyond the next Next()/Prev()/Seek() call or beyond the transaction callback.
func (it *Iter) Key() string {
	if it.pKV == nil {
		return ""
	}
	return it.pKV.Key
}

// Vtyp returns the value type (vtyp) stored with the key, if any.
// If no vtyp was stored, or the iterator is invalid, the default 0 is returned.
func (it *Iter) Vtyp() uint64 {
	if it.pKV == nil {
		return 0
	}
	return it.pKV.Vtyp()
}

// Vin returns the current value for _inline_ values. For large values
// stored in VLOG, Vin returns nil. If you get back nil,
// you must use Large() to check if the value is actually large, and
// then FetchV() to fetch it on demand if so. Or just use Vel() below to find
// out what you've got in one call.
//
// On the fast path (empty memtable), the first call copies from the
// cache reference into valBuf. Subsequent calls return valBuf directly.
func (it *Iter) Vin() (val []byte) {
	if it.pKV == nil || it.skipValues || it.pKV.HasVPtr() {
		return nil
	}

	return it.currentValueBytes(it.pKV.Value)
}

// Vel can be more ergonomic than Vin. Vel returns the
// current inline Value as well as the two important
// flags to tell you how to interpret the zero len(val)
// situation: whether the value is truly empty, or
// just large and sitting in the VLOG waiting for
// a separate FetchV call.
//
// Vel is a mnemonic for the returns: value, empty, large.
//
// Plus it's fun to say with your best Young Frankenstein
// style faux German accent (Gene Wilder, Mel Brooks 1974)
//
// "Vel, vel, vel... vhat have ve here? A large value??"
func (it *Iter) Vel() (val []byte, empty, large bool) {
	if it.pKV == nil {
		empty = true
		return
	}
	if it.skipValues {
		return
	}
	large = it.pKV.HasVPtr()
	if large {
		return
	}
	val = it.currentValueBytes(it.pKV.Value)
	empty = !large && len(val) == 0
	return
}

// Hlc returns the HLC timestamp of the current key-value pair.
func (it *Iter) Hlc() HLC {
	if it.pKV == nil {
		return 0
	}
	return it.pKV.Hlc
}

// Large returns false if the current value is stored inline
// (small value). When true, the value is stored in the VLOG and
// must be fetched via FetchV(). Iteration remains
// cheap until you really need to see the large value.
func (it *Iter) Large() bool {
	if it.pKV == nil {
		return false
	}
	return it.pKV.HasVPtr()
}

// FetchV fetches the current iterator value
// from the VLOG if the iterator points to a large value.
// Like Key() and inline values, the returned bytes are borrowed: they
// are valid until the iterator next moves or FetchV/GetAnySize is
// called again. Copy them, or use FetchVAppend(nil), to keep them.
// For inline values, this is equivalent to Vin(). Returns the value
// bytes and any error from the VLOG read. If the value is
// inline and not large, it will still be returned
// (and the error will be nil).
//
// Like all VLOG value reads, a VLOG value is verified by its header CRC32C
// and the CRC32Cs of its stored and decoded bytes.
func (it *Iter) FetchV() (val []byte, vtyp uint64, hlc HLC, err error) {
	if !it.valid || it.pKV == nil || it.skipValues {
		return nil, 0, 0, nil
	}
	if it.pKV.isTombstone() {
		return nil, 0, 0, ErrTomb
	}
	if !it.pKV.HasVPtr() {
		return it.Vin(), it.pKV.Vtyp(), it.pKV.Hlc, nil
	}
	// Read like FetchVAppend, through the scan's readahead window with
	// CRC verification, into the iterator's reused buffer.
	val, vtyp, hlc, err = it.FetchVAppend(it.fetchBuf[:0])
	if cap(val) > cap(it.fetchBuf) {
		it.fetchBuf = val[:0]
	}
	return val, vtyp, hlc, err
}

// FetchVAppend is FetchV that appends the current value to dst and
// returns the extended slice, so the caller controls allocation: pass
// nil for a fresh slice, or buf[:0] to reuse buf's capacity (append
// grows it when it is too small; keep the returned slice for next
// time). Inline and VLOG values are both appended. When there is no
// value to return (invalid iterator, skipValues, tombstone), dst is
// returned unchanged.
func (it *Iter) FetchVAppend(dst []byte) (val []byte, vtyp uint64, hlc HLC, err error) {
	if !it.valid || it.pKV == nil || it.skipValues {
		return dst, 0, 0, nil
	}
	kv := it.pKV
	if kv.isTombstone() {
		return dst, 0, 0, ErrTomb
	}
	if !kv.HasVPtr() {
		return append(dst, kv.Value...), kv.Vtyp(), kv.Hlc, nil
	}
	if it.db.vlog == nil {
		return dst, 0, 0, fmt.Errorf("flexdb: VPtr but VLOG is nil")
	}
	val, err = it.vlogValueAppend(dst, kv.Vptr)
	return val, kv.Vtyp(), kv.Hlc, err
}

// vlogValueAppend appends the VLOG value vp points to to dst, for the
// current row. Values that sit close together in the VLOG, in scan order,
// come from the readahead window's large reads. A forward scan whose
// values are out of place, one after another, reads the values of the
// rows ahead of it on several goroutines at once (vlogScatter).
func (it *Iter) vlogValueAppend(dst []byte, vp VPtr) ([]byte, error) {
	vl := it.db.vlog
	if it.dir > 0 {
		var v []byte
		var elen int64
		var err error
		var gen int64
		var ok bool
		if it.sc != nil {
			gen = vl.gen.Load()
			v, elen, err, ok = it.sc.take(vp, gen)
			if !ok && it.sc2.n > 0 {
				// Past sc's batch: on to the one read ahead of it.
				if v, elen, err, ok = it.sc2.take(vp, gen); ok {
					it.sc, it.sc2 = it.sc2, it.sc
					it.sc2.reset()
				}
			}
		}
		if !ok {
			if it.ra.inOrder(vp) {
				it.scatterMisses = 0
			} else if it.scatterMisses++; it.scatterMisses >= vlogScatterMisses {
				if it.sc == nil {
					it.sc, it.sc2 = &vlogScatter{}, &vlogScatter{}
				}
				gen = vl.gen.Load()
				if it.scatterAhead(gen) {
					v, elen, err, ok = it.sc.take(vp, gen)
				}
			}
		}
		if ok {
			if it.sc.toEnd {
				it.scatterExtend(gen)
			}
			if err != nil {
				return dst, err
			}
			// As if the readahead had read it, so that it sees when the
			// scan's values come in order again.
			it.ra.lastStart, it.ra.lastEnd, it.ra.have = int64(vp.Offset), int64(vp.Offset)+elen, true
			return append(dst, v...), nil
		}
	}
	if it.dir > 0 {
		it.singleReads++
	}
	return vl.readAheadAppend(dst, vp, &it.ra, it.dir < 0)
}

// scatterAhead reads, in parallel, the VLOG values of the current row and
// of the rows after it in the prefetch spans (and, in a memMerge scan, in
// the memtables, in the order the scan serves them): up to
// vlogScatterMaxBatch of them, stopping where they run in order in the
// VLOG (the readahead's large reads do better there). It reports whether
// it read a batch that starts with the current row's value.
func (it *Iter) scatterAhead(gen int64) bool {
	took := it.lowerEnter()
	defer it.lowerExit(took)
	var gmc *memCursors
	if it.memMerge {
		if it.gmc == nil {
			it.gmc = new(memCursors)
		}
		it.gmc.copyFrom(&it.mc)
		gmc = it.gmc
	}
	if it.pKV != &it.mergedKV || !it.memMerge {
		if it.pfSpanIdx >= it.pfSpanCount {
			return false // not serving from the spans (a merged seek)
		}
		span := &it.pfSpans[it.pfSpanIdx]
		if span.pos == 0 || span.pos > len(span.kvs) || &span.kvs[span.pos-1] != it.pKV {
			return false
		}
	}
	limit := it.db.vlog.wbufOff.Load()
	vps, toEnd := it.gatherVPtrs(it.sc.vpsAhead[:0], limit, it.pKV, it.pfSpanIdx, gmc)
	it.sc.vpsAhead = vps
	if len(vps) < vlogScatterMin || vps[0] != it.pKV.Vptr {
		return false
	}
	it.scatterStarts++
	it.sc2.reset()
	it.sc.read(it.db.vlog, it.db.vlogReaders(), vps, gen, limit)
	it.sc.toEnd = toEnd
	return true
}

// scatterExtend, as the scan starts on sc's batch, which runs to the end
// of the prefetch spans, adds the next entries to the spans and starts
// reading their values into sc2: the readers then have them read by the
// time the scan gets there, rather than starting only when it does (a
// reader takes longer to wake than the scan takes over a batch whose
// values are read). In a memMerge scan the batch also has the memtable
// rows among the new spans' rows: the gather goes on from where sc's
// stopped (gmc).
func (it *Iter) scatterExtend(gen int64) {
	took := it.lowerEnter()
	defer it.lowerExit(took)
	it.sc.toEnd = false // once per batch
	db := it.db
	if it.snapshotHLC == 0 || it.snapshotHLC != it.clock() || (!it.memMerge && !it.memEmpty()) ||
		!it.fc.positioned || it.fc.rows == nil {
		return // the spans are not to be extended (see Next)
	}
	var gmc *memCursors
	if it.memMerge {
		if it.gmc == nil {
			it.gmc = new(memCursors)
		}
		gmc = it.gmc
	}
	from := it.prefetchExtend()
	limit := db.vlog.wbufOff.Load()
	vps, toEnd := it.gatherVPtrs(it.sc2.vpsAhead[:0], limit, nil, from, gmc)
	it.sc2.vpsAhead = vps
	if len(vps) < vlogScatterMin {
		return
	}
	it.sc2.read(db.vlog, db.vlogReaders(), vps, gen, limit)
	it.sc2.toEnd = toEnd
}

// gatherVPtrs appends to vps the VLOG pointers of first (if not nil) and
// of the rows after it, in the order the scan serves them: the unserved
// rows of the spans from index fromSpan on, and, if mc is not nil, the
// memtable rows mc is at whose keys come before the spans run out, which
// it moves mc past (a FlexSpace row with the same key as one of them is
// not served). Up to vlogScatterMaxBatch, stopping where they run in
// order in the VLOG. toEnd reports that it got to the end of the spans.
func (it *Iter) gatherVPtrs(vps []VPtr, limit int64, first *KV, fromSpan int, mc *memCursors) (_ []VPtr, toEnd bool) {
	run := 0 // values in a row that each follow the one before in the VLOG
	add := func(kv *KV) bool {
		if kv.isTombstone() || !kv.HasVPtr() {
			return true
		}
		p := kv.Vptr
		if p.Length > vlogScatterMaxValue || int64(p.Offset)+vlogEntryHeaderSize > limit {
			return len(vps) > 0 // left out, unless it is the current row's
		}
		if n := len(vps); n > 0 {
			q := vps[n-1]
			if p.Offset > q.Offset && p.Offset <= q.Offset+uint64(vlogEntryHeaderSize)+q.Length+vlogReadaheadGap {
				run++
			} else {
				run = 0
			}
		}
		vps = append(vps, p)
		const inOrderRun = 8
		if run >= inOrderRun {
			vps = vps[:len(vps)-inOrderRun]
			return false
		}
		return len(vps) < vlogScatterMaxBatch
	}
	more := true
	if first != nil {
		more = add(first) && len(vps) == 1
	}
	i, j := fromSpan, 0
	if i < it.pfSpanCount {
		j = it.pfSpans[i].pos
	}
	for more {
		// The next span row.
		for i < it.pfSpanCount && j >= it.pfSpans[i].end {
			if i++; i < it.pfSpanCount {
				j = it.pfSpans[i].pos
			}
		}
		if i >= it.pfSpanCount {
			break
		}
		s := &it.pfSpans[i].kvs[j]
		shadowed := false
		if mc != nil {
			for mp := mc.peek(); more && mp != nil && mp.Key <= s.Key; mp = mc.peek() {
				shadowed = shadowed || mp.Key == s.Key
				more = add(mp)
				mc.next(mp.Key)
			}
			if !more {
				if shadowed {
					j++
				}
				break
			}
		}
		j++
		if !shadowed {
			more = add(s)
		}
	}
	// At the end of the spans if no row of them is left.
	for ; i < it.pfSpanCount; i++ {
		if j < it.pfSpans[i].end {
			return vps, false
		}
		if i+1 < it.pfSpanCount {
			j = it.pfSpans[i+1].pos
		}
	}
	return vps, true
}

// GetAnySizeAppend is GetAnySize that appends the value to dst, with
// the same allocation control as FetchVAppend.
func (it *Iter) GetAnySizeAppend(dst []byte) (key string, val []byte, vtyp uint64, hlc HLC, found bool, err error) {
	if !it.valid || it.pKV == nil {
		return "", dst, 0, 0, false, nil
	}
	key = it.pKV.Key
	val, vtyp, hlc, err = it.FetchVAppend(dst)
	return key, val, vtyp, hlc, true, err
}

// ====================== Callback-based iteration ======================

// iterResolvedValue returns the value for the current iterator position,
// resolving VLOG pointers if needed.
func (it *Iter) iterResolvedValue() []byte {
	if it.pKV == nil || it.skipValues {
		return nil
	}
	if !it.pKV.HasVPtr() {
		return it.Vin()
	}

	if it.pKV.Vptr.Length == rawVlenTombstone || it.db.vlog == nil {
		val, _, _, err := it.db.resolveVPtr(*it.pKV, it.x)
		if err != nil {
			iterIOPanic(err)
		}
		return val
	}
	val, err := it.vlogValueAppend(nil, it.pKV.Vptr)
	if err != nil {
		iterIOPanic(err)
	}
	return val
}

// Ascend/Descend/AscendRange/DescendRange are available as methods
// on ReadOnlyDB and WritableDB inside View/Update transactions.
// See tx.go for the transaction-based iteration API.
