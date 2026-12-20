package yogadb

import (
	"fmt"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
)

// ====================== Interval cache ======================
//
// The interval cache is a critical data structure in FlexDB.
// It sits between the sparse KV index and FlexSpace, caching
// decoded KV intervals so that lookups avoid re-reading and
// re-decoding from disk. The cache uses 1024 hash-partitioned
// shards with CLOCK replacement eviction and reference counting.
//
// Lookup path:
//      Get(key) ->
//      sparse index finds anchor ->
//      cache partition (by key hash) ->
//      getEntry() (cache hit or FlexSpace load) ->
//      FindKeyGE (binary search) -> value
//

type dbAnchor struct {
	key string // smallest key in this interval ("" = sentinel null key)

	// loff is the relative loff; actual loff = loff + accumulated shift from parents
	// loff was promoted to int64 since we saw silent
	// overflow bugs with the original uint32. See the note
	// at the top of sparseindextree.go.
	loff int64

	psize       uint32 // packed size of this interval in FlexSpace
	unsorted    uint8  // count of unsorted appended KVs
	partitionID int    // cached cachePartitionID(key), set once at creation
	fce         *intervalCacheEntry

	// seq counts the cache entries installed for this anchor; loc is
	// where its page is on disk, for a reader with no lock, published
	// while it has no entry (lowerMiss; Seq.lean). An entry is installed
	// before the page can be written, so a write of the page comes after
	// a bump of seq, and a reader that sees seq move drops what it read.
	seq atomic.Uint64
	loc atomic.Pointer[anchorLoc]
	// queued: in db.locQ (queueLoc).
	queued atomic.Bool
}

// anchorLoc is an anchor's page on disk: its extents, as of seq and the
// FlexSpace GC generation gcgen.
type anchorLoc struct {
	ext      []Offlen
	psize    uint32
	unsorted uint8
	seq      uint64
	gcgen    uint64
}

// pageWrite is called before the anchor's page is written somewhere new
// (an update that may move it, or an insert): the page's old location,
// wherever it was kept, is good no more. A write in place (Overwrite)
// needs none: the page stays where it was.
func (a *dbAnchor) pageWrite() {
	a.seq.Add(1)
	a.loc.Store(nil)
}

// loadFce atomically loads anchor.fce. Safe for lock-free reads.
func (a *dbAnchor) loadFce() *intervalCacheEntry {
	return (*intervalCacheEntry)(atomic.LoadPointer((*unsafe.Pointer)(unsafe.Pointer(&a.fce))))
}

// storeFce atomically stores anchor.fce. Use under partition lock.
func (a *dbAnchor) storeFce(fce *intervalCacheEntry) {
	if fce != nil {
		a.seq.Add(1)
		a.loc.Store(nil)
	}
	atomic.StorePointer((*unsafe.Pointer)(unsafe.Pointer(&a.fce)), unsafe.Pointer(fce))
}

type intervalCacheEntry struct {
	// First, on one cache line, what a lock-free reader reads: the view
	// (vseq, vptr, vlen) and loading. The view is the entry's contents as
	// published to lock-free readers (MVCC.md, section 8.1): kvs[:count]
	// as of the last publish, never written again below its length. It is
	// kept in two slots, not behind a pointer to a header, so a reader
	// reaches the rows from this line in one more load, and no header
	// keeps a replaced rows array alive. vseq counts the publishes; slot
	// vseq&1 is the current view (none while vseq is 0). Publish n sets
	// vbeg to n, fills slot n&1, then sets vseq to n. So the slot a
	// reader read for publish s is rewritten only by publish s+2, which
	// sets vbeg past s+1 before it writes: a reader that finds vbeg at
	// most s+1 after its reads read publish s's pair (view), and a
	// reader never waits for a writer.
	vseq    atomic.Uint64
	vbeg    atomic.Uint64
	vptr    [2]unsafe.Pointer // *KV, atomic
	vlen    [2]atomic.Int64
	loading atomic.Bool // being loaded; set before the entry is published

	anchor    *dbAnchor
	kvs       []KV                    // decoded KV slice (sorted when unsorted==0)
	size      int                     // sum of kvSizeApprox for all kvs
	baseHLC   HLC                     // minimum HLC used by cached slottedSize
	slotSize  int                     // cached slotted-page encoded size
	slotValid bool                    // true when baseHLC and slotSize match kvs[:count]
	count     int                     // same as len(kvs)
	frag      bool                    // needs defrag
	dirty     bool                    // modified in cache, not yet written to FlexSpace
	dirtyNode *memSparseIndexTreeNode // leaf node containing anchor (set when dirty=true)
	// eloc is where the entry's page is on disk, if known: set when a
	// reader installs the entry from a location, good while the anchor's
	// seq is eloc.seq (a page write bumps seq: pageWrite). Eviction
	// publishes it (MVCC.md 8.2, rule (i); TotalLocs.tla). Under p.mu.
	eloc *anchorLoc
	// lloc is the location a load found (loadInterval), written with no
	// lock while loading; getEntry moves it to eloc under p.mu.
	lloc    *anchorLoc
	access  int32 // clock chance counter (atomic)
	refcnt  int32 // active users (atomic)
	loadErr error // error from loadInterval (nil on success)
	prev    *intervalCacheEntry
	next    *intervalCacheEntry

	// pageWritten: writeDirtyPagesInPlace wrote the page, which still
	// fits; flushDirtyPages finishes it. The flusher's alone.
	pageWritten bool

	// kvs, count and size are the writers' working copy; each change to
	// them ends with publish (the view, above).
	// held: a split moved rows out of this entry, and its view keeps
	// them until the next reader index is published (holdView).
	held bool
}

// view returns the entry's contents as last published, and whether
// there are any (a publish).
func (fce *intervalCacheEntry) view() ([]KV, bool) {
	for {
		s := fce.vseq.Load()
		if s == 0 {
			return nil, false
		}
		i := s & 1
		p := atomic.LoadPointer(&fce.vptr[i])
		n := fce.vlen[i].Load()
		// Slot i is rewritten only by publish s+2, which sets vbeg to
		// s+2 before it writes the slot.
		if fce.vbeg.Load() <= s+1 {
			return unsafe.Slice((*KV)(p), n), true
		}
	}
}

// publish makes kvs[:count] the entry's view. Its capacity is cut, so an
// append in place past count never writes a row of the view.
func (fce *intervalCacheEntry) publish() {
	if fce.held {
		return // publishLower publishes it
	}
	// Fill the slot not in use, then make it current (view). Publishes
	// of one entry are made one at a time: each holds the entry's writer.
	s := fce.vseq.Load()
	i := (s + 1) & 1
	fce.vbeg.Store(s + 1)
	ptr := unsafe.Pointer(unsafe.SliceData(fce.kvs))
	atomic.StorePointer(&fce.vptr[i], ptr)
	fce.vlen[i].Store(int64(fce.count))
	fce.vseq.Store(s + 1)
	// Begin retiring the other slot now, so it cannot pin the old
	// array until the next publish. As with a reuse, announce s+2
	// before clearing it: a reader of s will retry, and readers of
	// s+1 can still take the current pair.
	if s != 0 && atomic.LoadPointer(&fce.vptr[s&1]) != ptr {
		fce.vbeg.Store(s + 2)
		atomic.StorePointer(&fce.vptr[s&1], nil)
	}
}

// intervalViewFindKeyGE is intervalCacheEntryFindKeyGE on a view.
func intervalViewFindKeyGE(kvs []KV, key string) (int, bool) {
	lo, hi := 0, len(kvs)
	for lo < hi {
		mid := (lo + hi) >> 1
		if key > kvs[mid].Key {
			lo = mid + 1
		} else if key < kvs[mid].Key {
			hi = mid
		} else {
			return mid, true
		}
	}
	return lo, false
}

type intervalCachePartition struct {
	db   *FlexDB
	mu   sync.Mutex
	cap  int64
	size int64
	tick *intervalCacheEntry // clock pointer
	// loaded wakes those waiting for an entry of this partition that
	// another goroutine is loading (getEntry).
	loaded waker
}

type intervalCache struct {
	db         *FlexDB
	cap        int64
	partitions [intervalCachePartitionCount]intervalCachePartition
}

func newCache(db *FlexDB, capMB uint64) *intervalCache {
	c := &intervalCache{db: db, cap: int64(capMB << 20)}
	for i := range c.partitions {
		c.partitions[i].db = db
		c.partitions[i].cap = c.cap / intervalCachePartitionCount
	}
	return c
}

func (c *intervalCache) getPartition(anchor *dbAnchor) *intervalCachePartition {
	return &c.partitions[anchor.partitionID]
}

func (c *intervalCache) hasDirtyPages() bool {
	if c == nil || c.db == nil || c.db.tree == nil {
		return false
	}
	for leaf := c.db.tree.leafHead; leaf != nil; leaf = leaf.next {
		for i := 0; i < leaf.count; i++ {
			anchor := leaf.anchors[i]
			if anchor == nil {
				continue
			}
			fce := anchor.loadFce()
			if fce != nil && fce.dirty {
				return true
			}
		}
	}
	return false
}

// flushDirtyPages writes all dirty cache entries to FlexSpace via Overwrite.
// It walks the sparse index tree leaf-by-leaf to compute correct absolute loffs,
// avoiding stale dirtyLoff values that can occur after splits shift offsets.
// writeDirtyPagesInPlace is the I/O of flushDirtyPages, for the flusher,
// which holds flushMu and lets the readers run: it encodes each dirty
// page that still fits its place and writes it there, and marks it
// pageWritten for flushDirtyPages, which the flusher then runs under the
// read sweep to finish what readers see (the FlexTree's tags, the pages
// that grew and move, the dirty flags). The readers do not mind the
// writes: a dirty page's cache entry stays in the cache (calibrate keeps
// dirty entries), so no reader reads its bytes on disk, and the flusher
// alone changes the sparse index, the FlexTree and the entries' kvs that
// this reads.
func (c *intervalCache) writeDirtyPagesInPlace() error {
	if c.db == nil || c.db.tree == nil {
		return nil
	}
	for leaf := c.db.tree.leafHead; leaf != nil; leaf = leaf.next {
		shift := int64(0)
		for n := leaf; n.parent != nil; n = n.parent {
			shift += n.parent.children[n.parentID].shift
		}
		for i := 0; i < leaf.count; i++ {
			anchor := leaf.anchors[i]
			if anchor == nil || anchor.psize == 0 {
				continue
			}
			fce := anchor.loadFce()
			if fce == nil || !fce.dirty || fce.pageWritten {
				continue
			}
			buf := c.db.encodePageTo(fce.kvs[:fce.count], int(anchor.psize))
			if len(buf) != int(anchor.psize) {
				continue // it grows: flushDirtyPages moves it
			}
			absLoff := uint64(anchor.loff + shift)
			if err := c.db.ff.Overwrite(buf, absLoff, uint64(anchor.psize)); err != nil {
				return fmt.Errorf("writeDirtyPagesInPlace overwrite anchor key=%q absLoff=%d psize=%d: %w",
					anchor.key, absLoff, anchor.psize, err)
			}
			fce.pageWritten = true
			if testHookPageWritten != nil {
				testHookPageWritten()
			}
		}
	}
	return nil
}

// testHookPageWritten, if set, runs after writeDirtyPagesInPlace writes a
// page, holding flushMu only.
var testHookPageWritten func()

func (c *intervalCache) flushDirtyPages() error {
	_, err := c.flushDirtyPagesFrom(nil, time.Time{})
	return err
}

// dirtyPagesPos is where flushDirtyPagesFrom stopped: the anchor at index i
// of leaf is next.
type dirtyPagesPos struct {
	leaf *memSparseIndexTreeNode
	i    int
}

// flushDirtyPagesFrom is flushDirtyPages from pos (the start if pos is
// nil) until deadline, if not zero, has passed, checked between pages: it
// returns where to go on, or nil when it is done. The flusher writes the
// pages in chunks so, with the read sweep let go between them: between
// two calls nothing but the flusher changes the sparse index, so pos stays
// good, and each page is moved whole within a chunk.
func (c *intervalCache) flushDirtyPagesFrom(pos *dirtyPagesPos, deadline time.Time) (*dirtyPagesPos, error) {
	if c.db == nil {
		return nil, nil
	}
	tree := c.db.tree
	if tree == nil {
		return nil, nil
	}
	var flushOverwrites, flushUpdates int
	var flushUpdateGarbage int64
	// Walk the sparse index tree leaf linked list.
	leaf, start := tree.leafHead, 0
	if pos != nil {
		leaf, start = pos.leaf, pos.i
	}
	for leaf != nil {
		// Compute shift for this leaf by walking up to root.
		shift := int64(0)
		n := leaf
		for n.parent != nil {
			shift += n.parent.children[n.parentID].shift
			n = n.parent
		}
		// Check each anchor in this leaf.
		for i := start; i < leaf.count; i++ {
			if !deadline.IsZero() && i > start && time.Now().After(deadline) {
				return &dirtyPagesPos{leaf: leaf, i: i}, nil
			}
			anchor := leaf.anchors[i]
			if anchor == nil {
				continue
			}
			fce := anchor.loadFce()
			if fce == nil || !fce.dirty {
				continue
			}
			if anchor.psize == 0 {
				fce.dirty = false
				continue
			}
			absLoff := uint64(anchor.loff + shift)
			var buf []byte
			if fce.pageWritten {
				fce.pageWritten = false
			} else {
				buf = c.db.encodePageTo(fce.kvs[:fce.count], int(anchor.psize))
			}
			if buf == nil || len(buf) == int(anchor.psize) {
				// Normal case: padded page fits exactly.
				if buf != nil {
					err := c.db.ff.Overwrite(buf, absLoff, uint64(anchor.psize))
					if err != nil {
						return nil, fmt.Errorf("flushDirtyPages overwrite anchor key=%q loff=%d shift=%d absLoff=%d psize=%d maxLoff=%d count=%d: %w",
							anchor.key, anchor.loff, shift, absLoff, anchor.psize, c.db.ff.tree.MaxLoff, fce.count, err)
					}
				}
				if err := c.db.clearInteriorAnchorTags(absLoff, uint64(anchor.psize)); err != nil {
					return nil, fmt.Errorf("flushDirtyPages clear interior anchor tags key=%q loff=%d psize=%d: %w",
						anchor.key, absLoff, anchor.psize, err)
				}
				flushOverwrites++
			} else {
				// Content exceeds current psize. This happens when:
				// (a) HLC delta overflow inflates encoding, or
				// (b) page was tight (from initial flush or post-vacuum) and grew.
				// Resize to slottedPageMaxSize to provide in-place overwrite
				// capacity for future updates. If content exceeds that, use tight.
				growTarget := slottedPageMaxSize
				if len(buf) > slottedPageMaxSize {
					growTarget = len(buf)
				}
				padBuf := c.db.encodePageTo(fce.kvs[:fce.count], growTarget)
				oldPsize := anchor.psize
				anchor.unsorted = 0
				_, err := c.db.updateAnchorPage(anchor, absLoff, padBuf, oldPsize)
				if err != nil {
					return nil, fmt.Errorf("flushDirtyPages update anchor key=%q loff=%d absLoff=%d psize=%d bufLen=%d maxLoff=%d: %w",
						anchor.key, anchor.loff, absLoff, oldPsize, len(padBuf), c.db.ff.tree.MaxLoff, err)
				}
				newPsize := uint32(len(padBuf))
				anchor.psize = newPsize

				// The FlexTree shifted subsequent loffs by (newPsize - oldPsize).
				// Propagate the same shift in the anchor tree so that subsequent
				// anchors' absLoff values remain correct.
				if newPsize != oldPsize {
					shiftDelta := int64(newPsize) - int64(oldPsize)
					nh := memSparseIndexTreeHandler{node: leaf, idx: i, shift: shift}
					nh.shiftUpPropagate(shiftDelta)
				}
				flushUpdates++
				flushUpdateGarbage += int64(oldPsize)
			}
			fce.dirty = false
		}
		leaf = leaf.next
		start = 0
	}
	//if flushUpdates > 0 || flushOverwrites > 0 {
	//	alwaysPrintf("flushDirtyPages: overwrites=%d updates=%d updateGarbage=%d",
	//		flushOverwrites, flushUpdates, flushUpdateGarbage)
	//}
	return nil, nil
}

// allocEntryForNewAnchor creates a new (empty) cache entry for a freshly created anchor.
func (p *intervalCachePartition) allocEntryForNewAnchor(anchor *dbAnchor) *intervalCacheEntry {
	p.mu.Lock()
	defer p.mu.Unlock()
	fce := &intervalCacheEntry{anchor: anchor}
	anchor.storeFce(fce)
	p.insertIntoClock(fce)
	atomic.AddInt32(&fce.refcnt, 1)
	atomic.StoreInt32(&fce.access, intervalCacheEntryChance)
	p.size += int64(32) // base overhead
	return fce
}

func (p *intervalCachePartition) installCleanEntry(anchor *dbAnchor, kvs []KV, baseHLC HLC, slotSize int) {
	p.installCleanEntryWithSize(anchor, kvs, baseHLC, slotSize, -1)
}

func (p *intervalCachePartition) installCleanEntryWithSize(anchor *dbAnchor, kvs []KV, baseHLC HLC, slotSize int, approxSize int) {
	p.installCleanEntryWithSizeMaybeOwned(anchor, append([]KV(nil), kvs...), baseHLC, slotSize, approxSize)
}

func (p *intervalCachePartition) installCleanEntryOwnedWithSize(anchor *dbAnchor, kvs []KV, baseHLC HLC, slotSize int, approxSize int) {
	p.installCleanEntryWithSizeMaybeOwned(anchor, kvs, baseHLC, slotSize, approxSize)
}

func (p *intervalCachePartition) installCleanEntryWithSizeMaybeOwned(anchor *dbAnchor, kvs []KV, baseHLC HLC, slotSize int, approxSize int) {
	fce := &intervalCacheEntry{
		anchor:    anchor,
		kvs:       kvs,
		baseHLC:   baseHLC,
		slotSize:  slotSize,
		slotValid: true,
		count:     len(kvs),
	}
	if approxSize >= 0 {
		fce.size = approxSize
	}
	for i := range fce.kvs {
		if approxSize < 0 {
			fce.size += kvSizeApprox(&fce.kvs[i])
		}
	}
	fce.publish()

	p.mu.Lock()
	old := anchor.loadFce()
	if old != nil && old.anchor == anchor {
		p.size -= p.freeEntry(old)
	}
	anchor.storeFce(fce)
	p.insertIntoClock(fce)
	atomic.StoreInt32(&fce.access, intervalCacheEntryChance)
	p.size += int64(32 + fce.size)
	p.calibrate()
	p.mu.Unlock()
}

// installRead caches kvs, anchor a's rows as a reader with no lock read
// them from its page when a's seq was seq. It does so only if a is still
// uncached and its seq unchanged: a page's bytes change only while its
// interval is cached (a write loads it first), and caching it bumps seq
// (storeFce), so the rows are the page as it is. Never dirty: the
// writers' paths look only at dirty entries, and a writer that loads a
// finds this entry, as it would one a striped reader loaded.
func (p *intervalCachePartition) installRead(a *dbAnchor, kvs []KV, seq uint64, loc *anchorLoc) {
	fce := &intervalCacheEntry{anchor: a, kvs: kvs, count: len(kvs)}
	for i := range kvs {
		fce.size += kvSizeApprox(&kvs[i])
	}
	fce.publish()
	p.mu.Lock()
	if a.loadFce() == nil && a.seq.Load() == seq {
		a.storeFce(fce)
		if loc != nil {
			el := *loc
			el.seq = a.seq.Load()
			fce.eloc = &el
		}
		p.insertIntoClock(fce)
		atomic.StoreInt32(&fce.access, intervalCacheEntryChance)
		p.size += int64(32 + fce.size)
		p.calibrate()
	}
	p.mu.Unlock()
}

func (p *intervalCachePartition) insertIntoClock(fce *intervalCacheEntry) {
	if p.tick == nil {
		p.tick = fce
		fce.prev = fce
		fce.next = fce
	} else {
		fce.prev = p.tick.prev
		fce.next = p.tick
		fce.prev.next = fce
		fce.next.prev = fce
	}
}

func (p *intervalCachePartition) removeFromClock(fce *intervalCacheEntry) {
	if fce.next == fce {
		p.tick = nil
	} else {
		if p.tick == fce {
			p.tick = fce.next
		}
		fce.prev.next = fce.next
		fce.next.prev = fce.prev
	}
}

func (p *intervalCachePartition) releaseEntry(fce *intervalCacheEntry) {
	atomic.AddInt32(&fce.refcnt, -1)
}

// freeEntry removes and frees a cache entry. Returns the freed size. Caller holds p.mu.
func (p *intervalCachePartition) freeEntry(fce *intervalCacheEntry) int64 {
	if fce.dirty {
		if err := p.flushDirtyEntry(fce); err != nil {
			panicf("freeEntry flushDirtyEntry: %v", err)
		}
	}
	freed := int64(32 + fce.size)
	if fce.anchor != nil {
		fce.anchor.storeFce(nil)
	}
	p.removeFromClock(fce)
	return freed
}

// flushDirtyEntry writes a dirty cache entry to FlexSpace via Overwrite.
// Computes the absolute loff by walking from the leaf node to the root.
// Caller holds p.mu.
func (p *intervalCachePartition) flushDirtyEntry(fce *intervalCacheEntry) error {
	if !fce.dirty || fce.anchor == nil {
		return nil
	}
	anchor := fce.anchor
	if anchor.psize == 0 {
		fce.dirty = false
		return nil
	}
	// Compute absolute loff by walking from leaf to root.
	shift := int64(0)
	n := fce.dirtyNode
	for n != nil && n.parent != nil {
		shift += n.parent.children[n.parentID].shift
		n = n.parent
	}
	absLoff := uint64(anchor.loff + shift)
	buf := slottedPageEncodePadded(fce.kvs[:fce.count], int(anchor.psize))
	if len(buf) == int(anchor.psize) {
		err := p.db.ff.Overwrite(buf, absLoff, uint64(anchor.psize))
		if err != nil {
			return fmt.Errorf("flushDirtyEntry overwrite anchor key=%q loff=%d absLoff=%d psize=%d maxLoff=%d: %w",
				anchor.key, anchor.loff, absLoff, anchor.psize, p.db.ff.tree.MaxLoff, err)
		}
		if err := p.db.clearInteriorAnchorTags(absLoff, uint64(anchor.psize)); err != nil {
			return fmt.Errorf("flushDirtyEntry clear interior anchor tags key=%q loff=%d psize=%d: %w",
				anchor.key, absLoff, anchor.psize, err)
		}
	} else {
		// Content exceeds current psize: see flushDirtyPages for explanation.
		growTarget := slottedPageMaxSize
		if len(buf) > slottedPageMaxSize {
			growTarget = len(buf)
		}
		padBuf := slottedPageEncodePadded(fce.kvs[:fce.count], growTarget)
		oldPsize := anchor.psize
		//alwaysPrintf("flushDirtyEntry Update: oldPsize=%d newSize=%d key=%q",
		//	oldPsize, len(padBuf), anchor.key)
		anchor.unsorted = 0
		_, err := p.db.updateAnchorPage(anchor, absLoff, padBuf, oldPsize)
		if err != nil {
			return fmt.Errorf("flushDirtyEntry update anchor key=%q loff=%d absLoff=%d psize=%d bufLen=%d maxLoff=%d: %w",
				anchor.key, anchor.loff, absLoff, oldPsize, len(padBuf), p.db.ff.tree.MaxLoff, err)
		}
		newPsize := uint32(len(padBuf))
		anchor.psize = newPsize

		// Propagate size change to anchor tree (same as flushDirtyPages).
		if newPsize != oldPsize && fce.dirtyNode != nil {
			shiftDelta := int64(newPsize) - int64(oldPsize)
			// Find anchor's index in the leaf node.
			idx := -1
			for j := 0; j < fce.dirtyNode.count; j++ {
				if fce.dirtyNode.anchors[j] == anchor {
					idx = j
					break
				}
			}
			if idx >= 0 {
				nh := memSparseIndexTreeHandler{node: fce.dirtyNode, idx: idx, shift: shift}
				nh.shiftUpPropagate(shiftDelta)
			}
		}
	}
	fce.dirty = false
	fce.dirtyNode = nil
	return nil
}

// calibrate evicts clean entries until size <= cap. Caller holds p.mu.
// Dirty entries are flushed at explicit Sync/flush checkpoints, where the
// caller recomputes sparse-index offsets in a controlled tree walk. Evicting a
// dirty entry here can resize FlexSpace in the middle of a write operation whose
// current anchor handler was computed before eviction.
func (p *intervalCachePartition) calibrate() {
	if p.size <= p.cap {
		return
	}
	for p.size > p.cap && p.tick != nil {
		victim := p.tick
		start := victim // save starting point for full-circle detection
		for victim.dirty || atomic.LoadInt32(&victim.refcnt) > 0 || atomic.LoadInt32(&victim.access) > 0 {
			if !victim.dirty && atomic.LoadInt32(&victim.refcnt) == 0 {
				atomic.AddInt32(&victim.access, -1)
			}
			victim = victim.next
			p.tick = victim
			if victim == start {
				break // full circle, give up
			}
		}
		if victim.dirty || atomic.LoadInt32(&victim.refcnt) > 0 || atomic.LoadInt32(&victim.access) > 0 {
			break
		}
		a := victim.anchor
		el := victim.eloc
		freed := p.freeEntry(victim)
		p.size -= freed
		if a != nil && a.psize > 0 && p.db != nil {
			// The page is where eloc says unless a write moved it
			// (pageWrite: seq) or a GC did (gcgen, checked by readers);
			// a write in place (Overwrite) leaves it there, with the
			// entry's contents, encoded as a.unsorted says.
			if el != nil && el.seq == a.seq.Load() && el.psize == a.psize {
				if el.unsorted != a.unsorted {
					c := *el
					c.unsorted = a.unsorted
					el = &c
				}
				a.loc.Store(el)
			} else {
				p.db.queueLoc(a)
			}
		}
	}
}

// getEntry returns the cache entry for anchor, loading it from FlexSpace if necessary.
func (p *intervalCachePartition) getEntry(anchor *dbAnchor, anchorLoff uint64, db *FlexDB) (*intervalCacheEntry, error) {
	p.mu.Lock()
	fce := anchor.loadFce()
	if fce != nil {
		atomic.AddInt32(&fce.refcnt, 1)
		isLoading := fce.loading.Load()
		p.mu.Unlock()
		if isLoading {
			// Another goroutine is loading it, from FlexSpace: wait
			// for it, blocked. It wakes us below.
			p.loaded.wait(func() bool { return !fce.loading.Load() })
		}
		atomic.StoreInt32(&fce.access, intervalCacheEntryChance)
		return fce, fce.loadErr
	}
	// miss: allocate and load
	fce = &intervalCacheEntry{anchor: anchor}
	// loading before the entry is visible: the lock-free path in
	// flexCursorNextInterval must never see it unloaded and not loading
	fce.loading.Store(true)
	atomic.AddInt32(&fce.refcnt, 1)
	anchor.storeFce(fce)
	p.insertIntoClock(fce)
	p.size += int64(32)
	p.mu.Unlock()

	// load interval from FlexSpace (without lock)
	fce.loadErr = p.loadInterval(fce, anchor, anchorLoff, db)

	p.mu.Lock()
	p.size += int64(fce.size)
	if fce.loadErr == nil {
		fce.eloc, fce.lloc = fce.lloc, nil
	}
	fce.loading.Store(false) // publishes kvs, count, loadErr
	atomic.StoreInt32(&fce.access, intervalCacheEntryChance)
	p.calibrate()
	p.mu.Unlock()
	p.loaded.wake() // after the store: those waiting for this entry
	return fce, fce.loadErr
}

// getEntryUnsorted returns the cache entry only if already loaded,
// OR forces a load if the unsorted quota is exceeded.
func (p *intervalCachePartition) getEntryUnsorted(anchor *dbAnchor, anchorLoff uint64, db *FlexDB) (*intervalCacheEntry, error) {
	// Atomic load - no lock needed just to check if fce is populated.
	fce := anchor.loadFce()
	if fce != nil || anchor.unsorted >= flexdbUnsortedWriteQuota || anchor.psize >= flexdbSparseIntervalSize {
		return p.getEntry(anchor, anchorLoff, db)
	}
	return nil, nil
}

// loadInterval reads the FlexSpace interval and populates fce.
func (p *intervalCachePartition) loadInterval(fce *intervalCacheEntry, anchor *dbAnchor, anchorLoff uint64, db *FlexDB) error {
	fce.kvs = fce.kvs[:0]
	fce.size = 0
	fce.count = 0
	if anchor.psize == 0 {
		fce.publish() // empty, so a lock-free reader can tell (lowerHit)
		return nil
	}
	itvbuf := make([]byte, anchor.psize)
	var frag uint64
	n, fragOut, ext, located, err := db.ff.ReadLocated(itvbuf, anchorLoff, uint64(anchor.psize))
	if err != nil {
		return fmt.Errorf("flexdb: loadInterval ReadFragmentation at loff %d psize %d: %w", anchorLoff, anchor.psize, err)
	}
	if n != int(anchor.psize) {
		return fmt.Errorf("flexdb: loadInterval short read at loff %d: got %d, want %d", anchorLoff, n, anchor.psize)
	}
	frag = fragOut
	if located {
		// Where the page is on disk, for the entry to publish when it is
		// evicted (MVCC.md 8.2; TotalLocs.tla, WriterRestamps). The seq
		// is the one this entry's install set; getEntry stores it.
		fce.lloc = &anchorLoc{ext: ext, psize: anchor.psize, unsorted: anchor.unsorted,
			seq: anchor.seq.Load(), gcgen: db.ff.gcGen.Load()}
	}

	src := itvbuf
	if slottedPageIsSlotted(src) {
		// Decode slotted page.
		kvs, consumed, err := slottedPageDecode(src)
		if err != nil {
			return fmt.Errorf("flexdb: loadInterval slotted page decode at loff %d psize %d: %w",
				anchorLoff, anchor.psize, err)
		}
		for _, kv := range kvs {
			fce.kvs = append(fce.kvs, kv)
			fce.size += kvSizeApprox(&kv)
			fce.count++
		}
		src = src[consumed:]
	}
	// All KV.SLOT_BLOCKS data should be slotted page format.
	// kv128 format is no longer written to KV.SLOT_BLOCKS.
	if len(src) > 0 {
		return fmt.Errorf("flexdb: loadInterval unexpected non-slotted data at loff %d: %d trailing bytes, first 16 bytes: %x",
			anchorLoff, len(src), src[:min(len(src), 16)])
	}

	// If unsorted, sort and dedup.
	// SliceStable preserves the relative order of equal keys, which is critical:
	// unsorted appends (overwrites) come after sorted entries in FlexSpace,
	// and intervalCacheDedup keeps the last occurrence, so stability ensures
	// the latest value is kept.
	if anchor.unsorted > 0 {
		sort.SliceStable(fce.kvs, func(i, j int) bool {
			return kvLess(fce.kvs[i], fce.kvs[j])
		})
		fce.kvs, fce.size = intervalCacheDedup(fce.kvs)
		fce.count = len(fce.kvs)
	}

	// fragmentation hint
	if frag > uint64(fce.count>>1) {
		fce.frag = true
	}
	fce.publish()
	return nil
}

// intervalCacheDedup deduplicates a sorted KV slice (keeps highest HLC per key).
// PRE: kvs must be sorted by ascending Key.
func intervalCacheDedup(kvs []KV) ([]KV, int) {
	if len(kvs) == 0 {
		return kvs, 0
	}
	out := kvs[:0]
	i := 0
	var prevKey string
	hasPrev := false
	for i < len(kvs) {
		if hasPrev {
			if prevKey > kvs[i].Key {
				panicf("internal logic error: PRE-condition violated, kvs was not sorted by key! prevKey=%q > key=%q; kvs='%#v'", prevKey, kvs[i].Key, kvs)
			}
		}

		best := i
		j := i + 1
		for j < len(kvs) && kvs[i].Key == kvs[j].Key {
			if kvs[j].Hlc > kvs[best].Hlc {
				best = j
			}
			j++
		}
		out = append(out, kvs[best])
		if j < len(kvs) {
			prevKey = kvs[i].Key
			hasPrev = true
		}
		i = j
	}
	size := 0
	for _, kv := range out {
		size += kvSizeApprox(&kv)
	}
	return out, size
}

// intervalCacheEntryFindKeyGE: binary search for first position >= key. Returns (idx, exact).
func intervalCacheEntryFindKeyGE(fce *intervalCacheEntry, key string) (int, bool) {
	lo, hi := 0, fce.count
	for lo < hi {
		mid := (lo + hi) >> 1
		if key > fce.kvs[mid].Key {
			lo = mid + 1
		} else if key < fce.kvs[mid].Key {
			hi = mid
		} else {
			return mid, true
		}
	}
	return lo, false
}

// intervalCacheEntryFindKeyEQ returns an exact key match, if present.
func intervalCacheEntryFindKeyEQ(fce *intervalCacheEntry, key string) (int, bool) {
	return intervalCacheEntryFindKeyGE(fce, key)
}

// cow reports that an entry's rows must be changed copy-on-write: a View
// is open, and one of its iterators may hold a slice of them (MVCC.md,
// step 3c). An array's rows below the greatest count it was published
// with are then never written again.
func (p *intervalCachePartition) cow() bool {
	// Always, now: the rows are published to lock-free readers (view).
	return true
}

func (p *intervalCachePartition) cacheEntryInsert(fce *intervalCacheEntry, kv KV, idx int) {
	slotWasValid := fce.slotValid
	oldBaseHLC := fce.baseHLC
	if idx == fce.count {
		// Past every published row: in place.
		fce.kvs = append(fce.kvs[:fce.count], kv)
	} else if p.cow() {
		kvs := make([]KV, fce.count+1)
		copy(kvs, fce.kvs[:idx])
		kvs[idx] = kv
		copy(kvs[idx+1:], fce.kvs[idx:fce.count])
		fce.kvs = kvs
	} else {
		fce.kvs = append(fce.kvs, KV{})
		copy(fce.kvs[idx+1:], fce.kvs[idx:])
		fce.kvs[idx] = kv
	}
	approx := kvSizeApprox(&kv)
	fce.size += approx
	fce.count++
	fce.publish()
	if slotWasValid && fce.count > 1 && kv.Hlc >= oldBaseHLC {
		fce.slotSize += slottedKVEncodedSize(kv, oldBaseHLC)
	} else {
		fce.slotValid = false
	}
	p.mu.Lock()
	p.size += int64(approx)
	p.mu.Unlock()
}

func (p *intervalCachePartition) cacheEntryReplace(fce *intervalCacheEntry, kv KV, idx int) {
	old := fce.kvs[idx]
	oldSz := kvSizeApprox(&old)
	newSz := kvSizeApprox(&kv)
	if p.cow() {
		fce.kvs = slices.Clone(fce.kvs[:fce.count])
	}
	fce.kvs[idx] = kv
	diff := newSz - oldSz
	fce.size += diff
	fce.slotValid = false
	fce.publish()
	p.mu.Lock()
	p.size += int64(diff)
	p.mu.Unlock()
}

func (p *intervalCachePartition) replaceEntryContents(fce *intervalCacheEntry, kvs []KV, size int) {
	diff := size - fce.size
	fce.kvs = kvs
	fce.count = len(kvs)
	fce.size = size
	fce.slotValid = false
	fce.publish()
	p.mu.Lock()
	p.size += int64(diff)
	p.mu.Unlock()
}

func intervalCacheEntryPreviewUpsert(fce *intervalCacheEntry, kv KV, idx int, eq bool) ([]KV, int) {
	var kvs []KV
	if eq {
		kvs = append([]KV(nil), fce.kvs[:fce.count]...)
		kvs[idx] = kv
	} else {
		kvs = make([]KV, fce.count+1)
		copy(kvs[:idx], fce.kvs[:idx])
		kvs[idx] = kv
		copy(kvs[idx+1:], fce.kvs[idx:fce.count])
	}
	size := 0
	for i := range kvs {
		size += kvSizeApprox(&kvs[i])
	}
	return kvs, size
}

func (p *intervalCachePartition) cacheEntryDelete(fce *intervalCacheEntry, idx int) {
	old := fce.kvs[idx]
	sz := kvSizeApprox(&old)
	if p.cow() {
		kvs := make([]KV, fce.count-1)
		copy(kvs, fce.kvs[:idx])
		copy(kvs[idx:], fce.kvs[idx+1:fce.count])
		fce.kvs = kvs
	} else {
		copy(fce.kvs[idx:], fce.kvs[idx+1:fce.count])
		fce.kvs = fce.kvs[:fce.count-1]
	}
	fce.size -= sz
	fce.count--
	fce.slotValid = false
	fce.publish()
	p.mu.Lock()
	p.size -= int64(sz)
	p.mu.Unlock()
}

func (c *intervalCache) destroyAll() {
	for i := range c.partitions {
		p := &c.partitions[i]
		p.mu.Lock()
		p.tick = nil // let GC clean up
		p.size = 0
		p.mu.Unlock()
	}
}

// wouldEvictToAdmit reports whether admitting an interval of psize page bytes
// would push the partition past capacity (forcing an eviction). Decoded
// entries are larger than their page bytes, so this is a lower bound.
func (p *intervalCachePartition) wouldEvictToAdmit(psize uint32) bool {
	p.mu.Lock()
	full := p.size+int64(psize) > p.cap
	p.mu.Unlock()
	return full
}

var pointLookupPagePool = sync.Pool{New: func() any {
	b := make([]byte, slottedPageMaxSize)
	return &b
}}

// getInPlaceIfUncached serves a point lookup straight from the page bytes when
// the interval is not cached and caching it would evict another interval
// (the working set exceeds the cache). Decoding and installing a whole page
// to return one KV costs ~one allocation per page entry plus an eviction;
// slottedPageFind allocates only the matching value. When the cache has room,
// handled is false and the caller loads the interval normally, so warm-up and
// locality are unchanged. A cached interval is always used (it may be dirty).
//
// Caller holds topMutRW (shared or exclusive), as for getEntry.
func (db *FlexDB) getInPlaceIfUncached(anchor *dbAnchor, anchorLoff uint64, key string) (kv KV, found, handled bool, err error) {
	if anchor == nil || anchor.psize == 0 || anchor.loadFce() != nil {
		return KV{}, false, false, nil
	}
	if !db.cache.getPartition(anchor).wouldEvictToAdmit(anchor.psize) {
		return KV{}, false, false, nil
	}
	psize := int(anchor.psize)
	var buf []byte
	var pooled *[]byte
	if psize <= slottedPageMaxSize {
		pooled = pointLookupPagePool.Get().(*[]byte)
		buf = (*pooled)[:psize]
		defer pointLookupPagePool.Put(pooled)
	} else {
		buf = make([]byte, psize)
	}
	n, _, err := db.ff.ReadFragmentation(buf, anchorLoff, uint64(psize))
	if err != nil {
		return KV{}, false, true, fmt.Errorf("flexdb: point lookup read at loff %d psize %d: %w", anchorLoff, psize, err)
	}
	if n != psize {
		return KV{}, false, true, fmt.Errorf("flexdb: point lookup short read at loff %d: got %d, want %d", anchorLoff, n, psize)
	}
	kv, found, err = slottedPageFind(buf, key)
	if err != nil {
		return KV{}, false, true, fmt.Errorf("flexdb: point lookup slotted page at loff %d psize %d: %w", anchorLoff, psize, err)
	}
	if anchor.loc.Load() == nil {
		db.queueLoc(anchor) // the next read of it needs no stripe
	}
	return kv, found, true, nil
}
