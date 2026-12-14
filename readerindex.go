package yogadb

import (
	"fmt"
	"sort"
	"sync/atomic"
)

// The reader index (MVCC.md, section 8.1): the sparse index's anchors by
// key, for readers that hold no lock. The sparse index tree is changed in
// place, so a lock-free reader cannot walk it; it walks a published copy
// of this persistent B-tree (ridxtree.go) instead, finds the anchor at or below its key,
// and reads the anchor's published interval view.
//
// The writer (who holds the read sweep, or every lock) keeps the tree's
// own copy up to date as anchors are inserted (anchors are never
// removed), and publishes a copy (IsoCopy) as the sweep ends. Writing the
// writer's copy copies first each node it shares with a published one, so
// a published copy's nodes are never written again.

type ridxItem struct {
	key string
	a   *dbAnchor
}

// readerIndex is a published copy, with the sparse index tree it is of.
type readerIndex struct {
	t  *memSparseIndexTree
	ix *ridxTree
}

func newRidx() *ridxTree { return newRidxTree() }

// ridxAdd records a new anchor in the writer's copy.
func (t *memSparseIndexTree) ridxAdd(a *dbAnchor) {
	if t.ridx == nil {
		t.ridx = newRidx()
	}
	t.ridx.Set(ridxItem{key: a.key, a: a})
	t.ridxDirty = true
}

// publishLower publishes the reader index of db.tree, if it changed or
// db.tree was replaced since the last publish.
func (db *FlexDB) publishLower() {
	t := db.tree
	if t == nil {
		return
	}
	if db.ff != nil && db.ff.gcGen.Load() != db.locGCGen {
		// A GC moved pages: every published location is stale, and a
		// reader that finds one falls back to a stripe. Locate them
		// again; nothing else would until each is evicted once more.
		db.locGCGen = db.ff.gcGen.Load()
		for n := t.leafHead; n != nil; n = n.next {
			for _, a := range n.anchors[:n.count] {
				if a.loc.Load() != nil && a.loadFce() == nil {
					db.queueLoc(a)
				}
			}
		}
	}
	db.publishLocs()
	if p := db.ridxPub.Load(); p != nil && p.t == t && !t.ridxDirty {
		return
	}
	if t.ridx == nil {
		t.ridxRebuild()
	}
	t.ridxDirty = false
	if db.testHookPublishLower != nil {
		db.testHookPublishLower(0)
	}
	db.ridxPub.Store(&readerIndex{t: t, ix: t.ridx.IsoCopy()})
	for i, fce := range db.heldViews {
		fce.held = false
		fce.publish()
		db.heldViews[i] = nil
	}
	db.heldViews = db.heldViews[:0]
	if db.testHookPublishLower != nil {
		db.testHookPublishLower(1)
	}
}

// lowerPublished reports that the lower layer is as last published. For
// a caller that excludes its writer.
func (db *FlexDB) lowerPublished() bool {
	ri := db.ridxPub.Load()
	return ri != nil && ri.t == db.tree && !db.tree.ridxDirty && len(db.heldViews) == 0
}

// holdView keeps fce's view as it is until the next publishLower: fce's
// rows moved, in part, to a new anchor that only a reader index published
// after it holds.
func (db *FlexDB) holdView(fce *intervalCacheEntry) {
	if !fce.held {
		fce.held = true
		db.heldViews = append(db.heldViews, fce)
	}
}

// lowerHit is a point read of the lower layer with no lock, for a key
// whose interval is in the cache: the anchor at or below key in the
// reader index, and that anchor's interval view. A reader index published
// while it reads makes it read again: a view may lose rows only after the
// index that sends their keys to another anchor is published (holdView).
// handled is false if the interval is not in the cache.
func (db *FlexDB) lowerHit(key string) (kv KV, ok, handled bool) {
	ri := db.ridxPub.Load()
	for ri != nil {
		a := ri.floor(key)
		if a == nil {
			return KV{}, false, false
		}
		if db.testHookLowerHit != nil {
			db.testHookLowerHit()
		}
		fce := a.loadFce()
		if fce == nil || fce.loading.Load() {
			return KV{}, false, false
		}
		rows, published := fce.view()
		if !published {
			return KV{}, false, false
		}
		idx, eq := intervalViewFindKeyGE(rows, key)
		if eq {
			kv = rows[idx]
		}
		if now := db.ridxPub.Load(); now != ri {
			ri = now
			continue
		}
		if atomic.LoadInt32(&fce.access) < intervalCacheEntryChance {
			atomic.StoreInt32(&fce.access, intervalCacheEntryChance)
		}
		return kv, eq, true
	}
	return KV{}, false, false
}

// ridxRebuild builds the writer's copy from the tree's leaves.
func (t *memSparseIndexTree) ridxRebuild() {
	t.ridx = newRidx()
	for n := t.leafHead; n != nil; n = n.next {
		for i := 0; i < n.count; i++ {
			a := n.anchors[i]
			t.ridx.Set(ridxItem{key: a.key, a: a})
		}
	}
	t.ridxDirty = true
}

// floor returns the anchor with the greatest key at or below key.
func (ri *readerIndex) floor(key string) *dbAnchor {
	return ri.ix.floor(key)
}

// queueLoc queues an anchor whose cache entry was evicted, for
// publishLocs. The eviction may come in the middle of a writer's
// operation, when the anchor's offsets are not yet what they will be.
func (db *FlexDB) queueLoc(a *dbAnchor) {
	if !a.queued.CompareAndSwap(false, true) {
		return
	}
	db.locMu.Lock()
	db.locQ = append(db.locQ, a)
	db.locMu.Unlock()
}

// publishLocs publishes where the queued anchors' pages are on disk, for
// those still with no cache entry. Its caller is the lower layer's
// writer, between operations (publishLower).
func (db *FlexDB) publishLocs() {
	db.locMu.Lock()
	q := db.locQ
	db.locQ = nil
	db.locMu.Unlock()
	if len(q) == 0 || db.ff == nil || db.tree == nil {
		return
	}
	ff := db.ff
	bm := ff.bm
	for _, a := range q {
		a.queued.Store(false)
		if a.loadFce() != nil || a.psize == 0 {
			continue
		}
		var nh memSparseIndexTreeHandler
		db.tree.findAnchorPos(a.key, &nh)
		if nh.node.anchors[nh.idx] != a {
			continue // not in this tree
		}
		loff := uint64(a.loff + nh.shift)
		qr := ff.tree.Query(loff, uint64(a.psize))
		if qr == nil {
			continue
		}
		ok := true
		ext := make([]Offlen, 0, qr.Count)
		for i := uint64(0); i < qr.Count; i++ {
			e := qr.V[i]
			if e.Poff&FLEXTREE_HOLE != 0 {
				ok = false
				break
			}
			// Not on disk yet: in the write buffer past what was
			// written out, or in a pending block not yet written.
			b := e.Poff >> FLEXSPACE_BLOCK_BITS
			end := (e.Poff & (FLEXSPACE_BLOCK_SIZE - 1)) + e.Len
			if (b == bm.blkid && end > bm.flushedOff) ||
				(bm.pend.buf != nil && b == bm.pend.blkid && !bm.pend.written) {
				ok = false
				break
			}
			ext = append(ext, e)
		}
		if !ok {
			continue
		}
		p := db.cache.getPartition(a)
		p.mu.Lock()
		if a.loadFce() == nil {
			a.loc.Store(&anchorLoc{ext: ext, psize: a.psize, unsorted: a.unsorted,
				seq: a.seq.Load(), gcgen: ff.gcGen.Load()})
		}
		p.mu.Unlock()
	}
}

// lowerMiss is a point read of the lower layer with no lock, for a key
// whose interval is not cached: it reads the page from where its anchor's
// published location says, and keeps what it read only if no cache entry
// was installed for the anchor (seq), no GC started (gcgen), and no new
// reader index was published, meanwhile (Seq.lean). handled is false if
// it could not tell.
func (db *FlexDB) lowerMiss(key string) (kv KV, ok, handled bool) {
	ri := db.ridxPub.Load()
	if ri == nil {
		return
	}
	a := ri.floor(key)
	if a == nil {
		return
	}
	ff := db.ff
	s1 := a.seq.Load()
	g1 := ff.gcGen.Load()
	loc := a.loc.Load()
	if loc == nil || loc.seq != s1 || loc.gcgen != g1 {
		return
	}
	// While the cache has room, the interval read is cached (installRead).
	p := db.cache.getPartition(a)
	install := !p.wouldEvictToAdmit(loc.psize)
	if db.testHookLowerMiss != nil {
		db.testHookLowerMiss()
	}
	var buf []byte
	if install {
		buf = make([]byte, loc.psize) // the cached rows alias it
	} else if loc.psize <= slottedPageMaxSize {
		pooled := pointLookupPagePool.Get().(*[]byte)
		defer pointLookupPagePool.Put(pooled)
		buf = (*pooled)[:loc.psize]
	} else {
		buf = make([]byte, loc.psize)
	}
	b := buf
	for _, e := range loc.ext {
		if _, err := ff.fdKV128blocks.ReadAt(b[:e.Len], int64(e.Poff)); err != nil {
			return
		}
		b = b[e.Len:]
	}
	if a.seq.Load() != s1 || ff.gcGen.Load() != g1 || db.ridxPub.Load() != ri {
		return
	}
	if install {
		kvs, err := decodeIntervalPage(buf, loc.unsorted)
		if err != nil {
			return
		}
		if db.testHookInstallRead != nil {
			db.testHookInstallRead()
		}
		p.installRead(a, kvs, s1, loc)
		idx, eq := intervalViewFindKeyGE(kvs, key)
		if eq {
			kv = kvs[idx]
		}
		return kv, eq, true
	}
	if loc.unsorted == 0 {
		// The one KV, its value copied out of buf.
		kv, ok, err := slottedPageFind(buf, key)
		if err != nil {
			return KV{}, false, false
		}
		return kv, ok, true
	}
	kvs, err := decodeIntervalPage(buf, loc.unsorted)
	if err != nil {
		return
	}
	idx, eq := intervalViewFindKeyGE(kvs, key)
	if eq {
		kv = kvs[idx]
		kv.Value = append([]byte(nil), kv.Value...)
	}
	return kv, eq, true
}

// decodeIntervalPage decodes an interval's page: a slotted page, sorted
// and deduplicated if it has unsorted appends.
func decodeIntervalPage(src []byte, unsorted uint8) ([]KV, error) {
	var kvs []KV
	if slottedPageIsSlotted(src) {
		d, consumed, err := slottedPageDecode(src)
		if err != nil {
			return nil, err
		}
		kvs = d
		src = src[consumed:]
	}
	if len(src) > 0 {
		return nil, fmt.Errorf("flexdb: interval page has %d trailing bytes", len(src))
	}
	if unsorted > 0 {
		sort.SliceStable(kvs, func(i, j int) bool { return kvLess(kvs[i], kvs[j]) })
		kvs, _ = intervalCacheDedup(kvs)
	}
	return kvs, nil
}
