package yogadb

import (
	"sync/atomic"

	"github.com/tidwall/btree"
)

// The reader index (MVCC.md, section 8.1): the sparse index's anchors by
// key, for readers that hold no lock. The sparse index tree is changed in
// place, so a lock-free reader cannot walk it; it walks a published copy
// of this persistent B-tree instead, finds the anchor at or below its key,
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

func ridxLess(x, y ridxItem) bool { return x.key < y.key }

// readerIndex is a published copy, with the sparse index tree it is of.
type readerIndex struct {
	t  *memSparseIndexTree
	ix *btree.BTreeG[ridxItem]
}

func newRidx() *btree.BTreeG[ridxItem] {
	return btree.NewBTreeGOptions(ridxLess, btree.Options{Degree: 16, NoLocks: true})
}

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
		vp := fce.rows.Load()
		if vp == nil {
			return KV{}, false, false
		}
		rows := *vp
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
	var a *dbAnchor
	ri.ix.Descend(ridxItem{key: key}, func(it ridxItem) bool {
		a = it.a
		return false
	})
	return a
}
