package yogadb

import (
	"github.com/tidwall/btree"
)

// A View's iterator reads the lower layer with no lock (MVCC.md, section
// 8.1): its cursor (flexCursor with lf set) finds intervals in the
// published reader index and reads their rows from interval views, or
// from their pages on disk (lowerMiss's check), and moves from one
// interval to the next by key: past the last key it read, in the reader
// index published then. Only an interval neither cached nor located is
// loaded under a read stripe.

// next returns the anchor after the one keyed key.
func (ri *readerIndex) next(key string) *dbAnchor {
	var a *dbAnchor
	ri.ix.Ascend(ridxItem{key: key}, func(it ridxItem) bool {
		if it.key == key {
			return true
		}
		a = it.a
		return false
	})
	return a
}

// prev returns the anchor before the one keyed key.
func (ri *readerIndex) prev(key string) *dbAnchor {
	var a *dbAnchor
	ri.ix.Descend(ridxItem{key: key}, func(it ridxItem) bool {
		if it.key == key {
			return true
		}
		a = it.a
		return false
	})
	return a
}

// lfRows returns anchor a's rows: its interval view, its page read from
// disk, or, if neither can be had, its interval loaded into the cache
// under a read stripe. ok is false if a is not in the sparse index the
// stripe finds (a new reader index is published).
func (db *FlexDB) lfRows(a *dbAnchor) (rows []KV, ok bool, err error) {
	if db.testHookLfRows != nil {
		db.testHookLfRows()
	}
	// Not a.psize: a writer sets it with no atomic.
	if fce := a.loadFce(); fce != nil && !fce.loading.Load() {
		if vp := fce.rows.Load(); vp != nil {
			return *vp, true, nil
		}
	}
	if rows, ok := db.lfPage(a); ok {
		return rows, true, nil
	}
	db.stripeReads.Add(1)
	L := &db.topMutRW
	s := L.lockRead()
	defer L.unlockRead(s)
	var nh memSparseIndexTreeHandler
	db.tree.findAnchorPos(a.key, &nh)
	if nh.node == nil || nh.node.anchors[nh.idx] != a {
		return nil, false, nil
	}
	if a.psize == 0 {
		return nil, true, nil
	}
	p := db.cache.getPartition(a)
	fce, err := p.getEntry(a, uint64(a.loff+nh.shift), db)
	if err != nil {
		p.releaseEntry(fce)
		return nil, false, err
	}
	rows = fce.kvs[:fce.count:fce.count]
	p.releaseEntry(fce)
	return rows, true, nil
}

// lfPage reads anchor a's page from its published location, as lowerMiss
// does, and decodes it.
func (db *FlexDB) lfPage(a *dbAnchor) ([]KV, bool) {
	ff := db.ff
	s1 := a.seq.Load()
	g1 := ff.gcGen.Load()
	loc := a.loc.Load()
	if loc == nil || loc.seq != s1 || loc.gcgen != g1 {
		return nil, false
	}
	buf := make([]byte, loc.psize)
	b := buf
	for _, e := range loc.ext {
		if _, err := ff.fdKV128blocks.ReadAt(b[:e.Len], int64(e.Poff)); err != nil {
			return nil, false
		}
		b = b[e.Len:]
	}
	if a.seq.Load() != s1 || ff.gcGen.Load() != g1 {
		return nil, false
	}
	kvs, err := decodeIntervalPage(buf, loc.unsorted)
	if err != nil {
		return nil, false
	}
	if p := db.cache.getPartition(a); !p.wouldEvictToAdmit(loc.psize) {
		p.installRead(a, kvs, s1)
	}
	return kvs, true
}

func (fc *flexCursor) lfSet(a *dbAnchor, rows []KV, idx int) {
	fc.anchor = a
	fc.rows = rows
	fc.kvIdx = idx
	fc.positioned = true
}

// lfIter returns the cursor's iterator over ri, made anew if it was over
// another reader index. The cursor keeps it at its interval's anchor, so
// that the next interval is one step away, not a search.
func (fc *flexCursor) lfIter(ri *readerIndex) *btree.IterG[ridxItem] {
	if fc.ritOf != ri {
		fc.rit = ri.ix.Iter()
		fc.ritOf = ri
	}
	return &fc.rit
}

// lfFloor puts it at the anchor at or below target (the last, for "").
func lfFloor(it *btree.IterG[ridxItem], target string) bool {
	if target == "" {
		return it.Last()
	}
	if !it.Seek(ridxItem{key: target}) {
		return it.Last()
	}
	if it.Item().key > target {
		return it.Prev()
	}
	return true
}

// lfSeekGE is flexCursorSeekGE with no lock.
func (db *FlexDB) lfSeekGE(fc *flexCursor, target string, strict bool) error {
	fc.release()
	fc.positioned = false
restart:
	ri := db.ridxPub.Load()
	if ri == nil {
		return nil
	}
	it := fc.lfIter(ri)
	// The anchor at or below target ("" is below every key: the first).
	var ok bool
	if target == "" {
		ok = it.First()
	} else {
		ok = lfFloor(it, target)
	}
	for ; ok; ok = it.Next() {
		a := it.Item().a
		rows, found, err := db.lfRows(a)
		if err != nil {
			return err
		}
		if !found || db.ridxPub.Load() != ri {
			goto restart
		}
		idx := lfSearchGE(rows, target)
		if strict && idx < len(rows) && rows[idx].Key == target {
			idx++
		}
		if idx < len(rows) {
			fc.lfSet(a, rows, idx)
			return nil
		}
	}
	return nil
}

// lfSeekLE is flexCursorSeekLE with no lock.
func (db *FlexDB) lfSeekLE(fc *flexCursor, target string, strict bool) error {
	fc.release()
	fc.positioned = false
restart:
	ri := db.ridxPub.Load()
	if ri == nil {
		return nil
	}
	it := fc.lfIter(ri)
	// target "" is the end: the last row.
	for ok := lfFloor(it, target); ok; ok = it.Prev() {
		a := it.Item().a
		rows, found, err := db.lfRows(a)
		if err != nil {
			return err
		}
		if !found || db.ridxPub.Load() != ri {
			goto restart
		}
		// The last row at or below target (below, if strict).
		idx := len(rows) - 1
		if target != "" {
			idx = lfSearchGT(rows, target) - 1
		}
		if strict && idx >= 0 && rows[idx].Key == target {
			idx--
		}
		if idx >= 0 {
			fc.lfSet(a, rows, idx)
			return nil
		}
	}
	return nil
}

// lfStep moves to the interval after (dir > 0) or before the current one:
// one step of the cursor's iterator, if the reader index it is over is
// still the one published and it is at the current anchor. An interval
// read while a new index was published is read again by key, as is any
// step the iterator cannot take.
func (db *FlexDB) lfStep(fc *flexCursor, dir int) error {
	if len(fc.rows) == 0 {
		fc.release()
		fc.positioned = false
		return nil
	}
	ri := db.ridxPub.Load()
	it := &fc.rit
	if ri != nil && fc.ritOf == ri && fc.anchor != nil && it.Item().a == fc.anchor {
		for {
			var ok bool
			if dir > 0 {
				ok = it.Next()
			} else {
				ok = it.Prev()
			}
			if !ok {
				fc.release()
				fc.positioned = false
				return nil
			}
			a := it.Item().a
			rows, found, err := db.lfRows(a)
			if err != nil {
				return err
			}
			if !found || db.ridxPub.Load() != ri {
				break
			}
			if len(rows) == 0 {
				continue
			}
			if dir > 0 {
				fc.lfSet(a, rows, 0)
			} else {
				fc.lfSet(a, rows, len(rows)-1)
			}
			return nil
		}
	}
	if dir > 0 {
		return db.lfSeekGE(fc, fc.rows[len(fc.rows)-1].Key, true)
	}
	return db.lfSeekLE(fc, fc.rows[0].Key, true)
}

// lfSearchGE returns the index of the first row with key >= target.
func lfSearchGE(rows []KV, target string) int {
	lo, hi := 0, len(rows)
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		if rows[m].Key < target {
			lo = m + 1
		} else {
			hi = m
		}
	}
	return lo
}

// lfSearchGT returns the index of the first row with key > target.
func lfSearchGT(rows []KV, target string) int {
	lo, hi := 0, len(rows)
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		if rows[m].Key <= target {
			lo = m + 1
		} else {
			hi = m
		}
	}
	return lo
}

// lfNextInterval moves past the current interval's last row.
func (db *FlexDB) lfNextInterval(fc *flexCursor) error { return db.lfStep(fc, 1) }

// lfPrevInterval moves before the current interval's first row.
func (db *FlexDB) lfPrevInterval(fc *flexCursor) error { return db.lfStep(fc, -1) }
