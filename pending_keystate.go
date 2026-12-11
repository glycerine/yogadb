package yogadb

import "sort"

// Deferred old-version lookups for the live-key counters.
//
// The counters (liveKeys/liveBigKeys/liveSmallKeys) need each write's
// old->new key-state transition. When the old version is in the memtable
// that is free. When it may be in FlexSpace, looking it up costs a page
// read on every Put (a pread when the page is not cached), which dominated
// online Put latency. Instead the write counts the key as new (an
// optimistic ksNotExists -> new transition) and records it here. Later,
// keys are looked up in sorted order with one page load per page, and the
// counters are corrected: a live old version is subtracted.
//
// Validity: FlexSpace content only changes when the memtable is flushed,
// and flushMemtable folds the list first, so a deferred lookup sees exactly
// the old version the write replaced. Later writes to the same key find it
// in the memtable and adjust the counters relative to the memtable version,
// which the optimistic accounting already reflects.
//
// Concurrency: entries are appended only under the exclusive topMutRW.
// Readers holding the shared lock may resolve entries (pendingMu
// serializes them) and read the corrected counts, but never modify the
// counters; foldPendingKeyStatesXLocked (exclusive lock) applies the
// corrections, the auto-vacuum dead-byte accounting, and key-bloom
// additions, then clears the list. The list belongs to one memtable
// generation: memtable.clearData drops it (after a fold on flush paths; a
// rollback restores the counters it saved before the transaction).

type pendingKeyState struct {
	key   string
	first KV // the first memtable version's value pointer state (Value not kept)

	resolved bool
	oldFound bool
	oldKV    KV
}

type keyCountDelta struct {
	live, big, small int64
}

func (d *keyCountDelta) remove(st keyState) {
	switch st {
	case ksLiveSmall:
		d.small--
		d.live--
	case ksLiveBig:
		d.big--
		d.live--
	}
}

// deferKeyState counts kv's key as new and records it for a deferred
// old-version lookup. Caller holds topMutRW exclusively and has checked
// that the key was not in the memtable.
func (db *FlexDB) deferKeyState(kv KV) {
	db.adjustKeyCounters(ksNotExists, kvToState(kv))
	m := &db.mt
	m.pendingKS = append(m.pendingKS, pendingKeyState{
		key:   kv.Key,
		first: KV{Key: kv.Key, Vptr: kv.Vptr},
	})
}

// resolvePendingKeyStatesLocked looks up every unresolved entry's old
// version in FlexSpace, in key order, loading each page once. Caller holds
// topMutRW (shared or exclusive) and m.pendingMu.
func (db *FlexDB) resolvePendingKeyStatesLocked() {
	m := &db.mt
	if m.pendingResolved == len(m.pendingKS) {
		return
	}
	idx := make([]int, 0, len(m.pendingKS)-m.pendingResolved)
	for i := range m.pendingKS {
		if !m.pendingKS[i].resolved {
			idx = append(idx, i)
		}
	}
	sort.Slice(idx, func(a, b int) bool { return m.pendingKS[idx[a]].key < m.pendingKS[idx[b]].key })

	var nh memSparseIndexTreeHandler
	var curAnchor *dbAnchor
	var curPart *intervalCachePartition
	var curFce *intervalCacheEntry
	release := func() {
		if curFce != nil {
			curPart.releaseEntry(curFce)
			curFce = nil
		}
	}
	for _, i := range idx {
		e := &m.pendingKS[i]
		e.resolved = true
		m.pendingResolved++
		if db.tree == nil || db.tree.root == nil || db.ff.Size() == 0 {
			continue
		}
		db.tree.treeNodeHandlerNextAnchor(&nh, e.key)
		anchor := nh.node.anchors[nh.idx]
		if anchor != curAnchor {
			release()
			curAnchor = anchor
			if anchor == nil || anchor.psize == 0 {
				continue
			}
			curPart = db.cache.getPartition(anchor)
			fce, err := curPart.getEntry(anchor, uint64(anchor.loff+nh.shift), db)
			if err != nil {
				// As before deferral: an unreadable old version counts as absent.
				curPart.releaseEntry(fce)
				curAnchor = nil
				continue
			}
			curFce = fce
		}
		if curFce == nil {
			continue
		}
		if j, ok := intervalCacheEntryFindKeyGE(curFce, e.key); ok {
			e.oldFound = true
			e.oldKV = curFce.kvs[j]
			m.pendingDelta.remove(kvToState(e.oldKV))
		}
	}
	release()
}

// liveCounts returns exact live-key counts. Caller holds topMutRW (shared
// or exclusive). The stored counters are not modified.
func (db *FlexDB) liveCounts() (live, big, small int64) {
	m := &db.mt
	if len(m.pendingKS) == 0 {
		return db.liveKeys, db.liveBigKeys, db.liveSmallKeys
	}
	m.pendingMu.Lock()
	db.resolvePendingKeyStatesLocked()
	d := m.pendingDelta
	m.pendingMu.Unlock()
	return db.liveKeys + d.live, db.liveBigKeys + d.big, db.liveSmallKeys + d.small
}

// foldPendingKeyStatesXLocked resolves all deferred lookups and applies
// them to the counters, auto-vacuum accounting, and key bloom; then clears
// the list. Caller holds topMutRW exclusively. Must run before FlexSpace
// changes (flushMemtable calls it first).
func (db *FlexDB) foldPendingKeyStatesXLocked() {
	m := &db.mt
	if len(m.pendingKS) == 0 {
		return
	}
	m.pendingMu.Lock()
	db.resolvePendingKeyStatesLocked()
	for i := range m.pendingKS {
		e := &m.pendingKS[i]
		if e.oldFound {
			db.adjustKeyCounters(kvToState(e.oldKV), ksNotExists)
		} else {
			db.rememberNewKeyBloomLocked(e.key)
		}
		db.noteAutoVacuumObsoleteKV(e.oldKV, e.oldFound, e.first)
	}
	m.resetPendingKeyStatesLocked()
	m.pendingMu.Unlock()
}

// resetPendingKeyStatesLocked drops the list without applying it. Caller
// holds topMutRW exclusively (and pendingMu, or no reader can be active).
func (m *memtable) resetPendingKeyStatesLocked() {
	clear(m.pendingKS)
	m.pendingKS = m.pendingKS[:0]
	m.pendingResolved = 0
	m.pendingDelta = keyCountDelta{}
}

func (db *FlexDB) liveCountsTotal() int64 {
	live, _, _ := db.liveCounts()
	return live
}
