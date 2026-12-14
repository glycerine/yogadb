package yogadb

import (
	"slices"
	"strings"
)

// Deferred old-version accounting for the live-key counters.
//
// The counters (liveKeys/liveBigKeys/liveSmallKeys) need each write's
// old->new key-state transition. When the old version is in the memtable
// that is free. When it may be in FlexSpace, looking it up costs a page
// read (a pread on cache miss) on every write. Instead, the first write of
// a key to a memtable generation that may have a FlexSpace version counts
// the key as new (an optimistic ksNotExists -> new transition) and records
// the key here. The correction - subtracting the FlexSpace version's state
// when there is one - is applied when the memtable is flushed, by
// correctFlushGroupCountsLocked: the flush merges each memtable key into
// its FlexSpace page in key order anyway, so it sees the old version for
// free.
//
// Uniformity: every write that puts a key into the memtable for the first
// time either knows the key has no FlexSpace version (FlexSpace empty, key
// bloom says absent, or a lookup found nothing) and counts it exactly, or
// counts it optimistically via deferKeyState. No write counts relative to
// a FlexSpace version it looked up. So at flush, every memtable key that
// has a FlexSpace version was counted optimistically, and the flush
// subtracts the FlexSpace state for exactly those keys. Later writes to the
// same key find it in the memtable and adjust relative to the memtable
// version, which the optimistic accounting already reflects.
//
// Readers (Len, LenBigSmall, metrics) need exact counts between flushes:
// liveCounts resolves the recorded keys against the version below them
// (incrementally, in key order) and adds the correction without modifying
// the counters.
//
// With a frozen memtable (memtable_frozen.go) the same holds one layer at a
// time. A write counts against the active memtable only. The stored
// counters are therefore the sum, over the active memtable, the frozen
// memtable and FlexSpace, of each entry's state, less the FlexSpace entries
// a flush has already replaced. What a reader must subtract is, for each
// active key, the state of the entry below it (the frozen one if there is
// one, else FlexSpace's), and for each frozen key not yet installed, the
// state of its FlexSpace entry. Rotation and dropping the frozen memtable
// change neither the stored counters nor what is owed. (NEW_LOCKING.md
// section 8; formal/lean/NewLocking/Counters.lean.)
//
// Concurrency: keys are appended only under the exclusive topMutRW.
// Readers holding the shared lock may resolve (pendingMu serializes them);
// the counters change only under the exclusive lock. The list belongs to
// one memtable generation: memtable.clearData drops it (after the flush has
// applied the corrections; on rollback the saved counters are restored).

type keyCountDelta struct {
	live, big, small int64

	// Obsolete bytes for the auto-vacuum trigger (only with auto-vacuum
	// on), against each key's memtable version at resolve time.
	deletedBytes int64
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

// deferKeyState counts kv's key as new and records it for correction at
// flush. Caller holds topMutRW exclusively and has checked that the key was
// not in the memtable.
func (db *FlexDB) deferKeyState(kv KV) {
	db.adjustKeyCounters(ksNotExists, kvToState(kv))
	db.mt.pendingKS = append(db.mt.pendingKS, kv.Key)
	db.autoVacuumDeferred.Add(1)
}

// testHookPendingLookup, when set, is called with the number of keys each
// time deferred keys are looked up in FlexSpace outside the flush merge.
var testHookPendingLookup func(n int)

// lookupFlexSpaceSorted calls fn with the FlexSpace version of each key,
// visiting keys in ascending order (keys must be sorted) and loading each
// page once. Lookup errors count as absent (as the pre-deferral per-Put
// lookup did). Caller holds topMutRW (shared or exclusive).
func (db *FlexDB) lookupFlexSpaceSorted(keys []string, fn func(key string, old KV, found bool)) {
	if testHookPendingLookup != nil {
		testHookPendingLookup(len(keys))
	}
	if db.tree == nil || db.tree.root == nil || db.ff.Size() == 0 {
		for _, k := range keys {
			fn(k, KV{}, false)
		}
		return
	}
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
	for _, k := range keys {
		db.tree.treeNodeHandlerNextAnchor(&nh, k)
		anchor := nh.node.anchors[nh.idx]
		if anchor != curAnchor {
			release()
			curAnchor = anchor
			if anchor != nil && anchor.psize != 0 {
				curPart = db.cache.getPartition(anchor)
				fce, err := curPart.getEntry(anchor, uint64(anchor.loff+nh.shift), db)
				if err != nil {
					curPart.releaseEntry(fce)
				} else {
					curFce = fce
				}
			}
		}
		if curFce != nil {
			if j, ok := intervalCacheEntryFindKeyGE(curFce, k); ok {
				fn(k, curFce.kvs[j], true)
				continue
			}
		}
		fn(k, KV{}, false)
	}
	release()
}

// resolvePendingKeyStatesLocked folds the not-yet-resolved recorded keys of
// m into m.pendingDelta and m.pendingW. The version a key is resolved
// against is the one below m: the frozen memtable's when m is the active
// memtable and the frozen one has the key, otherwise FlexSpace's. Caller
// holds topMutRW (shared or exclusive) and m.pendingMu.
//
// A resolved state stays right until m is flushed. While m is active,
// FlexSpace changes under it only by installs of the frozen memtable, and
// an installed entry is the frozen entry m's key was resolved against.
func (db *FlexDB) resolvePendingKeyStatesLocked(m *memtable) {
	if m.pendingResolved == len(m.pendingKS) {
		return
	}
	var below *memtable
	if m == db.mt {
		below = db.frozen
	}
	type ref struct {
		key string
		i   int
	}
	unresolved := m.pendingKS[m.pendingResolved:]
	for len(m.pendingW) < len(m.pendingKS) {
		m.pendingW = append(m.pendingW, ksNotExists)
	}
	autoVacuum := db.cfg.AutoVacuumPct > 0
	apply := func(i int, old KV) {
		st := kvToState(old)
		m.pendingW[i] = st
		m.pendingDelta.remove(st)
		if autoVacuum {
			if cur, ok := m.get(m.pendingKS[i], false); ok {
				n, _ := autoVacuumObsoleteBytes(old, true, cur)
				m.pendingDelta.deletedBytes += n
			}
		}
	}
	refs := make([]ref, 0, len(unresolved))
	for k, key := range unresolved {
		i := m.pendingResolved + k
		if m.flushCorrectedAny && key <= m.flushCorrectedThrough {
			// Already installed, and its correction applied to the
			// counters: FlexSpace now holds m's own entry for it.
			continue
		}
		if below != nil {
			if old, ok := below.get(key, false); ok {
				apply(i, old)
				continue
			}
		}
		refs = append(refs, ref{key, i})
	}
	slices.SortFunc(refs, func(a, b ref) int { return strings.Compare(a.key, b.key) })
	keys := make([]string, len(refs))
	for k := range refs {
		keys[k] = refs[k].key
	}
	k := 0
	db.lookupFlexSpaceSorted(keys, func(key string, old KV, found bool) {
		if found {
			apply(refs[k].i, old)
		}
		k++
	})
	m.pendingResolved = len(m.pendingKS)
}

// pendingCorrection returns what must be added to the stored counters for
// m's recorded keys: minus the state of the version below each key whose
// correction a flush has not applied yet. Caller holds topMutRW (shared or
// exclusive).
func (db *FlexDB) pendingCorrection(m *memtable) (d keyCountDelta) {
	if m == nil || len(m.pendingKS) == 0 {
		return d
	}
	m.pendingMu.Lock()
	defer m.pendingMu.Unlock()
	db.resolvePendingKeyStatesLocked(m)
	if !m.flushCorrectedAny {
		return m.pendingDelta
	}
	// A flush of m is part way through: only the keys it has not reached
	// are still owed.
	for i, key := range m.pendingKS {
		if key > m.flushCorrectedThrough {
			d.remove(m.pendingW[i])
		}
	}
	return d
}

// liveCounts returns exact live-key counts. Caller holds topMutRW (shared
// or exclusive). The stored counters are not modified.
func (db *FlexDB) liveCounts() (live, big, small int64) {
	a := db.pendingCorrection(db.mt)
	f := db.pendingCorrection(db.frozen)
	return db.liveKeys.Load() + a.live + f.live, db.liveBigKeys.Load() + a.big + f.big, db.liveSmallKeys.Load() + a.small + f.small
}

func (db *FlexDB) liveCountsTotal() int64 {
	live, _, _ := db.liveCounts()
	return live
}

// correctFlushGroupCountsLocked applies the deferred corrections for one
// flush group (memtable KVs in key order, all under one anchor) before the
// group is written into FlexSpace: each key with a FlexSpace version is
// un-counted for that version, and the version is noted as obsolete for
// auto-vacuum. m is the memtable being flushed. Caller holds topMutRW
// exclusively.
func (db *FlexDB) correctFlushGroupCountsLocked(m *memtable, group []KV) {
	if len(m.pendingKS) == 0 || len(group) == 0 {
		return
	}
	if m.flushCorrectedAny && group[len(group)-1].Key <= m.flushCorrectedThrough {
		return // already applied by an earlier, failed attempt of this flush
	}
	var nh memSparseIndexTreeHandler
	db.tree.treeNodeHandlerNextAnchor(&nh, group[0].Key)
	anchor := nh.node.anchors[nh.idx]
	if anchor != nil && anchor.psize != 0 {
		partition := db.cache.getPartition(anchor)
		fce, err := partition.getEntry(anchor, uint64(anchor.loff+nh.shift), db)
		if err == nil {
			existing := fce.kvs[:fce.count]
			i, j := 0, 0
			for i < len(existing) && j < len(group) {
				switch {
				case existing[i].Key < group[j].Key:
					i++
				case existing[i].Key > group[j].Key:
					j++
				default:
					if !m.flushCorrectedAny || group[j].Key > m.flushCorrectedThrough {
						old := existing[i]
						db.adjustKeyCounters(kvToState(old), ksNotExists)
						db.noteAutoVacuumObsoleteKV(old, true, group[j])
					}
					i++
					j++
				}
			}
		}
		partition.releaseEntry(fce)
	}
	m.flushCorrectedThrough = group[len(group)-1].Key
	m.flushCorrectedAny = true
}

// foldPendingKeyStatesXLocked applies all deferred corrections now, by
// looking the recorded keys up in FlexSpace; then clears the list. For the
// flush paths that do not go through flushMemtableByAnchor (bulk reload
// merge). Caller holds topMutRW exclusively; FlexSpace must not yet contain
// this memtable's versions.
func (db *FlexDB) foldPendingKeyStatesXLocked() {
	m := db.mt
	if len(m.pendingKS) == 0 {
		return
	}
	m.pendingMu.Lock()
	defer m.pendingMu.Unlock()
	keys := slices.Clone(m.pendingKS)
	slices.Sort(keys)
	db.lookupFlexSpaceSorted(keys, func(key string, old KV, found bool) {
		if !found {
			return
		}
		db.adjustKeyCounters(kvToState(old), ksNotExists)
		if cur, ok := m.get(key, true); ok {
			db.noteAutoVacuumObsoleteKV(old, true, cur)
		}
	})
	m.resetPendingKeyStatesLocked()
}

// resetPendingKeyStatesLocked drops the list without applying it. Caller
// holds topMutRW exclusively.
func (m *memtable) resetPendingKeyStatesLocked() {
	clear(m.pendingKS)
	m.pendingKS = m.pendingKS[:0]
	m.pendingW = m.pendingW[:0]
	m.pendingResolved = 0
	m.pendingDelta = keyCountDelta{}
	m.flushCorrectedThrough = ""
	m.flushCorrectedAny = false
}
