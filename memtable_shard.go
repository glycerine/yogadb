package yogadb

import (
	"math"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/cespare/xxhash/v2"
)

// A keyStable memtable is split into memShardCount sub-tables. A key belongs
// to the sub-table chosen by the top bits of its hash, so a point read or
// write touches one sub-table and takes only that sub-table's mutex. See
// NEW_LOCKING.md, sections 3 and 4.
//
// Ordered reads (seeks and scans) use one index over all the sub-tables,
// memtable.ord, built on demand. Slots in a keyStable are only ever
// appended, so the keys added since the last build are the slots at and
// after each sub-table's merged count: a build sorts those and merges them
// into the existing order. Replacing a key's value does not change the
// order.
//
// Locking. The x argument means, as elsewhere, that the caller has
// exclusive access to the whole memtable. Without it:
//   - a point read or write locks its sub-table's mutex;
//   - an ordered read needs that no writer is running, which every ordered
//     reader arranges before it starts. Ordered readers can run
//     concurrently with each other and with point reads; ordMu serializes
//     their rebuilds of the index.

const (
	memShardBits  = 6
	memShardCount = 1 << memShardBits
)

// memShard is one sub-table. Two mutexes: keyMu orders the sub-table's
// concurrent writers (the key lock, rule O1), and a writer holds it across
// its whole write, MEMWAL append and, for a Merge, VLOG fsync included.
// ks.mu guards the sub-table's structure, and a writer holds it only to
// change that, in memory; it is the only one of the two a point read takes.
type memShard struct {
	keyMu  sync.Mutex
	ks     keyStable
	merged int // slots [0, merged) are in memtable.ord
}

// memOrdEnt names one key in the ordered index. pfx is the key's first 8
// bytes (keyStablePrefix), so most comparisons do not touch the key.
type memOrdEnt struct {
	pfx  uint64
	sh   uint32
	slot uint32
}

func memShardOf(h uint64) int {
	return int(h >> (64 - memShardBits))
}

func (m *memtable) initShards() {
	m.shards = make([]*memShard, memShardCount)
	for i := range m.shards {
		m.shards[i] = &memShard{ks: makeKeyStable(64)}
	}
	m.ord = m.ord[:0]
	m.ordSorted = 0
	m.ordDirty.Store(false)
}

func (m *memtable) clearShards(x bool) {
	if !x {
		m.ordMu.Lock()
		defer m.ordMu.Unlock()
	}
	for _, sh := range m.shards {
		sh.ks.clear(x)
		sh.merged = 0
	}
	m.ord = m.ord[:0]
	m.ordSorted = 0
	m.ordDirty.Store(false)
}

func (m *memtable) shardsLen() (n int64) {
	for _, sh := range m.shards {
		n += int64(len(sh.ks.kvs))
	}
	return n
}

func (m *memtable) shardsPut(kv KV, x bool) (old KV, replaced bool, freed int) {
	h := xxhash.Sum64String(kv.Key)
	i := memShardOf(h)
	sh := m.shards[i]
	floor := m.floorHLC()
	old, replaced, freed = sh.ks.setHV(kv, h, x, floor)
	m.keptAbove(replaced, old, floor)
	if replaced || m.ordDirty.Load() {
		return old, replaced, freed
	}
	// A new key, and ord has every other key. A writer with exclusive
	// access (a Batch commit, most of all) adds a key that comes after
	// them all to the end of ord, so that a load of ascending keys leaves
	// nothing to put in order. No ordered reader runs meanwhile.
	slot := len(sh.ks.kvs) - 1
	if x && sh.merged == slot && (len(m.ord) == 0 || m.ordKey(m.ord[len(m.ord)-1]) < kv.Key) {
		m.ord = append(m.ord, memOrdEnt{pfx: keyStablePrefix(kv.Key), sh: uint32(i), slot: uint32(slot)})
		sh.merged = slot + 1
		return old, replaced, freed
	}
	m.ordDirty.Store(true)
	return old, replaced, freed
}

// memPutResult is what put returned for one entry of a batch.
type memPutResult struct {
	old      KV
	replaced bool
}

// memBatchParallelPuts is the smallest batch putBatchX splits among cores.
const memBatchParallelPuts = 1024

// putBatchX puts a batch of entries, as put(kv, true) for each in order
// would, and returns what each put returned. The caller has exclusive
// access, and the memtable has room for the batch. A large batch is put
// on several cores, each taking whole sub-tables: a key always goes to
// the same sub-table, so for each key its writes still happen in batch
// order. Adding ascending new keys to the end of the ordered index (see
// shardsPut) depends on the order of all the keys, so that is done after,
// in batch order, with the slots the keys got. The caller hands the
// results back with releaseBatchResults when it is done with them.
func (m *memtable) putBatchX(puts []KV) []memPutResult {
	n := len(puts)
	res := m.batchRes[:0]
	if cap(res) < n {
		res = make([]memPutResult, n)
	}
	res = res[:n]
	if m.kind != MemtableKeyStable || n < memBatchParallelPuts {
		for i, kv := range puts {
			res[i].old, res[i].replaced = m.put(kv, true)
		}
		return res
	}
	hs := m.batchHashes[:0]
	if cap(hs) < n {
		hs = make([]uint64, n)
	}
	hs = hs[:n]
	slots := m.batchSlots[:0]
	if cap(slots) < n {
		slots = make([]uint32, n)
	}
	slots = slots[:n]
	for i := range puts {
		hs[i] = xxhash.Sum64String(puts[i].Key)
	}

	floor := m.floorHLC()
	workers := min(runtime.GOMAXPROCS(0), 8, memShardCount)
	var size atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			var d int64
			for i := range puts {
				shi := memShardOf(hs[i])
				if shi%workers != w {
					continue
				}
				ks := &m.shards[shi].ks
				old, replaced, freed := ks.setHV(puts[i], hs[i], true, floor)
				res[i] = memPutResult{old: old, replaced: replaced}
				m.keptAbove(replaced, old, floor)
				slots[i] = uint32(len(ks.kvs) - 1)
				// The replaced version is kept (keyStable.olds).
				d += int64(kvSizeApprox(&puts[i]) - freed)
			}
			size.Add(d)
		}(w)
	}
	wg.Wait()
	if m.size.Add(size.Load()) <= 0 {
		panicf("bad: memtable with some content should have size(%v) > 0", m.size.Load())
	}

	// The ordered index, as shardsPut would have kept it, key by key.
	for i := range puts {
		if res[i].replaced {
			continue
		}
		if m.ordDirty.Load() {
			break
		}
		shi := memShardOf(hs[i])
		sh := m.shards[shi]
		key := puts[i].Key
		if sh.merged == int(slots[i]) && (len(m.ord) == 0 || m.ordKey(m.ord[len(m.ord)-1]) < key) {
			m.ord = append(m.ord, memOrdEnt{pfx: keyStablePrefix(key), sh: uint32(shi), slot: slots[i]})
			sh.merged = int(slots[i]) + 1
			continue
		}
		m.ordDirty.Store(true)
	}
	m.batchHashes, m.batchSlots = hs, slots
	return res
}

// releaseBatchResults keeps res for the next batch, cleared of the old KVs
// it holds, unless it is very large.
func (m *memtable) releaseBatchResults(res []memPutResult) {
	clear(res)
	if cap(res) > 1<<16 {
		m.batchRes = nil
		return
	}
	m.batchRes = res[:0]
}

func (m *memtable) shardsGet(key string, x bool) (KV, bool) {
	h := xxhash.Sum64String(key)
	// Nobody writes an immutable memtable, so its readers need no lock.
	return m.shards[memShardOf(h)].ks.getH(key, h, x || m.immutable)
}

func (m *memtable) ordKey(e memOrdEnt) string {
	return m.shards[e.sh].ks.kvs[e.slot].Key
}

func (m *memtable) ordKV(e memOrdEnt) KV {
	return m.shards[e.sh].ks.kvs[e.slot]
}

func (m *memtable) ordLess(a, b memOrdEnt) bool {
	if a.pfx != b.pfx {
		return a.pfx < b.pfx
	}
	return m.ordKey(a) < m.ordKey(b)
}

// memOrdKeepScratch is the most HLCs of scratch that a memtable keeps for
// its next ensureOrdered. A load of millions of keys is put in order once;
// the scratch for it is not worth holding on to.
const memOrdKeepScratch = 1 << 16

// memOrdFill is how many HLCs of a sub-table ensureOrdered copies to its
// scratch at a time: enough that the copy reads the sub-table in a run,
// and few enough that the keys copied are still in the cache when the
// merge emits them.
const memOrdFill = 32

// ensureOrdered brings m.ord up to date. The caller has excluded writers.
func (m *memtable) ensureOrdered(x bool) {
	if !m.ordDirty.Load() {
		return
	}
	if !x {
		m.ordMu.Lock()
		defer m.ordMu.Unlock()
		if !m.ordDirty.Load() {
			return
		}
	}
	// Put the new keys in the order they arrived. A sub-table's slots are
	// in arrival order, and every write has an HLC, so a merge of the
	// sub-tables by HLC is the arrival order, and costs integer
	// comparisons only. Keys that arrived in ascending order are then
	// already in key order, which costs one more comparison each to see,
	// as when the memtable was one table. The keys of one Batch share an
	// HLC, so among equal HLCs the merge goes by key: a Batch of ascending
	// keys comes out in order too.
	//
	// The merge reads no key until it emits it, so it reads the keys in
	// the order they arrived, which is the order a loader allocated them
	// in. The HLCs of sub-table i's new keys are copied to
	// hlcs[pos[i]:hi[i]], some at a time (fill): pos[i] is the next key to
	// merge, got[i] the end of the HLCs copied, and next[i] the HLC at
	// pos[i].
	const n = memShardCount
	const none = HLC(math.MaxInt64)
	var slotOf, pos, got, hi [n]int
	var next [n]HLC
	total := 0
	for i, sh := range m.shards {
		slotOf[i] = sh.merged - total // slot = index in hlcs + slotOf[i]
		pos[i], got[i] = total, total
		total += len(sh.ks.kvs) - sh.merged
		hi[i] = total
		sh.merged = len(sh.ks.kvs)
	}
	hlcs := m.ordHLCs
	if cap(hlcs) < total {
		hlcs = make([]HLC, total)
	}
	hlcs = hlcs[:total]
	load := func(i int) {
		if pos[i] == hi[i] {
			next[i] = none
			return
		}
		if pos[i] == got[i] {
			end := min(hi[i], got[i]+memOrdFill)
			kvs := m.shards[i].ks.kvs[got[i]+slotOf[i] : end+slotOf[i]]
			for j := range kvs {
				hlcs[got[i]+j] = kvs[j].Hlc
			}
			got[i] = end
		}
		next[i] = hlcs[pos[i]]
	}
	ent := func(i, at int) memOrdEnt {
		slot := at + slotOf[i]
		return memOrdEnt{pfx: keyStablePrefix(m.shards[i].ks.kvs[slot].Key), sh: uint32(i), slot: uint32(slot)}
	}
	// tree[1] is the sub-table whose next key arrived first: node k holds
	// the earlier of its children 2k and 2k+1, and leaf n+i is sub-table i.
	var tree [2 * n]int32
	// Which sub-table goes first is as good as random, so the common case
	// is written for the compiler to make a conditional move of, not a
	// branch.
	earlier := func(a, b int32) int32 {
		na, nb := next[a], next[b]
		w := a
		if nb < na {
			w = b
		}
		if nb == na && na != none && m.ordLess(ent(int(b), pos[b]), ent(int(a), pos[a])) {
			w = b
		}
		return w
	}
	for i := 0; i < n; i++ {
		load(i)
		tree[n+i] = int32(i)
	}
	for k := n - 1; k >= 1; k-- {
		tree[k] = earlier(tree[2*k], tree[2*k+1])
	}
	tail := m.ordTail[:0]
	if cap(tail) < total {
		tail = make([]memOrdEnt, 0, total)
	}
	disorder := 0
	for len(tail) < total {
		w := int(tree[1])
		e := ent(w, pos[w])
		if len(tail) > 0 && !m.ordLess(tail[len(tail)-1], e) {
			// Keys that did not arrive in order have to be sorted. When
			// only a few are out of place the arrival order is still
			// the best input for the sort. When many are, it is no use,
			// and the merge stops.
			disorder++
			if disorder > 16 && disorder*8 > len(tail) {
				break
			}
		}
		tail = append(tail, e)
		pos[w]++
		load(w)
		for k := (n + w) / 2; k >= 1; k /= 2 {
			tree[k] = earlier(tree[2*k], tree[2*k+1])
		}
	}
	if disorder > 0 {
		for i := 0; i < n; i++ {
			for at := pos[i]; at < hi[i]; at++ {
				tail = append(tail, ent(i, at))
			}
		}
		m.ordSorted += len(tail)
		slices.SortFunc(tail, func(a, b memOrdEnt) int {
			if a.pfx != b.pfx {
				if a.pfx < b.pfx {
					return -1
				}
				return 1
			}
			return strings.Compare(m.ordKey(a), m.ordKey(b))
		})
	}
	if cap(hlcs) > memOrdKeepScratch {
		hlcs = nil
	}
	m.ordHLCs = hlcs[:0]

	head := m.ord
	switch {
	case len(tail) == 0:
	case len(head) == 0:
		m.ord, tail = tail, head
	case m.ordLess(head[len(head)-1], tail[0]):
		m.ord = append(head, tail...)
	default:
		// Merge the sorted new keys into the sorted old ones. Keys are
		// distinct.
		out := m.ordMerge[:0]
		if cap(out) < len(head)+len(tail) {
			out = make([]memOrdEnt, 0, (len(head)+len(tail))*5/4)
		}
		i, j := 0, 0
		for i < len(head) && j < len(tail) {
			if m.ordLess(head[i], tail[j]) {
				out = append(out, head[i])
				i++
			} else {
				out = append(out, tail[j])
				j++
			}
		}
		out = append(out, head[i:]...)
		out = append(out, tail[j:]...)
		m.ord, m.ordMerge = out, head[:0]
	}
	m.ordTail = tail[:0]
	m.ordDirty.Store(false)
}

// ordSearch returns the index of the first key >= target, and whether that
// key equals target. m.ord must be up to date.
func (m *memtable) ordSearch(target string) (w int, found bool) {
	tp := keyStablePrefix(target)
	ord := m.ord
	w = sort.Search(len(ord), func(i int) bool {
		e := ord[i]
		if e.pfx != tp {
			return e.pfx > tp
		}
		return m.ordKey(e) >= target
	})
	found = w < len(ord) && m.ordKey(ord[w]) == target
	return w, found
}

func (m *memtable) shardsSeekGE(target string, strict bool, x bool) (KV, bool) {
	m.ensureOrdered(x)
	w, found := m.ordSearch(target)
	if strict && found {
		w++
	}
	if w >= len(m.ord) {
		return KV{}, false
	}
	return m.ordKV(m.ord[w]), true
}

func (m *memtable) shardsSeekLE(target string, strict bool, x bool) (KV, bool) {
	m.ensureOrdered(x)
	if len(m.ord) == 0 {
		return KV{}, false
	}
	if target == "" {
		return m.ordKV(m.ord[len(m.ord)-1]), true
	}
	w, found := m.ordSearch(target)
	if !found || strict {
		w--
	}
	if w < 0 {
		return KV{}, false
	}
	return m.ordKV(m.ord[w]), true
}

// shardsAscend calls fn for every key >= start, in ascending order, until
// fn returns false. fn must not add keys to the memtable.
func (m *memtable) shardsAscend(start string, x bool, fn func(KV) bool) {
	m.ensureOrdered(x)
	w := 0
	if start != "" {
		w, _ = m.ordSearch(start)
	}
	for ; w < len(m.ord); w++ {
		if !fn(m.ordKV(m.ord[w])) {
			return
		}
	}
}

// shardsReverse calls fn for every key, in descending order, until fn
// returns false.
func (m *memtable) shardsReverse(x bool, fn func(KV) bool) {
	m.ensureOrdered(x)
	for w := len(m.ord) - 1; w >= 0; w-- {
		if !fn(m.ordKV(m.ord[w])) {
			return
		}
	}
}
