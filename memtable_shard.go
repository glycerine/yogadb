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
//   - an ordered reader brings ord up to date under ordMu (ensureOrdered)
//     and keeps the slice it got: writers may run meanwhile (MVCC.md,
//     step 3b). An entry carries its key, copied under the sub-table's
//     mutex, and an array of entries, once published in ord, is never
//     written inside the published length again, so a reader's slice
//     does not change under it. The reader reads each key's version
//     under the key's sub-table mutex.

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
	memOrdKey
	memOrdHint
}

// memOrdKey is the part of an entry that ensureOrdered sorts: 32 bytes,
// where the whole entry would be 40 and make the sort slower.
type memOrdKey struct {
	pfx  uint64
	sh   uint32
	slot uint32
	key  string
}

// memOrdHint: hd is the slot's head when the entry was made, and hovw its
// sub-table's ovw then, read before hd: while ovw is still hovw, hd is
// the head. hovw keeps ovw's low 32 bits, and is compared with all 64,
// so a sub-table past 2^32 changes uses no hints, rather than wrapping.
// hd 0 is no hint.
type memOrdHint struct {
	hd   int32
	hovw uint32
}

// ordHint reads slot's hint in ks: ovw first, then the head.
func ordHint(ks *keyStable, slot int) memOrdHint {
	o := uint32(ks.ovw.Load())
	return memOrdHint{hovw: o, hd: ks.headOf(slot)}
}

func memShardOf(h uint64) int {
	return int(h >> (64 - memShardBits))
}

func (m *memtable) initShards() {
	m.shards = make([]*memShard, memShardCount)
	for i := range m.shards {
		m.shards[i] = &memShard{ks: makeKeyStable(64)}
		m.shards[i].ks.mv = m.mv
	}
	m.ord = nil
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
	m.ord = nil // a reader may still have the old array
	m.ordSorted = 0
	m.ordDirty.Store(false)
}

// slotCap is the number of slots m's sub-tables have room for without
// growing.
func (m *memtable) slotCap() (n int) {
	for _, sh := range m.shards {
		for c := range sh.ks.slotDir {
			n += ksChunkSize(c)
		}
	}
	return n
}

func (m *memtable) shardsLen() (n int64) {
	for _, sh := range m.shards {
		n += int64(sh.ks.nslots)
	}
	return n
}

func (m *memtable) shardsPut(kv KV, x bool) (old KV, replaced bool, freed int) {
	h := xxhash.Sum64String(kv.Key)
	i := memShardOf(h)
	sh := m.shards[i]
	floor := m.floorHLC()
	old, replaced, freed = sh.ks.setHV(&kv, h, x, floor)
	m.keptAbove(replaced, old, floor)
	if replaced || m.ordDirty.Load() {
		return old, replaced, freed
	}
	// A new key, and ord has every other key. A writer with exclusive
	// access (a Batch commit, most of all) adds a key that comes after
	// them all to the end of ord, so that a load of ascending keys leaves
	// nothing to put in order. No ordered reader runs meanwhile.
	slot := sh.ks.nslots - 1
	if x && sh.merged == slot && (len(m.ord) == 0 || m.ord[len(m.ord)-1].key < kv.Key) {
		m.ord = append(m.ord, memOrdEnt{memOrdKey{pfx: keyStablePrefix(kv.Key), sh: uint32(i), slot: uint32(slot), key: kv.Key}, ordHint(&sh.ks, slot)})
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
func (m *memtable) putBatchX(puts []KV, x bool) []memPutResult {
	n := len(puts)
	res := m.batchRes[:0]
	if cap(res) < n {
		res = make([]memPutResult, n)
	}
	res = res[:n]
	if m.kind != MemtableKeyStable || (x && n < memBatchParallelPuts) {
		for i, kv := range puts {
			res[i].old, res[i].replaced = m.put(kv, x)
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

	// The puts by shard, each shard's in batch order (a key's puts stay
	// in order): a worker does a shard's at a time, and takes the
	// shard's lock once for a run of them, not once a put.
	var start [memShardCount + 1]int
	for i := range puts {
		start[memShardOf(hs[i])+1]++
	}
	for s := 1; s <= memShardCount; s++ {
		start[s] += start[s-1]
	}
	order := m.batchOrder[:0]
	if cap(order) < n {
		order = make([]int32, n)
	}
	order = order[:n]
	{
		next := start
		for i := range puts {
			s := memShardOf(hs[i])
			order[next[s]] = int32(i)
			next[s]++
		}
	}
	m.batchOrder = order

	floor := m.floorHLC()
	workers := min(runtime.GOMAXPROCS(0), 8, memShardCount)
	if n < memBatchParallelPuts {
		// A small batch with readers running: in one goroutine, then
		// the ordered index as below (put would leave it to a rebuild).
		workers = 1
	}
	var size atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			var d int64
			// A run holds the lock this long at most: a reader that
			// takes it (an ordered build, a cursor) waits for no more.
			const run = 32
			for shi := w; shi < memShardCount; shi += workers {
				ks := &m.shards[shi].ks
				idx := order[start[shi]:start[shi+1]]
				for len(idx) > 0 {
					r := idx[:min(run, len(idx))]
					idx = idx[len(r):]
					if !x {
						spinLock(&ks.mu)
					}
					for _, i32 := range r {
						i := int(i32)
						old, replaced, freed := ks.setHVLocked(&puts[i], hs[i], x, floor)
						res[i] = memPutResult{old: old, replaced: replaced}
						m.keptAbove(replaced, old, floor)
						slots[i] = uint32(ks.nslots - 1) // only this worker writes ks
						// The replaced version is kept (keyStable.olds).
						d += int64(kvSizeApprox(&puts[i]) - freed)
					}
					if !x {
						ks.mu.Unlock()
					}
				}
			}
			size.Add(d)
		}(w)
	}
	wg.Wait()
	if m.size.Add(size.Load()) <= 0 {
		panicf("bad: memtable with some content should have size(%v) > 0", m.size.Load())
	}

	// The ordered index, as shardsPut would have kept it, key by key.
	// With readers running (a batch that stopped the writers only), under
	// ordMu, which ordered readers take: entries go past the end of the
	// published array, which readers never look at (MVCC.md, step 3b).
	if !x {
		m.ordMu.Lock()
		defer m.ordMu.Unlock()
	}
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
		if sh.merged == int(slots[i]) && (len(m.ord) == 0 || m.ord[len(m.ord)-1].key < key) {
			m.ord = append(m.ord, memOrdEnt{memOrdKey{pfx: keyStablePrefix(key), sh: uint32(shi), slot: slots[i], key: key}, ordHint(&sh.ks, int(slots[i]))})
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
	return m.shards[memShardOf(h)].ks.getH(key, h, x || m.immutable.Load())
}

// ordKV returns the version of e's key at snapshot S, if it has one. The
// sub-table's mutex is taken unless x, or the memtable is immutable.
func (m *memtable) ordKV(e memOrdEnt, S HLC, x bool) (KV, bool) {
	return m.shards[e.sh].ks.slotAt(int(e.slot), S, x || m.immutable.Load())
}

func ordLess(a, b memOrdKey) bool {
	if a.pfx != b.pfx {
		return a.pfx < b.pfx
	}
	return a.key < b.key
}

// memOrdKeepScratch is the most entries of scratch that a memtable keeps
// for its next ensureOrdered. A load of millions of keys is put in order
// once; the scratch for it is not worth holding on to.
const memOrdKeepScratch = 1 << 16

// ensureOrdered brings m.ord up to date and returns it. The slice it
// returns does not change under the caller: writers, and later builds,
// only append past its length or make a new array (MVCC.md, step 3b).
func (m *memtable) ensureOrdered(x bool) []memOrdEnt {
	if !x {
		m.ordMu.Lock()
		defer m.ordMu.Unlock()
	}
	if !m.ordDirty.Load() {
		return m.ord
	}
	// Cleared before the sub-tables are read: a writer that adds a key
	// after we read its sub-table sets it again, and the next reader
	// builds again.
	m.ordDirty.Store(false)

	// Copy the new keys of each sub-table, and their HLCs, under its
	// mutex. A sub-table's slots are in arrival order, and every write
	// has an HLC, so a merge of the sub-tables by HLC is (nearly) the
	// arrival order, and costs integer comparisons only. Keys that
	// arrived in ascending order are then already in key order. The keys
	// of one Batch share an HLC, so among equal HLCs the merge goes by
	// key: a Batch of ascending keys comes out in order too.
	const n = memShardCount
	const none = HLC(math.MaxInt64)
	var lo, hi, ends [n]int // sub-table i's new entries are ents[lo[i]:hi[i]]
	var base [n]int         // ... for its slots base[i] on; hints is ents' twin
	locked := !x && !m.immutable.Load()
	total := 0
	for i, sh := range m.shards {
		ks := &sh.ks
		if locked {
			ks.mu.Lock()
		}
		ends[i] = ks.nslots
		if locked {
			ks.mu.Unlock()
		}
		total += ends[i] - sh.merged
	}
	// A slot added since is left for the next build: ordDirty is set.
	ents := m.ordTail[:0]
	if cap(ents) < total {
		ents = make([]memOrdKey, 0, total)
	}
	hints := m.ordHints[:0]
	if cap(hints) < total {
		hints = make([]memOrdHint, 0, total)
	}
	hlcs := m.ordHLCs[:0]
	if cap(hlcs) < total {
		hlcs = make([]HLC, 0, total)
	}
	tail := m.ordScratch[:0]
	if cap(tail) < total {
		tail = make([]memOrdKey, 0, total)
	}
	for i, sh := range m.shards {
		lo[i] = len(ents)
		base[i] = sh.merged
		ks := &sh.ks
		if locked {
			ks.mu.Lock()
		}
		end := ends[i]
		for slot := sh.merged; slot < end; slot++ {
			key := ks.at(slot)
			ents = append(ents, memOrdKey{pfx: keyStablePrefix(key), sh: uint32(i), slot: uint32(slot), key: key})
			hints = append(hints, ordHint(ks, slot))
			hlcs = append(hlcs, ks.newestHLC(slot))
		}
		if locked {
			ks.mu.Unlock()
		}
		sh.merged = end
		hi[i] = len(ents)
	}
	pos := lo
	next := func(i int) HLC {
		if pos[i] == hi[i] {
			return none
		}
		return hlcs[pos[i]]
	}
	// tree[1] is the sub-table whose next key arrived first: node k holds
	// the earlier of its children 2k and 2k+1, and leaf n+i is sub-table i.
	var tree [2 * n]int32
	earlier := func(a, b int32) int32 {
		na, nb := next(int(a)), next(int(b))
		w := a
		if nb < na {
			w = b
		}
		if nb == na && na != none && ordLess(ents[pos[b]], ents[pos[a]]) {
			w = b
		}
		return w
	}
	for i := 0; i < n; i++ {
		tree[n+i] = int32(i)
	}
	for k := n - 1; k >= 1; k-- {
		tree[k] = earlier(tree[2*k], tree[2*k+1])
	}
	disorder := 0
	for len(tail) < total {
		w := int(tree[1])
		e := ents[pos[w]]
		if len(tail) > 0 && !ordLess(tail[len(tail)-1], e) {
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
		for k := (n + w) / 2; k >= 1; k /= 2 {
			tree[k] = earlier(tree[2*k], tree[2*k+1])
		}
	}
	if disorder > 0 {
		for i := 0; i < n; i++ {
			tail = append(tail, ents[pos[i]:hi[i]]...)
		}
		m.ordSorted += len(tail)
		slices.SortFunc(tail, func(a, b memOrdKey) int {
			if a.pfx != b.pfx {
				if a.pfx < b.pfx {
					return -1
				}
				return 1
			}
			return strings.Compare(a.key, b.key)
		})
	}
	// A new key's hint, from the twin of its place in ents.
	withHint := func(k memOrdKey) memOrdEnt {
		return memOrdEnt{k, hints[lo[k.sh]+int(k.slot)-base[k.sh]]}
	}
	head := m.ord
	switch {
	case len(tail) == 0:
	case len(head) == 0:
		m.ord = make([]memOrdEnt, 0, len(tail))
		for _, k := range tail {
			m.ord = append(m.ord, withHint(k))
		}
	case ordLess(head[len(head)-1].memOrdKey, tail[0]):
		// Past the end of every reader's slice.
		for _, k := range tail {
			head = append(head, withHint(k))
		}
		m.ord = head
	default:
		// Merge the sorted new keys into the sorted old ones, in a new
		// array: readers may have the old one. Keys are distinct.
		out := make([]memOrdEnt, 0, len(head)+len(tail))
		i, j := 0, 0
		for i < len(head) && j < len(tail) {
			if ordLess(head[i].memOrdKey, tail[j]) {
				out = append(out, head[i])
				i++
			} else {
				out = append(out, withHint(tail[j]))
				j++
			}
		}
		out = append(out, head[i:]...)
		for _, k := range tail[j:] {
			out = append(out, withHint(k))
		}
		m.ord = out
	}
	// Keep the scratch, cleared of the keys it holds, unless it is large.
	clear(ents)
	clear(tail)
	if cap(ents) > memOrdKeepScratch {
		ents, hlcs, tail, hints = nil, nil, nil, nil
	}
	m.ordTail, m.ordHLCs, m.ordScratch, m.ordHints = ents[:0], hlcs[:0], tail[:0], hints[:0]
	return m.ord
}

// ordSearch returns the index in ord of the first key >= target, and
// whether that key equals target.
func ordSearch(ord []memOrdEnt, target string) (w int, found bool) {
	tp := keyStablePrefix(target)
	w = sort.Search(len(ord), func(i int) bool {
		e := &ord[i]
		if e.pfx != tp {
			return e.pfx > tp
		}
		return e.key >= target
	})
	found = w < len(ord) && ord[w].key == target
	return w, found
}

// shardsSeekGE returns the first key >= target (> target if strict) with a
// version at or below S, at that version.
func (m *memtable) shardsSeekGE(target string, strict bool, x bool, S HLC) (KV, bool) {
	ord := m.ensureOrdered(x)
	w, found := ordSearch(ord, target)
	if strict && found {
		w++
	}
	for ; w < len(ord); w++ {
		if kv, ok := m.ordKV(ord[w], S, x); ok {
			return kv, true
		}
	}
	return KV{}, false
}

// shardsSeekLE returns the last key <= target (< target if strict; the
// last key of all if target is empty) with a version at or below S, at
// that version.
func (m *memtable) shardsSeekLE(target string, strict bool, x bool, S HLC) (KV, bool) {
	ord := m.ensureOrdered(x)
	w := len(ord) - 1
	if target != "" {
		var found bool
		w, found = ordSearch(ord, target)
		if !found || strict {
			w--
		}
	}
	for ; w >= 0; w-- {
		if kv, ok := m.ordKV(ord[w], S, x); ok {
			return kv, true
		}
	}
	return KV{}, false
}

// shardsAscend calls fn for every key >= start, at its newest version, in
// ascending order, until fn returns false. fn must not add keys to the
// memtable.
func (m *memtable) shardsAscend(start string, x bool, fn func(KV) bool) {
	ord := m.ensureOrdered(x)
	w := 0
	if start != "" {
		w, _ = ordSearch(ord, start)
	}
	for ; w < len(ord); w++ {
		kv, _ := m.ordKV(ord[w], hlcLatest, x)
		if !fn(kv) {
			return
		}
	}
}

// shardsReverse calls fn for every key, at its newest version, in
// descending order, until fn returns false.
func (m *memtable) shardsReverse(x bool, fn func(KV) bool) {
	ord := m.ensureOrdered(x)
	for w := len(ord) - 1; w >= 0; w-- {
		kv, _ := m.ordKV(ord[w], hlcLatest, x)
		if !fn(kv) {
			return
		}
	}
}
