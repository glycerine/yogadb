package yogadb

import (
	"slices"
	"sort"
	"strings"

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

// memShard is one sub-table. Its mutex is ks.mu.
type memShard struct {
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

func (m *memtable) shardsPut(kv KV, x bool) (old KV, replaced bool) {
	h := xxhash.Sum64String(kv.Key)
	old, replaced = m.shards[memShardOf(h)].ks.setH(kv, h, x)
	if !replaced && !m.ordDirty.Load() {
		m.ordDirty.Store(true)
	}
	return old, replaced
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
	tail := m.ordTail[:0]
	for i, sh := range m.shards {
		kvs := sh.ks.kvs
		for slot := sh.merged; slot < len(kvs); slot++ {
			tail = append(tail, memOrdEnt{pfx: keyStablePrefix(kvs[slot].Key), sh: uint32(i), slot: uint32(slot)})
		}
		sh.merged = len(kvs)
	}
	if len(tail) > 1 {
		m.ordSorted += len(tail)
	}
	slices.SortFunc(tail, func(a, b memOrdEnt) int {
		if a.pfx != b.pfx {
			if a.pfx < b.pfx {
				return -1
			}
			return 1
		}
		return strings.Compare(m.ordKey(a), m.ordKey(b))
	})
	head := m.ord
	switch {
	case len(head) == 0:
		m.ord = append(head, tail...)
	case len(tail) == 0:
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
