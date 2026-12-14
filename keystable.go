package yogadb

import (
	"fmt"
	"math/bits"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/cespare/xxhash/v2"
)

// keyStable and wormhole are our two choices for YogaDB's memtable.
// A memtable accumulates key/value pairs in memory before being flushed
// and cleared during the persistence to WAL and disk.
//
// Currently our wormhole has 2x better performance on frequently
// mixed and interleaved reads and writes, but our keyStable is
// better with batches of writes and the batches of reads;
// as well as point sets (Puts). YogaDB currently optimizes for
// batches of writes and batches of reads, so keyStable is the
// default. The wormhole can be used instead by setting a Config
// option at startup if need be.
//
// compare:
// go test -v -run=xxx -bench BenchmarkWormhole_Mixed_ReadsWrites   67.8 ns/op      23 B/op ; 2x faster
// go test -v -run=xxx -bench BenchmarkKeyStable_Mixed_ReadsWrites   148.1 ns/op     128 B/op
//
// BenchmarkWormholeGet-48      6712690        162.7 ns/op       0 B/op       0 allocs/op ; 4x slower
// note:
// BenchmarkWormholeGet-48     31249660        38.24 ns/op       0 B/op       0 allocs/op (if s.BuildPointIndex(x) called, but that is cheating becasue the mixed read/write bench does not call s.BuildPointIndex(x)).
//
// BenchmarkKeyStableGet-48    35613524        33.46 ns/op       0 B/op       0 allocs/op
//
// more thoroughly A/B:
//
// Benchmark    keyStable             wormhole                winner
// -----------------------------------------------------------------
// Set / Put    40.37 ns/op, 0 B/op   102.0 ns/op, 145 B/op   keyStable, 2.55x
// Get          35-40 ns/op           32-39 ns/op             tie
//
// Mixed_ReadsWrites 167.0 ns/op, 145 B/op   121.0 ns/op, 23 B/op    wormhole, 1.38x
//
// Initial Load Then Ordered Scan Medians:
//
// Size                       keyStable                           wormhole    Winner
// ━━━━━━━  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━  ━━━━━━━━━━━━━━━━━━
// 4096       1.48 ms, 491 KB, 6 allocs    1.86 ms, 993KB, 83 allocs           tie, ks slightly better
// ───────  ─────────────────────────────  ─────────────────────────────────  ──────────────────
// 65536    28.06 ms, 7.86 MB, 6 allocs    30.5 ms, 7.6 MB, 1149 allocs        tie, ks slightly better
//
// After_Bulk
//
// Test                                keyStable              wormhole    Winner
// ━━━━━━━━━━━━━━━━━━━━━━━━━  ━━━━━━━━━━━━━━━━━━━━  ━━━━━━━━━━━━━━━━━━━━  ━━━━━━━━━━━━━━━━━━
// Fresh writes after bulk    561,504 writes/sec    539,947 writes/sec    keyStable, but only 1.04x faster
// ─────────────────────────  ────────────────────  ────────────────────  ──────────────────
// Replacements after bulk     94,476 writes/sec     84,803 writes/sec    keyStable, but only 1.11x faster
//
// Heap deltas were comparable on fresh writes, slightly favoring keystable:
//
// fresh keyStable:  HeapAlloc diff 318,765,704; HeapInuse diff 307,691,520
// fresh wormhole:   HeapAlloc diff 317_359_704; HeapInuse diff 314_040_320
//
// Replacement HeapInuse favored wormhole just barely:
//
// replace keyStable: HeapAlloc diff 311,687,688; HeapInuse diff 307,388,416
// replace wormhole:  HeapAlloc diff 310_157_760; HeapInuse diff 300_515_328
//
// conclude: wormhole wins the synthetic mixed reads/write benchmark (2x faster),
// but keyStable has 2.55x better point Set(Put) writes, and 4-11% faster
// batch writes in the After_Bulk tests, and 4x faster Get point queries.
//
// later runs on linux, as one table:
// Linux: `amd64`, AMD Ryzen Threadripper 3960X
//
// | Workload           | keyStable   | wormhole
// |--------------------|-------------|-------------
// | Put                | 36.13 ns/op | 102.1 ns/op
// | Mixed reads/writes | 149.3 ns/op |  63.7 ns/op
// | Point get          | 35.40 ns/op | 167.8 ns/op
//
// | Build+scan, 4K     | 1.53 ms/op  |   1.84  ms/op
// | Build+scan, 65K    | 24.8 ms/op  |  30.0   ms/op
//
// What is keyStable? A key stable is a place to keep your keys
// when you think of them like horses.
// Horses live in a stable. KeyStable is stable storage for your memtable KV.
//
// You can also read it as: "key's table".
//
// The benefit: we improved write throughput significantly in the
// afterbulk_test.go benchmarks of newly written key-value pairs;
// up to 2x fold for some cases (...versus the in-memory tidwall.Btree, was it?)
//
// keyStable is kept as an alternate in-memory table implementation. Earlier
// yogadb versions used it as the memtable. In-memory B-trees and
// skip-lists are used as the memtable by other databases,
// but we took inspiration from Entity-Component-System (ECS)
// designs and just use integer indexing to avoid alot of pointers.
// As a point of validation, it turns out the TurtleKV mem-table
// design is almost exactly this design too.
//
// INVAR: if i is the index for a given key, s.kvs[i].Key is that key.
//
// We no longer inspect or analyze or change the KV that we store.
// We are not responsible for the lifetime of the KV.Key or KV.Value
// on the KV that we index.
//
// We do not support storing the empty string as a key.
// Keys must have at least one byte of content. The
// db.go returns ErrKeyEmpty from validateUserKey on empty keys;
// so we should never see them.
// An empty string back from a query means the key was not present.
//
// Since deletes are just set with KV.Vptr.Length = rawVlenTombstone,
// and set can replace an old KV, we do not need special handling
// for deletes or tombstones here. memtable.go only does
// set(), get(), and clear(); and ascend/descend ranges.
type keyStable struct {
	// The slots, one per key, in arrival order, and the versions, in
	// arenas of chunks that never move (ksLoc): a reader that holds an
	// index into either reads the same place for as long as it likes.
	// slotsP and versP publish the chunk directories to the readers;
	// slotDir and verDir are the writers' copies.
	slotsP  atomic.Pointer[[][]ksSlot]
	versP   atomic.Pointer[[]ksVerChunk]
	slotDir [][]ksSlot
	verDir  []ksVerChunk
	nslots  int // slots in use
	nvers   int // version records ever handed out

	// ix is the hash index, published to the readers. A writer adds a
	// slot to it in place; a bigger one is built whole and published.
	ix atomic.Pointer[ksIndex]

	sorted []int // indexes of kvs in ascending key order.

	// sortedLen: s.sorted[:sortedLen] is in key order; entries after it
	// were appended since the last sort (see ensureSorted).
	sortedLen int
	// testKeepSorted: keep sorted. Set only by tests
	// (makeTestKeyStable), for a sub-table used alone; production never
	// sets it, as the memtable orders its keys itself (ensureOrdered),
	// so an insert does not pay for sorted.
	testKeepSorted bool

	// scratch for ensureSorted, reused across sorts.
	sortScratch []keyStableSortEnt
	mergeBuf    []int

	// mu: writers hold it, and the readers that read more than one key
	// (ordered scans, sorting). A point read (getVisH) takes no lock
	// (MVCC.md, step 4): it reads only what a writer publishes with an
	// atomic store, and records a writer does not change until no reader
	// can be on them. x == true means the caller has the database to
	// itself, and then mu is not taken.
	mu sync.Mutex
	// ovw counts the changes to an existing slot's head (an overwrite,
	// a removal, a clear), each made after the head's store: a reader
	// that sees it unchanged since it read a head knows that head is
	// still current, as of every version at or below its snapshot.
	ovw atomic.Uint64

	// The records of versions unlinked from their chains (dropBelowFloor):
	// in limbo, tagged with the epoch when unlinked, until a grace period
	// has ended after it (chain.lean: reclaim); then free for reuse. mv is
	// nil for a sub-table no lock-free reader reads; its records are freed
	// at once.
	mv    *mvccState
	limbo []ksLimbo
	free  []int32

	// does the sorted slice need sorting?
	sortedDirty bool // at end to avoid messing with other member's alignment
}

const (
	// ksChunk0Bits: an arena's first two chunks hold 1<<ksChunk0Bits
	// entries each, and each one after twice as many as the one before,
	// so a small sub-table stays small and a big one has few chunks.
	ksChunk0Bits = 6
	// ksLimboKick: with this many records in limbo and none free, a
	// writer runs what it can of a grace period, without waiting.
	ksLimboKick = 256
)

// ksSlot is a key's place in a sub-table, for the writers and the
// readers holding mu.
// The key itself is in keyStable.keys, for the writers and the ordered
// readers: a lookup compares the key of the head's record. The slot's
// head is in its index entry, ent, which moves only when the index is
// rebuilt: so a write changes one line of the index, not one here too.
type ksSlot struct {
	hash uint64
	ent  int32 // the slot's entry in the index; under mu
	// head is the slot's head, as its index entry has it: stored with
	// it, by the writer, before either is visible (both before the
	// watermark passes the version). An ordered read (headOf) goes from
	// the slot to the head's KV, one miss fewer than by the entry; a
	// point read finds the entry first, and reads the head there.
	head atomic.Int32
	key  string // the slot's key; under mu. In the slot, not a slice
	// of its own, so that it is never copied as the slots grow.
}

// A record of the version arena is one version of a slot's key: its KV,
// and its ksVer. Nothing in a record changes while it is in a chain or in
// limbo, except prev, which an unlink sets (atomically). The KVs are an
// array of their own, 64 bytes each, so a reader's KV is one cache line.
type ksVerChunk struct {
	kv []KV
	m  []ksVer
}

// ksVer is the rest of a version's record.
type ksVer struct {
	prev atomic.Int32 // index+1 of the version before this one; 0: none
	// pinfo is for a writer that drops the version before this one: its
	// size+1 (kvSizeApprox; 0: not known) in the low 31 bits, and in the
	// top bit whether it had a version before it when this one was
	// written (prev only ever goes to none, so with the bit clear it
	// still has none). So a drop of one version reads only this record.
	pinfo uint32
	// trimF, in a chain's head: the versions behind the head were
	// trimmed at this floor, so at most one of them (the oldest) is at or
	// below trimF. On the head, a writer reads it with the head's
	// version, without a load of the next record.
	trimF HLC
}

// ksIndex is the hash index, open addressing with linear probing, at
// most half full. An entry holds its slot's head too, so that a lookup
// is two dependent loads, the entry and the head's KV, and not three.
// Entries are only added (and marked dead, in tests), never moved: a
// bigger index is built whole and published, and the old one keeps its
// entries but no longer gets new heads, so a reader that read a head
// from it looks again (lookup).
type ksIndex struct {
	ents []ksEnt
	n    int // entries in use
}

// ksEnt is an entry of the index. slot1 is slot+1, 0 for an empty
// entry, -1 for a dead one; it is stored last, publishing the entry.
type ksEnt struct {
	tag   uint32 // the hash's top 32 bits
	slot1 atomic.Int32
	head  atomic.Int32 // the slot's head, as in ksSlot
	_     int32
}

func ksTag(h uint64) uint32 { return uint32(h >> 32) }

type ksLimbo struct {
	rec int32 // index+1
	ep  uint64
}

// A sync.Mutex must not be copied after first use, but we
// return a copy from makeKeyStable, so be sure not
// to use the the mu during makeKeyStable().
// (makeTestKeyStable, in a test file, adds sorted to this.)
func makeKeyStable() keyStable {
	return keyStable{}
}

func keyStableBucketCount(n int) int {
	if n < 8 {
		n = 8
	}
	n *= 4
	buckets := 1
	for buckets < n {
		buckets <<= 1
	}
	return buckets
}

// ksLoc is where entry i of an arena is: chunk c, at off.
func ksLoc(i int) (c, off int) {
	c = bits.Len(uint(i) >> ksChunk0Bits)
	if c == 0 {
		return 0, i
	}
	return c, i - 1<<(ksChunk0Bits+c-1)
}

// ksChunkSize is the number of entries in chunk c.
func ksChunkSize(c int) int {
	if c == 0 {
		return 1 << ksChunk0Bits
	}
	return 1 << (ksChunk0Bits + c - 1)
}

// slot returns slot i, for a writer (or a reader holding mu).
func (s *keyStable) slot(i int) *ksSlot {
	return ksSlotIn(s.slotDir, i)
}

// ver returns record e (index+1), for a writer.
func (s *keyStable) ver(e int32) *ksVer {
	return ksVerIn(s.verDir, e)
}

// vkv returns record e's KV, for a writer.
func (s *keyStable) vkv(e int32) *KV {
	return ksKVIn(s.verDir, e)
}

func ksVerIn(d []ksVerChunk, e int32) *ksVer {
	c, off := ksLoc(int(e - 1))
	return &d[c].m[off]
}

func ksKVIn(d []ksVerChunk, e int32) *KV {
	c, off := ksLoc(int(e - 1))
	return &d[c].kv[off]
}

func ksSlotIn(d [][]ksSlot, i int) *ksSlot {
	c, off := ksLoc(i)
	return &d[c][off]
}

func (s *keyStable) clear(x bool) {
	if !x {
		s.mu.Lock()
		defer s.mu.Unlock()
	}
	// The memtable is reused only after a grace period (reuse_safe): no
	// reader is on any of this.
	for i := 0; i < s.nslots; i++ {
		sl := s.slot(i)
		sl.hash = 0
		sl.ent = 0
		sl.head.Store(0)
		sl.key = ""
	}
	s.ovw.Add(1)
	for e := int32(1); int(e) <= s.nvers; e++ {
		*s.vkv(e) = KV{}
		v := s.ver(e)
		v.prev.Store(0)
		v.trimF = 0
		v.pinfo = 0
	}
	s.nslots = 0
	s.nvers = 0
	s.limbo = s.limbo[:0]
	s.free = s.free[:0]
	s.sorted = s.sorted[:0]
	s.sortedLen = 0
	// The index stays, emptied: a memtable reused to hold as many keys
	// again rebuilds none while it fills.
	if ix := s.ix.Load(); ix != nil {
		clear(ix.ents)
		ix.n = 0
	}
	s.sortedDirty = false
}

// test-only use by keystable_test.go, so does not need to lock mu.
func (s *keyStable) addKey(key []byte) (slotIdx int) {
	h := xxhash.Sum64(key)
	slotIdx, found := s.findSlotByBytes(key, h)
	if found {
		return slotIdx
	}
	return s.appendKeyString(string(key), h)
}

// appendKeyBytes is appendKeyString for a key in bytes.
func (s *keyStable) appendKeyBytes(key []byte, h uint64) (slotIdx int) {
	return s.appendKeyString(string(key), h)
}

// appendKeyString adds a slot for key, with no version, and returns it.
func (s *keyStable) appendKeyString(key string, h uint64) (slotIdx int) {
	return s.appendSlot(key, h, 0)
}

// appendSlot adds a slot for key whose newest version is record head,
// publishes it to the readers, and returns it. Caller holds mu (or x).
func (s *keyStable) appendSlot(key string, h uint64, head int32) (slotIdx int) {
	slotIdx = s.nslots
	if c, _ := ksLoc(slotIdx); c == len(s.slotDir) {
		d := append(s.slotDir, make([]ksSlot, ksChunkSize(c)))
		s.slotDir = d
		s.slotsP.Store(&d)
	}
	sl := s.slot(slotIdx)
	sl.key = key
	sl.hash = h
	s.nslots++
	if s.testKeepSorted {
		s.sorted = append(s.sorted, slotIdx)
		s.sortedDirty = true
	}
	s.publishSlot(slotIdx, head)
	return slotIdx
}

// publishSlot adds slot, whose head is head, to the index.
func (s *keyStable) publishSlot(slot int, head int32) {
	ix := s.ix.Load()
	if ix == nil || (ix.n+1)*2 > len(ix.ents) {
		s.rebuildIndex(slot+1, slot, head)
		return
	}
	ksIndexAdd(ix, s.slot(slot), slot, head)
}

// ksIndexAdd puts slot sl, slot, with head head, in ix.
func ksIndexAdd(ix *ksIndex, sl *ksSlot, slot int, head int32) {
	mask := len(ix.ents) - 1
	i := int(sl.hash) & mask
	for ix.ents[i].slot1.Load() != 0 {
		i = (i + 1) & mask
	}
	en := &ix.ents[i]
	en.tag = ksTag(sl.hash)
	en.head.Store(head)
	sl.head.Store(head)
	en.slot1.Store(int32(slot + 1))
	sl.ent = int32(i)
	ix.n++
}

// rebuildIndex builds an index of the slots below n, with room to grow,
// and publishes it; slot nslot, if among them, has head nhead, the
// others the heads they have in the old index (a slot not in it, removed,
// stays out). Readers holding the old one go on with it, and look again
// (lookup). It walks the slots in order, as the slot array is laid out:
// in key order, a random order for random keys, each slot would be a
// cache miss.
func (s *keyStable) rebuildIndex(n, nslot int, nhead int32) {
	old := s.ix.Load()
	// At least 2n+2 entries: a quarter to a half full, as it is rebuilt
	// when over half full (publishSlot). 4n left it an eighth to a
	// quarter full, twice the memory for probes barely shorter.
	c := keyStableBucketCount(max(n, 16)/2 + 1)
	ix := &ksIndex{ents: make([]ksEnt, c)}
	for slot := 0; slot < n; slot++ {
		sl := s.slot(slot)
		var head int32
		if slot == nslot {
			head = nhead
		} else if old != nil {
			en := &old.ents[sl.ent]
			if en.slot1.Load() != int32(slot+1) {
				continue // removed
			}
			head = sl.head.Load()
		}
		ksIndexFill(ix, sl, slot, head)
	}
	s.ix.Store(ix)
}

// ksEntPlain is ksEnt's layout with plain fields, for filling an index
// no reader has yet.
type ksEntPlain struct {
	tag         uint32
	slot1, head int32
	_           int32
}

// ksIndexFill is ksIndexAdd for an index not yet published: plain
// stores, published by the store of the index itself. An atomic store
// is a full barrier on amd64 (XCHG), which keeps a rebuild's cache
// misses from overlapping: three times the cost.
func ksIndexFill(ix *ksIndex, sl *ksSlot, slot int, head int32) {
	mask := len(ix.ents) - 1
	i := int(sl.hash) & mask
	for (*ksEntPlain)(unsafe.Pointer(&ix.ents[i])).slot1 != 0 {
		i = (i + 1) & mask
	}
	*(*ksEntPlain)(unsafe.Pointer(&ix.ents[i])) = ksEntPlain{tag: ksTag(sl.hash), slot1: int32(slot + 1), head: head}
	sl.ent = int32(i)
	if sl.head.Load() != head { // a new slot's (an atomic store is a barrier)
		sl.head.Store(head)
	}
	ix.n++
}

// ksEnt and ksEntPlain must have the same layout.
var _ = [1]struct{}{}[unsafe.Sizeof(ksEnt{})-unsafe.Sizeof(ksEntPlain{})]
var _ = [1]struct{}{}[unsafe.Offsetof(ksEnt{}.head)-unsafe.Offsetof(ksEntPlain{}.head)]

// headOf is slot's head, for a caller holding mu (or x).
func (s *keyStable) headOf(slot int) int32 {
	return s.slot(slot).head.Load()
}

// newVer returns a record for a new version, as index+1: a free one, one
// whose grace period is over, or a new one.
func (s *keyStable) newVer() int32 {
	if len(s.free) == 0 && len(s.limbo) > 0 {
		s.reclaim()
	}
	if n := len(s.free); n > 0 {
		e := s.free[n-1]
		s.free = s.free[:n-1]
		return e
	}
	i := s.nvers
	if c, _ := ksLoc(i); c == len(s.verDir) {
		n := ksChunkSize(c)
		d := append(s.verDir, ksVerChunk{kv: make([]KV, n), m: make([]ksVer, n)})
		s.verDir = d
		s.versP.Store(&d)
	}
	s.nvers++
	return int32(i + 1)
}

// reclaim frees the records in limbo since before the last grace period
// ended. With many waiting, it runs what it can of a grace period first.
func (s *keyStable) reclaim() {
	ok := s.mv.doneE.Load() > s.limbo[0].ep
	if !ok && len(s.limbo) >= ksLimboKick {
		ok = s.mv.graceEndedSince(s.limbo[0].ep)
	}
	if !ok {
		return
	}
	done := s.mv.doneE.Load()
	n := 0
	for n < len(s.limbo) && s.limbo[n].ep < done {
		s.free = append(s.free, s.limbo[n].rec)
		n++
	}
	s.limbo = s.limbo[:copy(s.limbo, s.limbo[n:])]
}

// retire is for a record just unlinked: free at once if no lock-free
// reader can be on it, else in limbo.
func (s *keyStable) retire(e int32, x bool) {
	if s.mv == nil || x {
		s.free = append(s.free, e)
		return
	}
	s.limbo = append(s.limbo, ksLimbo{rec: e, ep: s.mv.epoch.Load()})
}

// internal: mu or x hold is already handled by our caller.
func (s *keyStable) Less(i, j int) bool {
	if i == j {
		return false
	}
	return s.at(s.sorted[i]) < s.at(s.sorted[j])
}

// internal
func (s *keyStable) at(i int) string {
	return s.slot(i).key
}

// internal
func (s *keyStable) Swap(i, j int) {
	s.sorted[i], s.sorted[j] = s.sorted[j], s.sorted[i]
}

// internal
func (s *keyStable) Len() int {
	return len(s.sorted)
}

// internal
func (s *keyStable) findKey(needle []byte) (where int, found bool) {
	s.ensureSorted()
	return sort.Find(len(s.sorted), func(i int) int {
		return compareBytesString(needle, s.at(s.sorted[i]))
	})
}

// internal
func (s *keyStable) findKeyString(needle string) (where int, found bool) {
	s.ensureSorted()
	return sort.Find(len(s.sorted), func(i int) int {
		return compareStringString(needle, s.at(s.sorted[i]))
	})
}

// internal
func (s *keyStable) ensureSorted() {
	if !s.testKeepSorted {
		panic("keyStable: sorted is kept only in tests (testKeepSorted)")
	}

	if !s.sortedDirty {
		return
	}
	head := min(s.sortedLen, len(s.sorted))
	tail := s.sorted[head:]

	// Sort the newly appended tail by (8-byte big-endian key prefix,
	// slot): most comparisons are settled by the prefix integer in a
	// contiguous array, without dereferencing two keys (the old sort.Sort
	// through sort.Interface took ~700ns/key at 1M keys). Prefix ties fall
	// back to the full key. Zero padding keeps prefix order consistent
	// with string order: a key that ends early pads with 0x00, and a key
	// that has a real byte there either ties (0x00) or sorts after.
	if cap(s.sortScratch) < len(tail) {
		s.sortScratch = make([]keyStableSortEnt, len(tail))
	}
	ents := s.sortScratch[:len(tail)]
	for i, slot := range tail {
		ents[i] = keyStableSortEnt{pfx: keyStablePrefix(s.at(slot)), slot: slot}
	}
	slices.SortFunc(ents, func(a, b keyStableSortEnt) int {
		if a.pfx != b.pfx {
			if a.pfx < b.pfx {
				return -1
			}
			return 1
		}
		return strings.Compare(s.at(a.slot), s.at(b.slot))
	})
	for i := range ents {
		tail[i] = ents[i].slot
	}
	s.sortScratch = ents[:0]

	// Merge the sorted tail into the sorted head (keys are distinct).
	if head > 0 && len(tail) > 0 && s.at(s.sorted[head-1]) > s.at(tail[0]) {
		if cap(s.mergeBuf) < len(s.sorted) {
			s.mergeBuf = make([]int, 0, len(s.sorted))
		}
		out := s.mergeBuf[:0]
		h, t := s.sorted[:head], tail
		i, j := 0, 0
		for i < len(h) && j < len(t) {
			if s.at(h[i]) < s.at(t[j]) {
				out = append(out, h[i])
				i++
			} else {
				out = append(out, t[j])
				j++
			}
		}
		out = append(out, h[i:]...)
		out = append(out, t[j:]...)
		copy(s.sorted, out)
		s.mergeBuf = out[:0]
	}
	s.sortedLen = len(s.sorted)
	s.sortedDirty = false
}

type keyStableSortEnt struct {
	pfx  uint64
	slot int
}

// keyStablePrefix is the first 8 bytes of key, big-endian, zero padded.
func keyStablePrefix(key string) uint64 {
	if len(key) >= 8 {
		return uint64(key[0])<<56 | uint64(key[1])<<48 | uint64(key[2])<<40 | uint64(key[3])<<32 |
			uint64(key[4])<<24 | uint64(key[5])<<16 | uint64(key[6])<<8 | uint64(key[7])
	}
	var p uint64
	for i := 0; i < 8; i++ {
		p <<= 8
		if i < len(key) {
			p |= uint64(key[i])
		}
	}
	return p
}

// lookup finds key's newest version with no lock, and returns its
// record (0: not found). The caller is registered, so no record it
// reaches is reused under it. The key is compared in the head's KV:
// every version of a slot has its key. If the index was replaced
// meanwhile, the head read may be out of date, and it looks again: the
// head was current after the caller registered, so its record is still
// safe to read.
func (s *keyStable) lookup(key string, h uint64) int32 {
	tag := ksTag(h)
	for {
		ix := s.ix.Load()
		if ix == nil {
			return 0
		}
		if ksTestHookLookupProbe != nil {
			ksTestHookLookupProbe()
		}
		mask := len(ix.ents) - 1
		var e int32
		for i := int(h) & mask; ; i = (i + 1) & mask {
			en := &ix.ents[i]
			s1 := en.slot1.Load()
			if s1 == 0 {
				break
			}
			if s1 < 0 || en.tag != tag {
				continue
			}
			// The record directory after the head: it has the head's
			// record. Taken once before the probe, it had the records
			// of the heads stored until then, and a head stored after
			// that may name a record in a chunk added since
			// (TestLookupSeesRecordsAdded).
			if hd := en.head.Load(); hd > 0 && ksKVIn(*s.versP.Load(), hd).Key == key {
				e = hd
				break
			}
		}
		if ksTestHookLookup != nil {
			ksTestHookLookup()
		}
		if s.ix.Load() == ix {
			return e
		}
	}
}

// ksTestHookLookupProbe, in tests, runs in lookup before the probe.
var ksTestHookLookupProbe func()

// ksTestHookLookup, in tests, runs in lookup between the probe and its
// check that the index is still the one probed.
var ksTestHookLookup func()

// findEnt is lookup for a writer (holding mu, or x): key's entry and
// slot.
func (s *keyStable) findEnt(key string, h uint64) (*ksEnt, int) {
	ix := s.ix.Load()
	if ix == nil {
		return nil, 0
	}
	tag := ksTag(h)
	mask := len(ix.ents) - 1
	for i := int(h) & mask; ; i = (i + 1) & mask {
		en := &ix.ents[i]
		s1 := en.slot1.Load()
		if s1 == 0 {
			return nil, 0
		}
		if s1 < 0 || en.tag != tag {
			continue
		}
		// The key, from the head's KV, which the writer reads next
		// anyway.
		if hd := en.head.Load(); hd > 0 {
			if s.vkv(hd).Key == key {
				return en, int(s1 - 1)
			}
		} else if s.slot(int(s1-1)).key == key {
			return en, int(s1 - 1)
		}
	}
}

// internal
func (s *keyStable) findSlotByBytes(key []byte, h uint64) (slotIdx int, found bool) {
	en, slot := s.findEnt(string(key), h)
	return slot, en != nil
}

// internal
func (s *keyStable) findSlotByString(key string, h uint64) (slotIdx int, found bool) {
	en, slot := s.findEnt(key, h)
	return slot, en != nil
}

// test-only: no reader may be looking.
func (s *keyStable) removeSlotFromHeadmap(slotIdx int) {
	ix := s.ix.Load()
	if ix == nil {
		return
	}
	if en := &ix.ents[s.slot(slotIdx).ent]; en.slot1.Load() == int32(slotIdx+1) {
		en.slot1.Store(-1)
		en.head.Store(0)
		s.slot(slotIdx).head.Store(0)
		s.ovw.Add(1)
	}
}

func compareStringString(a string, b string) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if a[i] < b[i] {
			return -1
		}
		if a[i] > b[i] {
			return 1
		}
	}
	if len(a) < len(b) {
		return -1
	}
	if len(a) > len(b) {
		return 1
	}
	return 0
}

func compareBytesString(a []byte, b string) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if a[i] < b[i] {
			return -1
		}
		if a[i] > b[i] {
			return 1
		}
	}
	if len(a) < len(b) {
		return -1
	}
	if len(a) > len(b) {
		return 1
	}
	return 0
}

func compareStringBytes(a string, b []byte) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		if a[i] < b[i] {
			return -1
		}
		if a[i] > b[i] {
			return 1
		}
	}
	if len(a) < len(b) {
		return -1
	}
	if len(a) > len(b) {
		return 1
	}
	return 0
}

// internal: slot's newest version.
func (s *keyStable) kvAt(slotIdx int) KV {
	if e := s.headOf(slotIdx); e > 0 {
		return *s.vkv(e)
	}
	return KV{}
}

// newestHLC is slot's newest version's HLC, for a caller holding mu.
func (s *keyStable) newestHLC(slotIdx int) HLC {
	if e := s.headOf(slotIdx); e > 0 {
		return s.vkv(e).Hlc
	}
	return 0
}

// external
func (s *keyStable) set(kv KV, x bool) (old KV, replaced bool) {
	return s.setH(kv, xxhash.Sum64String(kv.Key), x)
}

// setH is set with the key's hash already computed. It keeps every
// version it replaces.
func (s *keyStable) setH(kv KV, h uint64, x bool) (old KV, replaced bool) {
	old, replaced, _ = s.setHV(&kv, h, x, 0)
	return old, replaced
}

// setHV is setH for a memtable whose readers' snapshots are all at or
// above floor (0: keep every version). No reader can want a version older
// than a kept version at or below floor, so those are dropped (vDrop in
// formal/lean/NewLocking/MVCC.lean; unlink in Chain.lean), and freed is
// their size. So a key overwritten again and again keeps a version or
// two, not all of them, unless some reader's snapshot is older.
//
// The new version goes in a record of its own, which becomes the slot's
// head with one atomic store: the old version stays where it was, in the
// chain behind it, and a lock-free reader sees one or the other.
func (s *keyStable) setHV(kv *KV, h uint64, x bool, floor HLC) (old KV, replaced bool, freed int) {
	if !x {
		spinLock(&s.mu)
		defer s.mu.Unlock()
	}
	return s.setHVLocked(kv, h, x, floor)
}

// setHVLocked is setHV for a caller that holds mu, or all of the
// memtable (x): x still says whether readers may be running.
func (s *keyStable) setHVLocked(kv *KV, h uint64, x bool, floor HLC) (old KV, replaced bool, freed int) {
	// The new version's record first: its line is cold, and its fetch
	// for the write goes on while the lookup waits for its own lines.
	e := s.newVer()
	nv := s.ver(e)
	nkv := s.vkv(e)
	*nkv = *kv
	nv.pinfo = 0 // its line too
	en, slot := s.findEnt(kv.Key, h)
	if en == nil {
		nv.prev.Store(0)
		nv.trimF = 0
		nv.pinfo = 0
		s.appendSlot(kv.Key, h, e)
		return KV{}, false, 0
	}
	hd := en.head.Load()
	if hd == 0 { // a slot made by addKey (tests)
		nv.prev.Store(0)
		nv.trimF = 0
		nv.pinfo = 0
		en.head.Store(e)
		s.slot(slot).head.Store(e)
		s.ovw.Add(1)
		return KV{}, false, 0
	}
	ov := s.ver(hd)
	old = *s.vkv(hd)
	p := ov.prev.Load()
	var trimF HLC
	if p > 0 {
		trimF = ov.trimF
	}
	// Unless the floor has moved since the chain was trimmed, only old
	// itself can make a version droppable. So a reader that holds the
	// floor back costs a writer nothing here, and once the floor moves
	// the walk passes only the versions written since.
	if floor > 0 {
		if p > 0 && (old.Hlc <= floor || floor > trimF) {
			freed = s.dropBelowFloor(hd, floor, x)
		}
		trimF = floor
	}
	nv.prev.Store(hd)
	nv.trimF = trimF
	nv.pinfo = ksPinfo(&old, ov.prev.Load())
	en.head.Store(e)
	s.slot(slot).head.Store(e)
	s.ovw.Add(1)
	return old, true, freed
}

// dropBelowFloor unlinks the versions after the first one at or below
// floor in the chain from record hd, and returns their size. One atomic
// store cuts them off; a reader already past the cut goes on along them,
// and they are reused only after a grace period (retire).
func (s *keyStable) dropBelowFloor(hd int32, floor HLC, x bool) (freed int) {
	var cut int32
	var pinfo uint32
	for q := hd; q > 0; {
		v := s.ver(q)
		if s.vkv(q).Hlc <= floor {
			cut, pinfo = v.prev.Load(), v.pinfo
			if cut > 0 {
				v.prev.Store(0)
			}
			break
		}
		q = v.prev.Load()
	}
	if cut > 0 && pinfo&(1<<31) == 0 && pinfo != 0 {
		// The common case: one version to drop, which need not be read.
		s.retire(cut, x)
		return int(pinfo - 1)
	}
	for cut > 0 {
		v := s.ver(cut)
		freed += kvSizeApprox(s.vkv(cut))
		next := v.prev.Load()
		s.retire(cut, x)
		cut = next
	}
	return freed
}

// ksPinfo is a record's pinfo, for the version before it, old, whose own
// prev is p.
func ksPinfo(old *KV, p int32) (pinfo uint32) {
	if sz := kvSizeApprox(old); sz < 1<<31-1 {
		pinfo = uint32(sz + 1)
	}
	if p != 0 {
		pinfo |= 1 << 31
	}
	return pinfo
}

// external
func (s *keyStable) get(key string, x bool) (kv KV, found bool) {
	return s.getH(key, xxhash.Sum64String(key), x)
}

// getH is get with the key's hash already computed.
func (s *keyStable) getH(key string, h uint64, x bool) (kv KV, found bool) {
	if !x {
		spinLock(&s.mu)
		defer s.mu.Unlock()
	}
	slotIdx, found := s.findSlotByString(key, h)
	if !found || s.headOf(slotIdx) == 0 {
		return KV{}, false
	}
	return s.kvAt(slotIdx), true
}

// getVisH is Get's read of a sub-table, and takes no lock (MVCC.md, step
// 4; Chain.lean). The caller is registered, so no record it reaches is
// reused under it. If key's newest version is at or below vis, a
// watermark the reader has seen, it is the answer at any snapshot the
// reader could take now (MVCC.md, section 4.4, the fast path). Otherwise
// snap takes the reader's snapshot S, and the answer is the newest version
// at or below S, if any: looked up again after S, as a version at or below
// S may have been added to an index replaced since the first look. S is 0
// if snap was not called. x is ignored: there is nothing to lock.
func (s *keyStable) getVisH(key string, h uint64, vis HLC, snap func() HLC, x bool) (kv KV, found bool, S HLC) {
	if e := s.lookup(key, h); e > 0 {
		if v := ksKVIn(*s.versP.Load(), e); v.Hlc <= vis {
			return *v, true, 0
		}
	}
	S = snap()
	e := s.lookup(key, h)
	if e == 0 {
		return KV{}, false, S
	}
	d := *s.versP.Load()
	for e > 0 {
		if v := ksKVIn(d, e); v.Hlc <= S {
			return *v, true, S
		}
		e = ksVerIn(d, e).prev.Load()
	}
	return KV{}, false, S
}

// slotAtLF is slotAt for a registered reader at snapshot S, with no lock,
// returning the version's record (nil: none), which the reader may read
// until it leaves: records are reused only after a grace period;
// as getAtH: the slot's own copy of its head, then the chain. The slot's
// copy is its only one, current as soon as it is stored, so there is no
// replaced index to look in again.
//
// hd, if not 0, is the slot's head as the caller knows it is current
// (memOrdEnt.hd, while ovw is unchanged), and saves reading the slot.
func (s *keyStable) slotAtLF(slot int, hd int32, S HLC) *KV {
	e := hd
	if e == 0 {
		e = ksSlotIn(*s.slotsP.Load(), slot).head.Load()
	}
	if e <= 0 {
		return nil
	}
	d := *s.versP.Load() // after the head: it has the head's record
	for e > 0 {
		if v := ksKVIn(d, e); v.Hlc <= S {
			return v
		}
		e = ksVerIn(d, e).prev.Load()
	}
	return nil
}

// getAt returns key's newest version with an HLC at or below S.
func (s *keyStable) getAt(key string, S HLC, x bool) (kv KV, found bool) {
	return s.getAtH(key, xxhash.Sum64String(key), S, x)
}

// Without x, the caller is a registered reader (a View, or a Get at its
// snapshot) and takes no lock, as getVisH: the floor is at or below S, so
// the newest version at or below S is never trimmed from the chain while
// it reads (floor_ok, vDrop in formal/lean/NewLocking/MVCC.lean), and a
// record is reused only after a grace period.
func (s *keyStable) getAtH(key string, h uint64, S HLC, x bool) (kv KV, found bool) {
	if !x {
		e := s.lookup(key, h)
		if e == 0 {
			return KV{}, false // versP is nil in a memtable with none
		}
		d := *s.versP.Load()
		for e > 0 {
			if v := ksKVIn(d, e); v.Hlc <= S {
				return *v, true
			}
			e = ksVerIn(d, e).prev.Load()
		}
		return KV{}, false
	}
	slotIdx, found := s.findSlotByString(key, h)
	if !found {
		return KV{}, false
	}
	return s.slotAt(slotIdx, S, true)
}

// slotAt returns slot's newest version with an HLC at or below S.
func (s *keyStable) slotAt(slot int, S HLC, x bool) (kv KV, found bool) {
	if !x {
		spinLock(&s.mu)
		defer s.mu.Unlock()
	}
	for e := s.headOf(slot); e > 0; {
		if v := s.vkv(e); v.Hlc <= S {
			return *v, true
		}
		e = s.ver(e).prev.Load()
	}
	return KV{}, false
}

// external
func (s *keyStable) seekGE(target string, strict bool, x bool) (KV, bool) {
	// called by iter.go Iter.Seek etc.
	if !x {
		s.mu.Lock()
		defer s.mu.Unlock()
	}
	if len(s.sorted) == 0 {
		return KV{}, false
	}
	s.ensureSorted()
	w, found := s.findKeyString(target)
	if strict && found {
		w++
	}
	if w >= len(s.sorted) {
		return KV{}, false
	}
	return s.kvAt(s.sorted[w]), true
}

// external
func (s *keyStable) seekLE(target string, strict bool, x bool) (KV, bool) {
	if !x {
		s.mu.Lock()
		defer s.mu.Unlock()
	}

	if len(s.sorted) == 0 {
		return KV{}, false
	}
	s.ensureSorted()
	if target == "" {
		return s.kvAt(s.sorted[len(s.sorted)-1]), true
	}
	w, found := s.findKeyString(target)
	if !found || strict {
		w--
	}
	if w < 0 {
		return KV{}, false
	}
	return s.kvAt(s.sorted[w]), true
}

// external
func (s *keyStable) Ascend(x bool, pivot KV, iter func(KV) bool) {
	if !x {
		s.mu.Lock()
		defer s.mu.Unlock()
	}

	w, _ := s.findKeyString(pivot.Key)
	for ; w < len(s.sorted); w++ {
		if !iter(s.kvAt(s.sorted[w])) {
			return
		}
	}
}

// external
func (s *keyStable) Descend(x bool, pivot KV, iter func(KV) bool) {
	if !x {
		s.mu.Lock()
		defer s.mu.Unlock()
	}
	w := len(s.sorted)
	if w == 0 {
		return
	}
	var found bool
	if pivot.Key == "" {
		// start from largest key, like tx.go:576 says.
		s.ensureSorted()
	} else {
		// calls sort.Find(), which returns w = len(s.sorted) if not found
		w, found = s.findKeyString(pivot.Key)
	}
	if !found {
		w-- // so w is len(s.sorted) - 1, the last legal index.
	}
	for ; w >= 0; w-- {
		if !iter(s.kvAt(s.sorted[w])) {
			return
		}
	}
}

// external
func (s *keyStable) Scan(x bool, iter func(KV) bool) {
	if !x {
		s.mu.Lock()
		defer s.mu.Unlock()
	}
	s.ensureSorted()
	for _, slotIdx := range s.sorted {
		if !iter(s.kvAt(slotIdx)) {
			return
		}
	}
}

// external
func (s *keyStable) Reverse(x bool, iter func(KV) bool) {
	if !x {
		s.mu.Lock()
		defer s.mu.Unlock()
	}
	s.ensureSorted()
	for i := len(s.sorted) - 1; i >= 0; i-- {
		if !iter(s.kvAt(s.sorted[i])) {
			return
		}
	}
}

// test-only use by keystable_test.go, so does not need to lock mu.
func (s *keyStable) delKey(needle []byte) (found bool) {
	var w int // where the needle lives in s.sorted
	w, found = s.findKey(needle)
	if !found {
		return
	}
	deleted := s.sorted[w]
	s.removeSlotFromHeadmap(deleted)

	last := len(s.sorted) - 1
	if w < last {
		copy(s.sorted[w:], s.sorted[w+1:])
	}
	s.sorted = s.sorted[:last]
	s.sortedLen = len(s.sorted)
	return
}

// liveVers is the number of version records in chains (test only).
func (s *keyStable) liveVers() int {
	return s.nvers - len(s.free) - len(s.limbo)
}

// test/debugging only. does not lock mu.
func (s *keyStable) String() string {
	keys := "["
	for i := 0; i < s.nslots; i++ {
		keys += fmt.Sprintf("'%v', ", s.at(i))
	}
	keys += "]"
	return fmt.Sprintf("keyStable{\n\tkeys: %v\n\tsorted: %#v\n\tsortedDirty: %v\n}\n", keys, s.sorted, s.sortedDirty)
}

/*

linux with keyStable:  WITH THE FLUSH WORKER ON!

=== RUN   Test_Writes_Occuring_After_Bulk_Load_YogaDB

afterbulk_test.go:121 [pid 3422026] 2026-09-10 17:20:31.795255672 +0000 UTC after bulkload terminated with AllowReads: yogadb insert 620_198.5509284749 writes/sec
afterbulk_test.go:121 [pid 3420968] 2026-09-10 17:18:35.710861022 +0000 UTC after bulkload terminated with AllowReads: yogadb insert 614_811.3140495906 writes/sec
afterbulk_test.go:121 [pid 3409600] 2026-09-10 16:56:18.524389771 +0000 UTC after bulkload terminated with AllowReads: yogadb insert 614_871.7071904588 writes/sec

=== RUN   Test_Replacement_After_Bulk_Load_YogaDB

afterbulk_test.go:268 [pid 3409600] 2026-09-10 16:56:50.500138943 +0000 UTC after bulkload terminated with AllowReads: yogadb replacements: 156168.7063311166 writes/sec
afterbulk_test.go:268 [pid 3420968] 2026-09-10 17:19:07.808563604 +0000 UTC after bulkload terminated with AllowReads: yogadb replacements: 154378.33792037226 writes/sec
afterbulk_test.go:268 [pid 3422026] 2026-09-10 17:21:03.585589518 +0000 UTC after bulkload terminated with AllowReads: yogadb replacements: 155652.17542936638 writes/sec

linux with btree:
=== RUN   Test_Writes_Occuring_After_Bulk_Load_YogaDB
afterbulk_test.go:121 [pid 3408587] 2026-09-10 16:54:51.361718215 +0000 UTC after bulkload terminated with AllowReads: yogadb insert 244695.69555943864 writes/sec

=== RUN   Test_Replacement_After_Bulk_Load_YogaDB
afterbulk_test.go:268 [pid 3408587] 2026-09-10 16:55:22.887938873 +0000 UTC after bulkload terminated with AllowReads: yogadb replacements: 125743.61291149577 writes/sec


---------

// Performance improvements of keyStable versus tidwall.Btree, with background flush worker OFF!

linux, master so tidwall.Btree, no background flush!

=== RUN   Test_Writes_Occuring_After_Bulk_Load_YogaDB

afterbulk_test.go:127 [pid 3447216] 2026-09-10 18:05:25.571037641 +0000 UTC after bulkload terminated with AllowReads: yogadb insert 347489.31783522404 writes/sec
afterbulk_test.go:127 [pid 3448197] 2026-09-10 18:07:12.181517326 +0000 UTC after bulkload terminated with AllowReads: yogadb insert 361239.03865359817 writes/sec
afterbulk_test.go:127 [pid 3448970] 2026-09-10 18:08:32.350211851 +0000 UTC after bulkload terminated with AllowReads: yogadb insert 355542.4884051915 writes/sec

=== RUN   Test_Replacement_After_Bulk_Load_YogaDB

afterbulk_test.go:276 [pid 3447216] 2026-09-10 18:06:12.388077590 +0000 UTC after bulkload terminated with AllowReads: yogadb replacements: 78691.83666816386 writes/sec
afterbulk_test.go:276 [pid 3448197] 2026-09-10 18:07:59.627287917 +0000 UTC after bulkload terminated with AllowReads: yogadb replacements: 76119.42318910093 writes/sec
afterbulk_test.go:276 [pid 3448970] 2026-09-10 18:09:19.616095469 +0000 UTC after bulkload terminated with AllowReads: yogadb replacements: 78531.6417831247 writes/sec

------------------------
versus

branch: keystable, on darwin, NO flush worker.

=== RUN   Test_Writes_Occuring_After_Bulk_Load_YogaDB (keystable is 1.27x faster than Btree on darwin)

afterbulk_test.go:127 [pid 94944] 2026-09-10 18:30:12.328605000 +0000 UTC after bulkload terminated with AllowReads: yogadb insert 199659.24547906208 writes/sec
afterbulk_test.go:127 [pid 95065] 2026-09-10 18:32:25.581476000 +0000 UTC after bulkload terminated with AllowReads: yogadb insert 195350.39843514893 writes/sec

=== RUN   Test_Replacement_After_Bulk_Load_YogaDB (keystable is 1.10x faster than Btree on darwin)

afterbulk_test.go:276 [pid 94944] 2026-09-10 18:31:12.601705000 +0000 UTC after bulkload terminated with AllowReads: yogadb replacements: 68180.53187860642 writes/sec
afterbulk_test.go:276 [pid 95065] 2026-09-10 18:33:28.042795000 +0000 UTC after bulkload terminated with AllowReads: yogadb replacements: 65842.10609431572 writes/sec


branch: keystable, on linux, NO flush worker.

=== RUN   Test_Writes_Occuring_After_Bulk_Load_YogaDB  (keyStable is 1.67x faster than tidwall.Btree)

afterbulk_test.go:127 [pid 3451407] 2026-09-10 18:12:31.846136821 +0000 UTC after bulkload terminated with AllowReads: yogadb insert 579224.8673116597 writes/sec
afterbulk_test.go:127 [pid 3451921] 2026-09-10 18:13:18.923597476 +0000 UTC after bulkload terminated with AllowReads: yogadb insert 611722.5271822995 writes/sec
afterbulk_test.go:127 [pid 3452399] 2026-09-10 18:13:57.422257574 +0000 UTC after bulkload terminated with AllowReads: yogadb insert 598945.6145828298 writes/sec
afterbulk_test.go:127 [pid 3452874] 2026-09-10 18:14:33.402962839 +0000 UTC after bulkload terminated with AllowReads: yogadb insert 608296.0492488866 writes/sec
afterbulk_test.go:127 [pid 3453477] 2026-09-10 18:15:28.420317783 +0000 UTC after bulkload terminated with AllowReads: yogadb insert 604677.0311693986 writes/sec
afterbulk_test.go:127 [pid 3454160] 2026-09-10 18:16:39.211856161 +0000 UTC after bulkload terminated with AllowReads: yogadb insert 607372.3811374991 writes/sec
afterbulk_test.go:127 [pid 3455015] 2026-09-10 18:18:06.805850210 +0000 UTC after bulkload terminated with AllowReads: yogadb insert 604881.2055699311 writes/sec

=== RUN   Test_Replacement_After_Bulk_Load_YogaDB  (keyStable is 1.21x faster than tidwall.Btree)

afterbulk_test.go:276 [pid 3453477] 2026-09-10 18:16:12.188771876 +0000 UTC after bulkload terminated with AllowReads: yogadb replacements: 96030.38864593704 writes/sec
afterbulk_test.go:276 [pid 3454160] 2026-09-10 18:17:23.527680992 +0000 UTC after bulkload terminated with AllowReads: yogadb replacements: 95323.40862664096 writes/sec
afterbulk_test.go:276 [pid 3455015] 2026-09-10 18:18:50.992023927 +0000 UTC after bulkload terminated with AllowReads: yogadb replacements: 95488.230878552 writes/sec

// earlier measurements when flush worker was sometimes on:
// afterbulk_test.go tests:
//
// Linux:
// Test_Writes_Occuring_After_Bulk_Load_YogaDB 614_872 writes/sec  vs btree: 244_696 (keyStable is 2.5x faster)
// and... next runs were: 620K, 614K, 601K.
//
// Test_Replacement_After_Bulk_Load_YogaDB     156_169 writes/sec  vs btree: 125_744 (keyStable is 1.24x faster)
// and... next runs were: 155K, 153K, 155K writes/sec
//
// Darwin:
// Test_Writes_Occuring_After_Bulk_Load_YogaDB 154_688 writes/sec  vs btree: 113K writes/sec (keyStable is 1.36x faster)
// Test_Replacement_After_Bulk_Load_YogaDB     108_258 writes/sec  vs btree:  89K writes/sec (keyStable is 1.21x faster)

*/
