package yogadb

import (
	"math/bits"
	"sync"
	"sync/atomic"

	"github.com/cespare/xxhash/v2"
)

const (
	keyBloomInitialCapacity = 1 << 20
	keyBloomBitsPerKey      = 10
	keyBloomProbes          = 3
)

// keyBloom is safe for concurrent use: writers add keys and point reads
// test them at the same time (NEW_LOCKING.md). A test that starts after an
// add has returned sees the key. reset is not concurrent with anything.
type keyBloom struct {
	levels atomic.Pointer[[]*keyBloomLevel] // replaced, never changed in place
	growMu sync.Mutex                       // serializes adding a level
}

type keyBloomLevel struct {
	bits     []uint64 // read and written atomically
	mask     uint64
	capacity uint64
	count    atomic.Uint64
}

func newKeyBloom() *keyBloom {
	return &keyBloom{}
}

func (b *keyBloom) reset() {
	b.levels.Store(nil)
}

func (b *keyBloom) loadLevels() []*keyBloomLevel {
	if p := b.levels.Load(); p != nil {
		return *p
	}
	return nil
}

func (b *keyBloom) addString(key string) {
	h1, h2 := keyBloomHashes(key)
	if b.mayContainHashes(h1, h2) {
		return
	}
	b.addHashesKnownAbsent(h1, h2)
}

func (b *keyBloom) addStringKnownAbsent(key string) {
	h1, h2 := keyBloomHashes(key)
	b.addHashesKnownAbsent(h1, h2)
}

func (b *keyBloom) addHashesKnownAbsent(h1, h2 uint64) {
	levels := b.loadLevels()
	if n := len(levels); n == 0 || levels[n-1].count.Load() >= levels[n-1].capacity {
		levels = b.grow()
	}
	levels[len(levels)-1].addHashes(h1, h2)
}

// keyBloomAdderRun is how many keys a keyBloomAdder adds before it counts
// them.
const keyBloomAdderRun = 256

// keyBloomAdder adds keys known to be absent, like addHashesKnownAbsent,
// but counts them in its level once for a run of keyBloomAdderRun (or at
// done), not once per key: workers adding a batch's keys at once all
// updated the one counter, and spent most of their time waiting for its
// cache line. A level may then take up to a run per adder more keys than
// its capacity before the next level starts. One per goroutine.
type keyBloomAdder struct {
	b     *keyBloom
	level *keyBloomLevel
	n     uint64 // added to level, not yet counted
}

func (a *keyBloomAdder) add(h1, h2 uint64) {
	levels := a.b.loadLevels()
	if n := len(levels); n == 0 || levels[n-1].count.Load() >= levels[n-1].capacity {
		levels = a.b.grow()
	}
	l := levels[len(levels)-1]
	if l != a.level {
		a.done()
		a.level = l
	}
	l.setHashes(h1, h2)
	if a.n++; a.n == keyBloomAdderRun {
		a.done()
	}
}

// done counts the keys added.
func (a *keyBloomAdder) done() {
	if a.level != nil && a.n > 0 {
		a.level.count.Add(a.n)
	}
	a.n = 0
}

// grow adds a level if the last one is full, and returns the levels.
func (b *keyBloom) grow() []*keyBloomLevel {
	b.growMu.Lock()
	defer b.growMu.Unlock()
	levels := b.loadLevels()
	n := len(levels)
	if n > 0 && levels[n-1].count.Load() < levels[n-1].capacity {
		return levels // someone else added it
	}
	capacity := uint64(keyBloomInitialCapacity)
	if n > 0 {
		capacity = levels[n-1].capacity << 1
	}
	next := make([]*keyBloomLevel, n+1)
	copy(next, levels)
	next[n] = newKeyBloomLevel(capacity)
	b.levels.Store(&next)
	return next
}

func (b *keyBloom) mayContainString(key string) bool {
	if b == nil {
		return false
	}
	levels := b.loadLevels()
	if len(levels) == 0 {
		return false
	}
	h1, h2 := keyBloomHashes(key)
	for _, l := range levels {
		if l.mayContainHashes(h1, h2) {
			return true
		}
	}
	return false
}

func (b *keyBloom) mayContainHashes(h1, h2 uint64) bool {
	for _, l := range b.loadLevels() {
		if l.mayContainHashes(h1, h2) {
			return true
		}
	}
	return false
}

func newKeyBloomLevel(capacity uint64) *keyBloomLevel {
	if capacity == 0 {
		capacity = 1
	}
	bitCount := capacity * keyBloomBitsPerKey
	if bitCount < 64 {
		bitCount = 64
	}
	bitCount = uint64(1) << bits.Len64(bitCount-1)
	return &keyBloomLevel{
		bits:     make([]uint64, bitCount>>6),
		mask:     bitCount - 1,
		capacity: capacity,
	}
}

func keyBloomHashes(key string) (uint64, uint64) {
	h1 := xxhash.Sum64String(key)
	h2 := bits.RotateLeft64(h1, 31) ^ 0x9e3779b97f4a7c15
	return h1, h2 | 1
}

func (l *keyBloomLevel) addHashes(h1, h2 uint64) {
	l.setHashes(h1, h2)
	l.count.Add(1)
}

// setHashes sets the key's bits, without counting it.
func (l *keyBloomLevel) setHashes(h1, h2 uint64) {
	for i := uint64(0); i < keyBloomProbes; i++ {
		bit := (h1 + i*h2) & l.mask
		w, m := &l.bits[bit>>6], uint64(1)<<(bit&63)
		if atomic.LoadUint64(w)&m == 0 {
			atomic.OrUint64(w, m)
		}
	}
}

func (l *keyBloomLevel) mayContainHashes(h1, h2 uint64) bool {
	for i := uint64(0); i < keyBloomProbes; i++ {
		bit := (h1 + i*h2) & l.mask
		if atomic.LoadUint64(&l.bits[bit>>6])&(uint64(1)<<(bit&63)) == 0 {
			return false
		}
	}
	return true
}
