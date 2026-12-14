package yogadb

import (
	"fmt"
	"math/rand"
	"testing"
)

// checkSlotHeads: every slot in the index has the head its entry has, and
// an ordered read (slotAt) reads what a point read (getH) reads.
func checkSlotHeads(t *testing.T, s *keyStable, when string) {
	t.Helper()
	ix := s.ix.Load()
	if ix == nil {
		return
	}
	for slot := 0; slot < s.nslots; slot++ {
		sl := s.slot(slot)
		en := &ix.ents[sl.ent]
		if en.slot1.Load() != int32(slot+1) {
			continue // removed
		}
		if sl.head.Load() != en.head.Load() {
			t.Fatalf("%s: slot %d head %d, its entry's %d", when, slot, sl.head.Load(), en.head.Load())
		}
		kv, ok := s.slotAt(slot, hlcLatest, true)
		pkv, pok := s.getH(sl.key, sl.hash, true)
		if ok != pok || kv.Key != pkv.Key || string(kv.Value) != string(pkv.Value) {
			t.Fatalf("%s: slot %d reads %q=%q %v by slot, %q=%q %v by key", when, slot, kv.Key, kv.Value, ok, pkv.Key, pkv.Value, pok)
		}
	}
}

// TestKeyStableSlotHeads: through new keys, overwrites, index rebuilds,
// removals and a clear, each slot's head stays its index entry's.
func TestKeyStableSlotHeads(t *testing.T) {
	s := newKeyStable(0)
	rng := rand.New(rand.NewSource(7))
	for round := 0; round < 3; round++ {
		for i := 0; i < 5000; i++ {
			k := fmt.Sprintf("k%05d", rng.Intn(3000))
			s.set(KV{Key: k, Value: []byte(fmt.Sprintf("%s-%d-%d", k, round, i)), Hlc: HLC(round*10000 + i + 1)}, true)
			if i%997 == 0 {
				checkSlotHeads(t, s, fmt.Sprintf("round %d put %d", round, i))
			}
		}
		checkSlotHeads(t, s, fmt.Sprintf("round %d", round))
		for i := 0; i < 50; i++ {
			s.removeSlotFromHeadmap(rng.Intn(s.nslots))
		}
		checkSlotHeads(t, s, fmt.Sprintf("round %d removals", round))
		s.clear(true)
		checkSlotHeads(t, s, "cleared")
	}
}
