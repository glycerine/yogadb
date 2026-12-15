package yogadb

import "testing"

// TestGetMissInEmptyLowerIsFast: with every key in the memtables and the
// lower layer one empty interval, a Get of an absent key is answered
// with no stripe, after the first loads the interval's cache entry. The
// empty interval's entry had no published view, so each such Get took
// the stripe and read the memtables twice (unified_bench's random read
// without checkpoints: 905K of 1M Gets).
func TestGetMissInEmptyLowerIsFast(t *testing.T) {
	db := memOrderOpen(t)
	defer db.Close()
	for i := 0; i < 1000; i++ {
		mustPut(t, db, memOrderKey(2*i), "v")
	}
	// The first miss loads the empty interval's cache entry.
	db.sess().Get(memOrderKey(-1))
	s0 := db.stripeReads.Load()
	for i := 0; i < 1000; i++ {
		if _, found, _, _, err := db.sess().Get(memOrderKey(2*i + 1)); err != nil || found {
			t.Fatalf("Get of absent key %d: found %v err %v", 2*i+1, found, err)
		}
		if _, found, _, _, err := db.sess().Get(memOrderKey(2 * i)); err != nil || !found {
			t.Fatalf("Get of key %d: found %v err %v", 2*i, found, err)
		}
	}
	if s := db.stripeReads.Load() - s0; s != 0 {
		t.Fatalf("%d of 2000 Gets read under a stripe, want 0", s)
	}
}
