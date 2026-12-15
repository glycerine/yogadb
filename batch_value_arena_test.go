package yogadb

import (
	"fmt"
	"math/rand"
	"runtime"
	"testing"
)

// TestBatch_VLOGValueBuffersReused: a batch copies each value into a
// buffer of its own, which the commit writes to the VLOG; after that the
// buffer is referenced by nothing. Allocating a new one for every batch
// (unified_bench batch_write builds a new Batch for each 8000 keys) cost
// the copy page faults and zeroing: 0.21s of batch_write's 1.46s was that
// memmove. Batches whose values all go to the VLOG reuse the buffers, so
// building one allocates for its keys and entries, not for its values.
// (Only building is measured: the commit's memtable grows as it fills.)
func TestBatch_VLOGValueBuffersReused(t *testing.T) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true, OmitMemWalFsync: true})
	rng := rand.New(rand.NewSource(4))
	const perBatch = 4000
	valLen := bigLen(256)
	vals := make([][]byte, 64)
	for i := range vals {
		vals[i] = repeatTail64(rng, valLen)
	}
	keys := make([][]byte, 0, 20*perBatch)
	for i := 0; i < cap(keys); i++ {
		keys = append(keys, []byte(fmt.Sprintf("k%015d", i)))
	}
	k := 0
	var building uint64 // bytes allocated while building batches
	commit := func() {
		var a, b runtime.MemStats
		runtime.ReadMemStats(&a)
		bt := db.sess().NewBatch()
		for i := 0; i < perBatch; i++ {
			panicOn(bt.SetBytes(keys[k], vals[k%len(vals)], 0))
			k++
		}
		runtime.ReadMemStats(&b)
		building += b.TotalAlloc - a.TotalAlloc
		_, err := bt.Commit(false)
		panicOn(err)
	}
	for i := 0; i < 4; i++ { // warm up: hints, scratch
		commit()
	}
	building = 0
	const batches = 8
	for i := 0; i < batches; i++ {
		commit()
	}
	perKey := float64(building) / float64(batches*perBatch)
	t.Logf("building a batch allocated %.0f B per key (values of %d B)", perKey, valLen)
	if perKey > float64(valLen)/2 {
		t.Fatalf("building a batch allocated %.0f B per key, values of %d B: want their buffers reused (<= %d)", perKey, valLen, valLen/2)
	}
}

// TestBatch_ReusedValueBuffersKeepValues: after a batch's value buffers
// are given back and refilled by later batches, every value committed
// before still reads back as it was, from the memtable (by Get and by
// an iterator) and after a flush. Batches mixing inline values, which the
// memtable holds, with VLOG values keep their buffers.
func TestBatch_ReusedValueBuffersKeepValues(t *testing.T) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	rng := rand.New(rand.NewSource(5))
	want := map[string][]byte{}
	k := 0
	for round := 0; round < 12; round++ {
		b := db.sess().NewBatch()
		for i := 0; i < 1500; i++ {
			var v []byte
			switch {
			case round%3 == 2 && i%5 == 0: // some batches have inline values
				v = make([]byte, 1+rng.Intn(vlogInlineThreshold))
			default:
				v = make([]byte, bigLen(65)+rng.Intn(400))
			}
			rng.Read(v)
			key := fmt.Sprintf("k%08d", k)
			k++
			panicOn(b.SetBytes([]byte(key), v, 0))
			want[key] = v
		}
		_, err := b.Commit(round%2 == 0)
		panicOn(err)
	}
	check := func(when string) {
		t.Helper()
		for key, v := range want {
			got, ok, _, _, err := db.sess().Get(key)
			if err != nil || !ok || string(got) != string(v) {
				t.Fatalf("%s: Get(%q) = %d bytes, found %v, err %v; want the %d bytes committed", when, key, len(got), ok, err, len(v))
			}
		}
		n := 0
		db.sess().View(func(ro *ReadOnlyTx) error {
			it := ro.NewIter()
			defer it.Close()
			for it.SeekFirst(); it.Valid(); it.Next() {
				got, _, _, err := it.FetchV()
				if err != nil || string(got) != string(want[it.Key()]) {
					t.Fatalf("%s: iterator %q: %d bytes, err %v; want the %d bytes committed", when, it.Key(), len(got), err, len(want[it.Key()]))
				}
				n++
			}
			return nil
		})
		if n != len(want) {
			t.Fatalf("%s: iterator saw %d keys, want %d", when, n, len(want))
		}
	}
	check("in the memtable")
	panicOn(db.sess().Sync())
	check("after a flush")
}
