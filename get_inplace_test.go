package yogadb

import (
	"bytes"
	"fmt"
	"sort"
	"testing"
	"time"
)

// Audit finding: once the data outgrows the interval cache, a random Get
// cost ~5-10us: every miss decoded the WHOLE slotted page (one string per
// key, a KV slice, per-entry metadata - ~150+ allocations for 21B keys),
// installed it in the cache, and evicted another page to make room, all to
// return one value. A point Get that misses a full cache must instead
// search the page bytes in place and materialize only the matching KV.
func TestGetCacheMissDoesNotDecodeWholePage(t *testing.T) {
	if SessionDebug {
		t.Skip("SessionDebug's owner check allocates")
	}
	fs, dir := newTestFS(t)
	db, err := OpenFlexDB(dir, &Config{FS: fs, OmitMemWalFsync: true, CacheMB: 1, DisableBackgroundFlush: true})
	panicOn(err)
	defer db.Close()

	keys := generateBenchKeysNseed(1_000_000, 7)
	b := db.sess().NewBatch()
	for _, k := range keys {
		panicOn(b.SetBytes(k, k, 0))
	}
	_, err = b.Commit(false)
	panicOn(err)
	db.AllowReads()

	// Warm the cache to capacity so later misses would have to evict.
	for i := 0; i < len(keys); i += 50 {
		mustGet(t, db, string(keys[i]), string(keys[i]))
	}

	i := 0
	t0 := time.Now()
	allocs := testing.AllocsPerRun(5000, func() {
		k := keys[(i*7919)%len(keys)]
		i++
		v, found, _, _, err := db.sess().Get(string(k))
		if err != nil || !found || string(v) != string(k) {
			t.Fatalf("bad get %q: found=%v err=%v", k, found, err)
		}
	})
	t.Logf("cache-miss Get: %.1f allocs/op, %v/op", allocs, time.Since(t0)/5001)
	// A Get must allocate its key conversion and returned value, plus at most
	// a couple of small temporaries; never one allocation per page entry.
	if allocs > 6 {
		t.Fatalf("cache-miss Get allocates %.1f times per op; want <= 6 (whole-page decode?)", allocs)
	}

	// Absent keys must also be found absent without decoding.
	absent := generateBenchKeysNseed(1000, 8)
	for _, k := range absent {
		_, found, _, _, err := db.sess().Get(string(k) + "~absent")
		panicOn(err)
		if found {
			t.Fatalf("absent key found")
		}
	}
}

func TestSlottedPageFindMatchesDecode(t *testing.T) {
	var seed [32]byte
	seed[0] = 42
	rng := newPRNG(seed)
	randKV := func(key string, hlc HLC) KV {
		kv := KV{Key: key, Hlc: hlc}
		switch rng.pseudoRandNonNegInt64Range(7) {
		case 0: // tombstone
			kv.Vptr.Length = rawVlenTombstone
		case 1: // nil value, maybe vtyp
			kv.Vptr.Offset = uint64(rng.pseudoRandNonNegInt64Range(3))
		case 2: // value == key
			kv = valueIsKeyKV(key, hlc)
		case 3: // VPtr, no vtyp
			kv.Vptr = VPtr{Offset: uint64(rng.pseudoRandNonNegInt64Range(1 << 30)), Length: 65 + uint64(rng.pseudoRandNonNegInt64Range(1000))}
		case 4: // VPtr + vtyp
			kv.Vptr = VPtr{Offset: uint64(rng.pseudoRandNonNegInt64Range(1 << 30)), Length: 65 + uint64(rng.pseudoRandNonNegInt64Range(1000))}
			kv.Value = make([]byte, 8)
			putUint64(kv.Value, 1+uint64(rng.pseudoRandNonNegInt64Range(1000)))
		default: // inline value, maybe vtyp
			n := 1 + int(rng.pseudoRandNonNegInt64Range(64))
			kv.Value = make([]byte, n)
			for i := range kv.Value {
				kv.Value[i] = byte(rng.pseudoRandNonNegInt64Range(256))
			}
			kv.Vptr.Length = uint64(n)
			kv.Vptr.Offset = uint64(rng.pseudoRandNonNegInt64Range(2)) * uint64(1+rng.pseudoRandNonNegInt64Range(1<<20))
		}
		return kv
	}
	for iter := 0; iter < 400; iter++ {
		n := 1 + int(rng.pseudoRandNonNegInt64Range(60))
		var kvs []KV
		for i := 0; i < n; i++ {
			kvs = append(kvs, randKV(fmt.Sprintf("k%05d", i*3), HLC(1000+rng.pseudoRandNonNegInt64Range(500))))
		}
		unsorted := int(rng.pseudoRandNonNegInt64Range(6))
		for u := 0; u < unsorted; u++ { // appended overwrites/inserts, out of order
			j := int(rng.pseudoRandNonNegInt64Range(int64(n)))
			key := kvs[j].Key
			if rng.pseudoRandNonNegInt64Range(3) == 0 {
				key = fmt.Sprintf("k%05d", j*3+1) // new key
			}
			kvs = append(kvs, randKV(key, HLC(1000+rng.pseudoRandNonNegInt64Range(500))))
		}
		target := 0
		if rng.pseudoRandNonNegInt64Range(2) == 0 {
			target = slottedPageMaxSize
		}
		page := slottedPageEncodeInto(kvs, uint8(unsorted), target)

		// Reference: what the cache loader produces.
		ref, _, err := slottedPageDecode(page)
		panicOn(err)
		if unsorted > 0 {
			sort.SliceStable(ref, func(i, j int) bool { return kvLess(ref[i], ref[j]) })
			ref, _ = intervalCacheDedup(ref)
		}
		fce := &intervalCacheEntry{kvs: ref, count: len(ref)}

		for probe := 0; probe < n*3+3; probe++ {
			key := fmt.Sprintf("k%05d", probe)
			got, found, err := slottedPageFind(page, key)
			panicOn(err)
			idx, ok := intervalCacheEntryFindKeyGE(fce, key)
			if ok != found {
				t.Fatalf("iter %d key %q: found=%v want %v", iter, key, found, ok)
			}
			if !ok {
				continue
			}
			want := ref[idx]
			if got.Key != want.Key || got.Hlc != want.Hlc || got.Vptr != want.Vptr ||
				!bytes.Equal(got.Value, want.Value) || (got.Value == nil) != (want.Value == nil) {
				t.Fatalf("iter %d key %q:\n got %#v\nwant %#v", iter, key, got, want)
			}
		}
		// Corruption must be detected, as slottedPageDecode detects it.
		bad := append([]byte(nil), page...)
		bad[slottedPageHeaderSize+5] ^= 0x40
		if _, _, err := slottedPageFind(bad, "k00000"); err == nil {
			if _, _, derr := slottedPageDecode(bad); derr != nil {
				t.Fatalf("iter %d: corrupted page accepted by find but rejected by decode: %v", iter, derr)
			}
		}
	}
}

// Concurrent point lookups served in place (cache full) while a writer
// overwrites and flushes pages. Run under -race.
func TestGetInPlaceConcurrentWithFlush(t *testing.T) {
	fs, dir := newTestFS(t)
	db, err := OpenFlexDB(dir, &Config{FS: fs, OmitMemWalFsync: true, CacheMB: 1})
	panicOn(err)
	defer db.Close()
	keys := generateBenchKeysNseed(300_000, 9)
	b := db.sess().NewBatch()
	for _, k := range keys {
		panicOn(b.SetBytes(k, k, 0))
	}
	_, err = b.Commit(false)
	panicOn(err)
	db.AllowReads()

	done := make(chan struct{})
	errs := make(chan error, 8)
	for r := 0; r < 4; r++ {
		go func(r int) {
			for i := r; ; i += 4 {
				select {
				case <-done:
					errs <- nil
					return
				default:
				}
				k := string(keys[(i*7919)%len(keys)])
				v, found, _, _, err := db.sess().Get(k)
				if err != nil || !found || (string(v) != k && string(v) != k+"!") {
					errs <- fmt.Errorf("get %q: found=%v v=%q err=%v", k, found, v, err)
					return
				}
			}
		}(r)
	}
	for i := 0; i < 20_000; i++ {
		k := string(keys[(i*104729)%len(keys)])
		_, err := db.sess().Put(k, []byte(k+"!"), 0)
		panicOn(err)
		if i%2000 == 0 {
			panicOn(db.sess().Sync())
		}
	}
	panicOn(db.sess().Sync())
	close(done)
	for r := 0; r < 4; r++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
}
