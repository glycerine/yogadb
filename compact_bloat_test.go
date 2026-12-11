package yogadb

import (
	"fmt"
	"testing"
)

// Audit finding: with value==key data (e.g. 21B/21B), VacuumKV made the
// KV file ~1.75x BIGGER (35M -> 62M at 1M keys). Cause: slotted pages
// store value==key compactly (slottedValInfoValueIsKey, value bytes
// omitted), but slottedPageDecode materializes Value as a separate copy,
// and the encoder only recognized the compact form when Value's pointer
// aliased Key. So every page rewrite (VacuumKV, normal flush merges)
// silently expanded the compact form into full value bytes.

func TestSlottedPageReencodeKeepsValueIsKeyCompact(t *testing.T) {
	kvs := make([]KV, 0, 32)
	for i := 0; i < 32; i++ {
		kvs = append(kvs, valueIsKeyKV(fmt.Sprintf("key-%015d", i), HLC(1000+i)))
	}
	page1 := slottedPageEncode(kvs)
	dec, _, err := slottedPageDecode(page1)
	panicOn(err)
	page2 := slottedPageEncode(dec)
	if len(page2) != len(page1) {
		t.Fatalf("re-encoding a decoded value==key page changed size: %d -> %d", len(page1), len(page2))
	}
	// A value with identical bytes (but separate memory) must also be compact.
	sep := []KV{{Key: "abcdefghijklmnopqrstu", Value: []byte("abcdefghijklmnopqrstu"), Vptr: VPtr{Length: 21}, Hlc: 5}}
	if got, want := len(slottedPageEncode(sep)), len(slottedPageEncode([]KV{valueIsKeyKV("abcdefghijklmnopqrstu", 5)})); got != want {
		t.Fatalf("value equal to key (non-aliased) not stored compactly: %d vs %d", got, want)
	}
}

func testVacuumKVDoesNotGrowValueIsKey(t *testing.T, bulk bool) {
	fs, dir := newTestFS(t)
	db, err := OpenFlexDB(dir, &Config{FS: fs, OmitMemWalFsync: true})
	panicOn(err)
	defer db.Close()
	if !bulk {
		db.AllowReads()
	}
	keys := generateBenchKeysNseed(50_000, 3)
	b := db.NewBatch()
	for i, k := range keys {
		panicOn(b.SetBytes(k, k, 0))
		if (i+1)%5000 == 0 {
			_, err := b.Commit(false)
			panicOn(err)
			b = db.NewBatch()
		}
	}
	_, err = b.Commit(false)
	panicOn(err)
	panicOn(db.Sync())
	db.AllowReads()

	st, err := db.VacuumKV()
	panicOn(err)
	t.Logf("bulk=%v VacuumKV: %v", bulk, st)
	if st.NewFileSize > st.OldFileSize {
		t.Fatalf("bulk=%v: VacuumKV grew the KV file: %d -> %d", bulk, st.OldFileSize, st.NewFileSize)
	}
	// A second vacuum of an already-compact file must not grow it either.
	st2, err := db.VacuumKV()
	panicOn(err)
	if st2.NewFileSize > st.NewFileSize {
		t.Fatalf("bulk=%v: second VacuumKV grew the KV file: %d -> %d", bulk, st.NewFileSize, st2.NewFileSize)
	}
	for i := 0; i < len(keys); i += 997 {
		mustGet(t, db, string(keys[i]), string(keys[i]))
	}
}

func TestVacuumKVDoesNotGrowValueIsKey_Bulk(t *testing.T) {
	testVacuumKVDoesNotGrowValueIsKey(t, true)
}

func TestVacuumKVDoesNotGrowValueIsKey_Online(t *testing.T) {
	testVacuumKVDoesNotGrowValueIsKey(t, false)
}

// Audit finding: compaction of a 1M x 256B dataset took 13-17s and
// reclaimed nothing. VacuumVLOG unconditionally copied every live value
// into a new VLOG and rewrote every interval, even with zero garbage.
// With nothing dead, it must be a cheap no-op.
func TestVacuumVLOGNoGarbageIsNoop(t *testing.T) {
	fs, dir := newTestFS(t)
	db, err := OpenFlexDB(dir, &Config{FS: fs, OmitMemWalFsync: true})
	panicOn(err)
	defer db.Close()
	keys := generateBenchKeysNseed(20_000, 4)
	val := func(i int) []byte {
		v := []byte(fmt.Sprintf(`{"i":%d,"pad":"%0200d"}`, i, i))
		return v
	}
	b := db.NewBatch()
	for i, k := range keys {
		panicOn(b.SetBytes(k, val(i), 0))
	}
	_, err = b.Commit(false)
	panicOn(err)
	db.AllowReads()

	// The random-order load leaves values out of key order: the first
	// VacuumVLOG reclaims nothing but lays them out in key order (for scan
	// readahead). A garbage-free, key-ordered VLOG is then a no-op.
	st, err := db.VacuumVLOG()
	panicOn(err)
	if st.BytesReclaimed != 0 || st.EntriesCopied != int64(len(keys)) {
		t.Fatalf("first VacuumVLOG (reorder only) should copy all %d entries and reclaim 0: %v", len(keys), st)
	}
	st, err = db.VacuumVLOG()
	panicOn(err)
	t.Logf("VacuumVLOG no-garbage: %v", st)
	if st.EntriesCopied != 0 || st.IntervalsRewritten != 0 {
		t.Fatalf("VacuumVLOG with no garbage copied %d entries / rewrote %d intervals; want 0/0",
			st.EntriesCopied, st.IntervalsRewritten)
	}
	if st.NewVLOGSize != st.OldVLOGSize {
		t.Fatalf("VacuumVLOG no-garbage changed VLOG size %d -> %d", st.OldVLOGSize, st.NewVLOGSize)
	}

	// Now create garbage: overwrite half the keys with new values.
	for i := 0; i < len(keys); i += 2 {
		_, err := db.Put(string(keys[i]), val(i+1_000_000), 0)
		panicOn(err)
	}
	panicOn(db.Sync())
	st, err = db.VacuumVLOG()
	panicOn(err)
	t.Logf("VacuumVLOG with garbage: %v", st)
	if st.BytesReclaimed <= 0 || st.EntriesCopied != int64(len(keys)) {
		t.Fatalf("VacuumVLOG with garbage should reclaim and copy all %d live entries: %v", len(keys), st)
	}
	for i, k := range keys {
		want := val(i)
		if i%2 == 0 {
			want = val(i + 1_000_000)
		}
		if i%101 == 0 {
			mustGet(t, db, string(k), string(want))
		}
	}
}
