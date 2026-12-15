package yogadb

import (
	"bytes"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/glycerine/vfs"
)

var errMemWALWriteForTest = errors.New("injected memwal write failure")

type failWriteAtFileForTest struct {
	vfs.File
	failWriteAt bool
}

func (f *failWriteAtFileForTest) WriteAt(p []byte, off int64) (int, error) {
	if f.failWriteAt {
		return 0, errMemWALWriteForTest
	}
	return f.File.WriteAt(p, off)
}

// ====================== Helpers ======================

const iterBenchKeyCount = 100_000

// generateBenchKeys creates iterBenchKeyCount unique keys using prng.NewCallID().
func generateBenchKeys() [][]byte {
	var seed [32]byte
	prng := newPRNG(seed)
	keys := make([][]byte, 0, iterBenchKeyCount)
	dup := make(map[string]bool, iterBenchKeyCount)
	for len(keys) < iterBenchKeyCount {
		cid := prng.NewCallID()
		if dup[cid] {
			continue
		}
		dup[cid] = true
		keys = append(keys, []byte(cid))
	}
	return keys
}

func openTestDB(t *testing.T, cfg *Config) (*FlexDB, vfs.FS) {
	t.Helper()

	// get the real filesystem, or a mock.
	fs, dir := newTestFS(t)
	if cfg == nil {
		cfg = &Config{}
	}
	cfg.FS = fs
	//vv("openTestDB has fs = '%#v'", fs)

	db, err := OpenFlexDB(dir, cfg)
	if err != nil {
		//vv("err = '%v'", err)
		t.Fatalf("OpenFlexDB: %v", err)
	}
	db.AllowReads()
	t.Cleanup(func() { db.Close() })

	return db, fs
}

func openTestDBreportSize(t *testing.T, cfg *Config) *FlexDB {
	t.Helper()
	fs, dir := newTestFS(t)
	if cfg == nil {
		cfg = &Config{}
	}
	cfg.FS = fs
	db, err := OpenFlexDB(dir, cfg)
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	db.AllowReads()
	t.Cleanup(func() {
		alwaysPrintf("%v end of test, YogaDB DirSize='%v'", t.Name(), mustDirSize(fs, dir))
		db.Close()
	})
	return db
}

func openTestDBAt(fs vfs.FS, t *testing.T, dir string, cfg *Config) *FlexDB {
	t.Helper()
	if cfg == nil {
		cfg = &Config{}
	}
	cfg.FS = fs
	db, err := OpenFlexDB(dir, cfg)
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	db.AllowReads()
	return db
}

func mustPut(t *testing.T, db *FlexDB, key, value string) {
	t.Helper()
	if _, err := db.sess().Put(key, []byte(value), 0); err != nil {
		t.Fatalf("Put(%q, %q): %v", key, value, err)
	}
}

func mustPutVtyp(t *testing.T, db *FlexDB, key, value string, vtyp uint64) {
	t.Helper()
	if _, err := db.sess().Put(key, []byte(value), vtyp); err != nil {
		t.Fatalf("Put(%q, %q, %v): %v", key, value, vtyp, err)
	}
}

func mustDelete(t *testing.T, db *FlexDB, key string) {
	t.Helper()
	if err := db.sess().Delete(key); err != nil {
		t.Fatalf("Delete(%q): %v", key, err)
	}
}

func mustGet(t *testing.T, db *FlexDB, key, wantValue string) {
	t.Helper()
	db.AllowReads()
	val, ok, _, _, err := db.sess().Get(key)
	if err != nil {
		t.Fatalf("Get(%q): %v", key, err)
	}
	if !ok {
		t.Fatalf("Get(%q): not found (want %q)", key, wantValue)
	}
	if string(val) != wantValue {
		t.Fatalf("Get(%q) = %q, want %q", key, val, wantValue)
	}
}

func mustNotGet(t *testing.T, db *FlexDB, key string) {
	t.Helper()
	db.AllowReads()
	val, ok, _, _, err := db.sess().Get(key)
	if err != nil {
		t.Fatalf("Get(%q): %v", key, err)
	}
	if ok {
		t.Fatalf("Get(%q) = %q, want not found", key, val)
	}
}

func mustMiss(t *testing.T, db *FlexDB, key string) {
	t.Helper()
	db.AllowReads()
	val, ok, vtyp, _, err := db.sess().Get(key)
	_ = vtyp
	if err != nil {
		t.Fatalf("Get(%q): %v", key, err)
	}
	if ok {
		t.Fatalf("Get(%q) = %q, want miss", key, val)
	}
}

func firstFlexSpaceAnchor(t *testing.T, db *FlexDB) (*dbAnchor, uint64) {
	t.Helper()
	return nthFlexSpaceAnchor(t, db, 0)
}

func nthFlexSpaceAnchor(t *testing.T, db *FlexDB, want int) (*dbAnchor, uint64) {
	t.Helper()

	seen := 0
	for node := db.tree.leafHead; node != nil; node = node.next {
		nh := memSparseIndexTreeHandler{node: node}
		memSparseIndexTreeHandlerInfoUpdate(&nh)
		for i := 0; i < node.count; i++ {
			a := node.anchors[i]
			if a == nil || a.psize == 0 {
				continue
			}
			if seen == want {
				return a, uint64(a.loff + nh.shift)
			}
			seen++
		}
	}
	t.Fatalf("FlexSpace anchor %d not found; only saw %d anchors", want, seen)
	return nil, 0
}

func discardAllIntervalCacheForTest(db *FlexDB) {
	for node := db.tree.leafHead; node != nil; node = node.next {
		for i := 0; i < node.count; i++ {
			anchor := node.anchors[i]
			if anchor == nil {
				continue
			}
			if fce := anchor.loadFce(); fce != nil {
				fce.anchor = nil
				anchor.storeFce(nil)
			}
		}
	}
	for i := range db.cache.partitions {
		p := &db.cache.partitions[i]
		p.mu.Lock()
		p.tick = nil
		p.size = 0
		p.mu.Unlock()
	}
}

func corruptFirstFlexSpaceIntervalCRC(t *testing.T, db *FlexDB) {
	t.Helper()

	anchor, absLoff := firstFlexSpaceAnchor(t, db)

	buf := make([]byte, anchor.psize)
	n, _, err := db.ff.ReadFragmentation(buf, absLoff, uint64(anchor.psize))
	if err != nil {
		t.Fatalf("ReadFragmentation anchor loff=%d psize=%d: %v", absLoff, anchor.psize, err)
	}
	if n != int(anchor.psize) {
		t.Fatalf("ReadFragmentation anchor loff=%d read %d bytes, want %d", absLoff, n, anchor.psize)
	}
	if len(buf) < slottedPageCRCSize {
		t.Fatalf("anchor psize=%d too small to corrupt CRC", len(buf))
	}
	buf[len(buf)-1] ^= 0x80
	if err := db.ff.Overwrite(buf, absLoff, uint64(len(buf))); err != nil {
		t.Fatalf("Overwrite corrupted interval loff=%d psize=%d: %v", absLoff, len(buf), err)
	}
	discardAllIntervalCacheForTest(db)
}

// ====================== Tests ======================

func TestFlexDB_WriteValidationRejectsEmptyKeysEverywhere(t *testing.T) {
	wantErr := func(t *testing.T, name string, err error) {
		t.Helper()
		if !errors.Is(err, ErrKeyEmpty) {
			t.Fatalf("%s error = %v, want ErrKeyEmpty", name, err)
		}
	}

	t.Run("direct put", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		_, err := db.sess().Put("", []byte("value"), 0)
		wantErr(t, "Put", err)
	})

	t.Run("direct delete", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		wantErr(t, "Delete", db.sess().Delete(""))
	})

	t.Run("batch set", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		batch := db.sess().NewBatch()
		wantErr(t, "Batch.Set", batch.Set("", []byte("value"), 0))
	})

	t.Run("batch set bytes", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		batch := db.sess().NewBatch()
		wantErr(t, "Batch.SetBytes", batch.SetBytes(nil, []byte("value"), 0))
	})

	t.Run("batch delete", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		batch := db.sess().NewBatch()
		batch.Delete("")
		_, err := batch.Commit(false)
		wantErr(t, "Batch.Delete Commit", err)
	})

	t.Run("write tx put", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		err := db.sess().Update(func(tx *WriteTx) error {
			_, err := tx.Put("", []byte("value"), 0)
			return err
		})
		wantErr(t, "WriteTx.Put", err)
	})

	t.Run("write tx delete", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		err := db.sess().Update(func(tx *WriteTx) error {
			return tx.Delete("")
		})
		wantErr(t, "WriteTx.Delete", err)
	})

	t.Run("merge", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		called := false
		err := db.sess().Merge("", func(oldVal []byte, exists bool, oldVtyp uint64) ([]byte, bool, bool, uint64) {
			called = true
			return []byte("value"), true, false, oldVtyp
		})
		wantErr(t, "Merge", err)
		if called {
			t.Fatal("Merge callback was called for an invalid key")
		}
	})
}

// TestFlexDB_BasicMemtable tests Put/Get while data is still in memtable.
func TestFlexDB_BasicMemtable(t *testing.T) {
	db, _ := openTestDB(t, nil)

	mustPut(t, db, "hello", "world")
	mustGet(t, db, "hello", "world")
	mustMiss(t, db, "missing")
}

// TestFlexDB_Update tests that a second Put replaces the first.
func TestFlexDB_Update(t *testing.T) {
	db, _ := openTestDB(t, nil)

	mustPut(t, db, "key", "val1")
	mustGet(t, db, "key", "val1")

	mustPut(t, db, "key", "val2")
	mustGet(t, db, "key", "val2")
}

// TestFlexDB_Delete tests deletion via tombstone.
func TestFlexDB_Delete(t *testing.T) {
	db, _ := openTestDB(t, nil)

	mustPut(t, db, "k1", "v1")
	mustPut(t, db, "k2", "v2")
	mustPut(t, db, "k3", "v3")

	mustDelete(t, db, "k2")

	mustGet(t, db, "k1", "v1")
	mustMiss(t, db, "k2")
	mustGet(t, db, "k3", "v3")
}

// TestFlexDB_SyncAndGet tests that data is readable after Sync() (FlexSpace).
func TestFlexDB_SyncAndGet(t *testing.T) {
	db, _ := openTestDB(t, nil)

	mustPut(t, db, "key1", "val1")
	mustPut(t, db, "key2", "val2")
	db.sess().Sync()

	mustGet(t, db, "key1", "val1")
	mustGet(t, db, "key2", "val2")
}

// TestFlexDB_Persistence tests that data survives Close() + reopen.
func TestFlexDB_Persistence(t *testing.T) {

	fs, dir := newTestFS(t)

	db := openTestDBAt(fs, t, dir, nil)
	mustPut(t, db, "key1", "val1")
	mustPut(t, db, "key2", "val2")
	mustPut(t, db, "key3", "val3")
	db.sess().Sync()
	db.Close()

	db2 := openTestDBAt(fs, t, dir, nil)
	defer db2.Close()
	mustGet(t, db2, "key1", "val1")
	mustGet(t, db2, "key2", "val2")
	mustGet(t, db2, "key3", "val3")
}

// TestFlexDB_PersistenceWAL tests that WAL data survives crash (data in WAL, not FlexSpace).
func TestFlexDB_PersistenceWAL(t *testing.T) {
	fs, dir := newTestFS(t)

	db := openTestDBAt(fs, t, dir, nil)
	mustPut(t, db, "a", "1")
	mustPut(t, db, "b", "2")
	// Flush WAL but don't Sync() (don't flush to FlexSpace).
	// WAL is written on every Put, so data is in WAL.
	if err := db.flushMemWal(); err != nil {
		t.Fatalf("flush memwal: %v", err)
	}
	// Close without Sync - but Close() itself flushes active memtable
	db.Close()

	db2 := openTestDBAt(fs, t, dir, nil)
	defer db2.Close()
	mustGet(t, db2, "a", "1")
	mustGet(t, db2, "b", "2")
}

// TestFlexDB_DeletePersistence tests that deleted keys don't reappear after reopen.
func TestFlexDB_DeletePersistence(t *testing.T) {
	fs, dir := newTestFS(t)

	db := openTestDBAt(fs, t, dir, nil)
	mustPut(t, db, "k1", "v1")
	mustPut(t, db, "k2", "v2")
	db.sess().Sync()

	mustDelete(t, db, "k1")
	db.sess().Sync()
	db.Close()

	db2 := openTestDBAt(fs, t, dir, nil)
	defer db2.Close()
	mustMiss(t, db2, "k1")
	mustGet(t, db2, "k2", "v2")
}

// TestFlexDB_ManyKeys inserts many keys (more than one FlexSpace interval),
// forcing interval splits and verifying correctness.
func TestFlexDB_ManyKeys(t *testing.T) {
	db, _ := openTestDB(t, nil)

	const N = 200
	keys := make([]string, N)
	for i := 0; i < N; i++ {
		keys[i] = fmt.Sprintf("key%06d", i)
		mustPut(t, db, keys[i], fmt.Sprintf("val%06d", i))
	}
	db.sess().Sync()

	for i, k := range keys {
		mustGet(t, db, k, fmt.Sprintf("val%06d", i))
	}
}

// TestFlexDB_ManyKeysPersistence inserts many keys, closes and reopens.
func TestFlexDB_ManyKeysPersistence(t *testing.T) {
	fs, dir := newTestFS(t)

	const N = 200
	keys := make([]string, N)

	db := openTestDBAt(fs, t, dir, nil)
	for i := 0; i < N; i++ {
		keys[i] = fmt.Sprintf("key%06d", i)
		mustPut(t, db, keys[i], fmt.Sprintf("val%06d", i))
	}
	db.sess().Sync()
	db.Close()

	db2 := openTestDBAt(fs, t, dir, nil)
	defer db2.Close()
	for i, k := range keys {
		mustGet(t, db2, k, fmt.Sprintf("val%06d", i))
	}
}

// TestFlexDB_UpdateAfterSync updates keys after they've been flushed to FlexSpace.
func TestFlexDB_UpdateAfterSync(t *testing.T) {
	db, _ := openTestDB(t, nil)

	for i := 0; i < 50; i++ {
		mustPut(t, db, fmt.Sprintf("key%03d", i), fmt.Sprintf("original%03d", i))
	}
	db.sess().Sync()

	// Update every other key
	for i := 0; i < 50; i += 2 {
		mustPut(t, db, fmt.Sprintf("key%03d", i), fmt.Sprintf("updated%03d", i))
	}
	db.sess().Sync()

	for i := 0; i < 50; i++ {
		k := fmt.Sprintf("key%03d", i)
		if i%2 == 0 {
			mustGet(t, db, k, fmt.Sprintf("updated%03d", i))
		} else {
			mustGet(t, db, k, fmt.Sprintf("original%03d", i))
		}
	}
}

// TestFlexDB_DeleteAfterSync tests delete of keys that are in FlexSpace.
func TestFlexDB_DeleteAfterSync(t *testing.T) {
	db, _ := openTestDB(t, nil)

	for i := 0; i < 50; i++ {
		mustPut(t, db, fmt.Sprintf("k%03d", i), fmt.Sprintf("v%03d", i))
	}
	db.sess().Sync()

	// Delete every third key
	for i := 0; i < 50; i += 3 {
		mustDelete(t, db, fmt.Sprintf("k%03d", i))
	}
	db.sess().Sync()

	for i := 0; i < 50; i++ {
		k := fmt.Sprintf("k%03d", i)
		if i%3 == 0 {
			mustMiss(t, db, k)
		} else {
			mustGet(t, db, k, fmt.Sprintf("v%03d", i))
		}
	}
}

// TestFlexDB_kv128RoundTrip tests kv128 encode/decode.
func TestFlexDB_kv128RoundTrip(t *testing.T) {
	cases := []KV{
		{Key: "hello", Value: []byte("world"), Vptr: VPtr{Length: 5}, Hlc: 12345},
		{Key: "", Value: []byte(""), Hlc: 0},
		{Key: "a", Vptr: VPtr{Length: rawVlenTombstone}, Hlc: 999}, // tombstone
		{Key: string(make([]byte, 100)), Value: make([]byte, 64), Vptr: VPtr{Length: 64}, Hlc: 0x7FFFFFFFFFFFFFFF},
		{Key: "inline-offset", Value: []byte("typed"), Vptr: VPtr{Offset: 0x12345678, Length: 5}, Hlc: 777},
		// VPtr case with HLC
		{Key: "big", Vptr: VPtr{Offset: 1024, Length: uint64(bigLen(256))}, Hlc: 42},
	}
	for _, kv := range cases {
		buf := kv128Encode(nil, kv)
		if len(buf) != kv128EncodedSize(kv) {
			t.Fatalf("size mismatch: encoded %d, predicted %d for kv='%#v'", len(buf), kv128EncodedSize(kv), kv)
		}
		got, n, ok := kv128Decode(buf)
		if !ok {
			t.Fatalf("kv128Decode failed for key=%q", kv.Key)
		}
		if n != len(buf) {
			t.Fatalf("consumed %d bytes, expected %d", n, len(buf))
		}
		if got.Key != kv.Key {
			t.Fatalf("key mismatch: got %q, want %q", got.Key, kv.Key)
		}
		if !bytes.Equal(got.Value, kv.Value) {
			if len(kv.Value) <= 64 {
				t.Fatalf("value mismatch: got %q, want %q", got.Value, kv.Value)
			}
		}
		if got.Hlc != kv.Hlc {
			t.Fatalf("HLC mismatch: got %v, want %v", got.Hlc, kv.Hlc)
		}
		if got.HasVPtr() != kv.HasVPtr() {
			t.Fatalf("HasVPtr mismatch: got %v, want %v; \n\n kv='%#v'", got.HasVPtr(), kv.HasVPtr(), kv)
		}
		if got.HasVPtr() && got.Vptr != kv.Vptr {
			t.Fatalf("Vptr mismatch: got %+v, want %+v", got.Vptr, kv.Vptr)
		}
		if !kv.isTombstone() && !kv.HasVPtr() {
			if got.Vptr.Offset != kv.Vptr.Offset {
				t.Fatalf("inline Vptr.Offset mismatch: got %d, want %d", got.Vptr.Offset, kv.Vptr.Offset)
			}
			if got.Vptr.Length != uint64(len(kv.Value)) {
				t.Fatalf("inline Vptr.Length = %d, want len(Value) %d", got.Vptr.Length, len(kv.Value))
			}
		}
		// Also verify kv128SizePrefix
		pfxSize, pfxOK := kv128SizePrefix(buf)
		if !pfxOK {
			t.Fatalf("kv128SizePrefix failed for key=%q", kv.Key)
		}
		if pfxSize != len(buf) {
			t.Fatalf("kv128SizePrefix = %d, want %d", pfxSize, len(buf))
		}
	}
}

func TestFlexDB_GetKVReportsAccurateVptrLength(t *testing.T) {
	fs, dir := newTestFS(t)
	cfg := &Config{FS: fs}
	db := openTestDBAt(fs, t, dir, cfg)

	smallDirect := []byte("small-direct")
	if _, err := db.sess().Put("small-direct", smallDirect, 0); err != nil {
		t.Fatal(err)
	}
	db.AllowReads()
	kv, err := db.sess().GetKV("small-direct")
	if err != nil {
		t.Fatal(err)
	}
	if kv == nil {
		t.Fatal("small-direct not found")
	}
	if kv.HasVPtr() {
		t.Fatalf("small-direct should be inline, got Vptr %+v", kv.Vptr)
	}
	if kv.Vptr.Length != uint64(len(smallDirect)) {
		t.Fatalf("direct memtable inline Vptr.Length = %d, want %d", kv.Vptr.Length, len(smallDirect))
	}
	kv.Close()

	batch := db.sess().NewBatch()
	smallBatch := []byte("small-batch")
	if err := batch.Set("small-batch", smallBatch, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := batch.Commit(false); err != nil {
		t.Fatal(err)
	}
	kv, err = db.sess().GetKV("small-batch")
	if err != nil {
		t.Fatal(err)
	}
	if kv == nil {
		t.Fatal("small-batch not found")
	}
	if kv.HasVPtr() {
		t.Fatalf("small-batch should be inline, got Vptr %+v", kv.Vptr)
	}
	if kv.Vptr.Length != uint64(len(smallBatch)) {
		t.Fatalf("batch memtable inline Vptr.Length = %d, want %d", kv.Vptr.Length, len(smallBatch))
	}
	kv.Close()

	byteKey := []byte("bytes-batch")
	byteVal := []byte("bytes-value")
	batch = db.sess().NewBatch()
	if err := batch.SetBytes(byteKey, byteVal, 0); err != nil {
		t.Fatal(err)
	}
	byteKey[0] = 'X'
	byteVal[0] = 'X'
	if _, err := batch.Commit(false); err != nil {
		t.Fatal(err)
	}
	got, ok, _, _, err := db.sess().Get("bytes-batch")
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("bytes-batch not found")
	}
	if string(got) != "bytes-value" {
		t.Fatalf("SetBytes did not copy caller buffers: got %q", got)
	}

	if _, err := db.sess().Put("nil-value", nil, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := db.sess().Put("empty-value", []byte{}, 0); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"nil-value", "empty-value"} {
		kv, err = db.sess().GetKV(key)
		if err != nil {
			t.Fatal(err)
		}
		if kv == nil {
			t.Fatalf("%s not found", key)
		}
		if kv.Value != nil {
			t.Fatalf("%s Value = %q, want nil zero-length value", key, kv.Value)
		}
		if kv.Vptr.Length != 0 {
			t.Fatalf("%s Vptr.Length = %d, want 0", key, kv.Vptr.Length)
		}
		kv.Close()
	}

	large := bytes.Repeat([]byte("x"), vlogInlineThreshold+17)
	if _, err := db.sess().Put("large-direct", large, 0); err != nil {
		t.Fatal(err)
	}
	kv, err = db.sess().GetKV("large-direct")
	if err != nil {
		t.Fatal(err)
	}
	if kv == nil {
		t.Fatal("large-direct not found")
	}
	if !kv.HasVPtr() {
		t.Fatalf("large-direct should have VPtr, got %+v", kv.Vptr)
	}
	if kv.Vptr.Length != uint64(len(large)) {
		t.Fatalf("large-direct Vptr.Length = %d, want %d", kv.Vptr.Length, len(large))
	}
	kv.Close()

	if err := db.sess().Sync(); err != nil {
		t.Fatal(err)
	}
	kv, err = db.sess().GetKV("small-direct")
	if err != nil {
		t.Fatal(err)
	}
	if kv == nil {
		t.Fatal("small-direct not found after sync")
	}
	if kv.Vptr.Length != uint64(len(smallDirect)) {
		t.Fatalf("post-sync inline Vptr.Length = %d, want %d", kv.Vptr.Length, len(smallDirect))
	}
	kv.Close()

	db.Close()
	db = openTestDBAt(fs, t, dir, cfg)
	defer db.Close()
	db.AllowReads()

	kv, err = db.sess().GetKV("small-direct")
	if err != nil {
		t.Fatal(err)
	}
	if kv == nil {
		t.Fatal("small-direct not found after reopen")
	}
	if kv.Vptr.Length != uint64(len(smallDirect)) {
		t.Fatalf("reopened inline Vptr.Length = %d, want %d", kv.Vptr.Length, len(smallDirect))
	}
	kv.Close()
}

// TestFlexDB_kv128CRC32C verifies CRC32C detection of corrupted records.
func TestFlexDB_kv128CRC32C(t *testing.T) {
	value := []byte("testvalue")
	kv := KV{Key: "testkey", Value: value, Vptr: VPtr{Length: uint64(len(value))}, Hlc: 42}
	buf := kv128Encode(nil, kv)

	// Verify clean decode works
	_, _, ok := kv128Decode(buf)
	if !ok {
		t.Fatal("clean kv128Decode failed")
	}

	// Flip a bit in the key - CRC should catch it
	corrupted := make([]byte, len(buf))
	copy(corrupted, buf)
	corrupted[3] ^= 0x01 // flip a bit in the key area
	_, _, ok = kv128Decode(corrupted)
	if ok {
		t.Fatal("kv128Decode should have failed on corrupted data")
	}

	// Flip a bit in the CRC itself
	corrupted2 := make([]byte, len(buf))
	copy(corrupted2, buf)
	corrupted2[len(corrupted2)-1] ^= 0x80 // flip high bit of CRC
	_, _, ok = kv128Decode(corrupted2)
	if ok {
		t.Fatal("kv128Decode should have failed on corrupted CRC")
	}

	// Tombstone path
	tomb := KV{Key: "delme", Vptr: VPtr{Length: rawVlenTombstone}, Hlc: 7}
	tbuf := kv128Encode(nil, tomb)
	_, _, ok = kv128Decode(tbuf)
	if !ok {
		t.Fatal("tombstone decode failed")
	}
	tbuf[2] ^= 0x01
	_, _, ok = kv128Decode(tbuf)
	if ok {
		t.Fatal("corrupted tombstone should have failed CRC")
	}
}

// TestFlexDB_LogEntryCRC32C verifies FLEXSPACE.REDO.LOG entry CRC32C detection.
func TestFlexDB_LogEntryCRC32C(t *testing.T) {
	buf := make([]byte, flexLogEntrySize)
	encodeLogEntry(buf, flexOpTreeInsert, 12345, 67890, 4096)

	// Clean decode
	_, _, _, _, ok := decodeLogEntry(buf)
	if !ok {
		t.Fatal("clean decodeLogEntry failed")
	}

	// Corrupt a data byte
	buf[5] ^= 0x01
	_, _, _, _, ok = decodeLogEntry(buf)
	if ok {
		t.Fatal("corrupted log entry should have failed CRC")
	}
}

// TestFlexDB_TagHelpers tests file tag encoding/decoding.
func TestFlexDB_TagHelpers(t *testing.T) {
	tag := flexdbTagGenerate(true, 7)
	if !flexdbTagIsAnchor(tag) {
		t.Fatal("expected isAnchor=true")
	}
	if flexdbTagUnsorted(tag) != 7 {
		t.Fatalf("unsorted = %d, want 7", flexdbTagUnsorted(tag))
	}

	tag2 := flexdbTagGenerate(false, 15)
	if flexdbTagIsAnchor(tag2) {
		t.Fatal("expected isAnchor=false")
	}
	if flexdbTagUnsorted(tag2) != 15 {
		t.Fatalf("unsorted = %d, want 15", flexdbTagUnsorted(tag2))
	}

	// Max unsorted (7 bits = 127)
	tag3 := flexdbTagGenerate(true, 127)
	if flexdbTagUnsorted(tag3) != 127 {
		t.Fatalf("unsorted = %d, want 127", flexdbTagUnsorted(tag3))
	}
}

// TestFlexDB_FullRoundtrip does a comprehensive write/sync/close/reopen/verify cycle.
func TestFlexDB_FullRoundtrip(t *testing.T) {
	fs, dir := newTestFS(t)

	// Phase 1: write
	db := openTestDBAt(fs, t, dir, nil)
	const N = 100
	for i := 0; i < N; i++ {
		mustPut(t, db, fmt.Sprintf("key%05d", i), fmt.Sprintf("val%05d", i))
	}
	db.sess().Sync()

	// Phase 2: update half
	for i := 0; i < N; i += 2 {
		mustPut(t, db, fmt.Sprintf("key%05d", i), fmt.Sprintf("new%05d", i))
	}
	db.sess().Sync()

	// Phase 3: delete some
	for i := 0; i < N; i += 5 {
		mustDelete(t, db, fmt.Sprintf("key%05d", i))
	}
	db.sess().Sync()
	db.Close()

	// Phase 4: reopen and verify
	db2 := openTestDBAt(fs, t, dir, nil)
	defer db2.Close()

	for i := 0; i < N; i++ {
		k := fmt.Sprintf("key%05d", i)
		if i%5 == 0 {
			mustMiss(t, db2, k)
		} else if i%2 == 0 {
			mustGet(t, db2, k, fmt.Sprintf("new%05d", i))
		} else {
			mustGet(t, db2, k, fmt.Sprintf("val%05d", i))
		}
	}
}

// TestFlexDB_MultipleSync tests multiple Sync() calls in sequence.
func TestFlexDB_MultipleSync(t *testing.T) {
	db, _ := openTestDB(t, nil)

	for round := 0; round < 5; round++ {
		for i := 0; i < 20; i++ {
			k := fmt.Sprintf("r%d_k%03d", round, i)
			mustPut(t, db, k, fmt.Sprintf("v%d_%03d", round, i))
		}
		db.sess().Sync()
	}

	for round := 0; round < 5; round++ {
		for i := 0; i < 20; i++ {
			k := fmt.Sprintf("r%d_k%03d", round, i)
			mustGet(t, db, k, fmt.Sprintf("v%d_%03d", round, i))
		}
	}
}

// TestFlexDB_EmptyDB tests operations on a freshly opened empty database.
func TestFlexDB_EmptyDB(t *testing.T) {
	db, _ := openTestDB(t, nil)

	mustMiss(t, db, "anything")

	db.sess().View(func(roDB *ReadOnlyTx) error {
		it := roDB.NewIter()
		it.SeekFirst()
		if it.Valid() {
			t.Fatalf("iterator on empty DB should not be valid, got key %q", it.Key())
		}
		it.Close()
		return nil
	})
}

// TestFlexDB_OverwriteLoop tests repeatedly overwriting the same key.
func TestFlexDB_OverwriteLoop(t *testing.T) {
	db, _ := openTestDB(t, nil)

	const K = 5
	const Rounds = 10
	keys := make([]string, K)
	for i := range keys {
		keys[i] = fmt.Sprintf("key%d", i)
	}

	for r := 0; r < Rounds; r++ {
		for i, k := range keys {
			mustPut(t, db, k, fmt.Sprintf("v%d_r%d", i, r))
		}
		if r%3 == 0 {
			db.sess().Sync()
		}
	}
	db.sess().Sync()

	for i, k := range keys {
		mustGet(t, db, k, fmt.Sprintf("v%d_r%d", i, Rounds-1))
	}
}

// TestFlexDB_LargeValues tests KVs near the maximum size.
func TestFlexDB_LargeValues(t *testing.T) {
	db, _ := openTestDB(t, nil)

	// Max KV is flexdbMaxKVSize = 4096; key+value+overhead must fit.
	largeVal := make([]byte, 3000)
	for i := range largeVal {
		largeVal[i] = byte(i % 256)
	}

	mustPut(t, db, "big", string(largeVal))
	db.sess().Sync()
	mustGet(t, db, "big", string(largeVal))
}

// ====================== Merge tests ======================

// TestFlexDB_MergeNewKey tests merge on a key that doesn't exist yet.
func TestFlexDB_MergeNewKey(t *testing.T) {
	db, _ := openTestDB(t, nil)

	err := db.sess().Merge("counter", func(old []byte, exists bool, oldVtyp uint64) (newValue []byte, doWrite bool, doDelete bool, newVtyp uint64) {
		if exists {
			t.Fatal("expected key to not exist")
		}
		newValue = []byte("1")
		doWrite = true
		return
	})
	if err != nil {
		t.Fatal(err)
	}
	mustGet(t, db, "counter", "1")
}

// TestFlexDB_MergeExistingMemtable tests merge on a key in the active memtable.
func TestFlexDB_MergeExistingMemtable(t *testing.T) {
	db, _ := openTestDB(t, nil)

	mustPut(t, db, "counter", "5")

	err := db.sess().Merge("counter", func(old []byte, exists bool, oldVtyp uint64) (newValue []byte, doWrite bool, doDelete bool, newVtyp uint64) {
		if !exists {
			t.Fatal("expected key to exist")
		}
		if string(old) != "5" {
			t.Fatalf("expected old=5, got %q", old)
		}
		newValue = []byte("6")
		doWrite = true
		return
	})
	if err != nil {
		t.Fatal(err)
	}
	mustGet(t, db, "counter", "6")
}

// TestFlexDB_MergeExistingFlexSpace tests merge on a key flushed to FlexSpace.
func TestFlexDB_MergeExistingFlexSpace(t *testing.T) {
	db, _ := openTestDB(t, nil)

	mustPut(t, db, "counter", "10")
	db.sess().Sync()

	err := db.sess().Merge("counter", func(old []byte, exists bool, oldVtyp uint64) (newValue []byte, doWrite bool, doDelete bool, newVtyp uint64) {
		if !exists {
			t.Fatal("expected key to exist in FlexSpace")
		}
		if string(old) != "10" {
			t.Fatalf("expected old=10, got %q", old)
		}
		newValue = []byte("11")
		doWrite = true
		return
	})
	if err != nil {
		t.Fatal(err)
	}
	mustGet(t, db, "counter", "11")
}

// TestFlexDB_MergeNoWrite tests that merge can be a no-op.
func TestFlexDB_MergeNoWrite(t *testing.T) {
	db, _ := openTestDB(t, nil)

	mustPut(t, db, "key", "val")

	err := db.sess().Merge("key", func(old []byte, exists bool, oldVtyp uint64) (newValue []byte, doWrite bool, doDelete bool, newVtyp uint64) {
		return // no-op: all zero values
	})
	if err != nil {
		t.Fatal(err)
	}
	mustGet(t, db, "key", "val") // unchanged
}

// TestFlexDB_MergeDelete tests that merge can delete a key.
func TestFlexDB_MergeDelete(t *testing.T) {
	db, _ := openTestDB(t, nil)

	mustPut(t, db, "key", "val")

	err := db.sess().Merge("key", func(old []byte, exists bool, oldVtyp uint64) (newValue []byte, doWrite bool, doDelete bool, newVtyp uint64) {
		doDelete = true
		return
	})
	if err != nil {
		t.Fatal(err)
	}
	mustMiss(t, db, "key")
}

// TestFlexDB_MergeWriteAndDeleteError tests that returning both doWrite=true
// and doDelete=true from a Merge callback produces an error.
func TestFlexDB_MergeWriteAndDeleteError(t *testing.T) {
	db, _ := openTestDB(t, nil)

	mustPut(t, db, "key", "val")

	err := db.sess().Merge("key", func(old []byte, exists bool, oldVtyp uint64) (newValue []byte, doWrite bool, doDelete bool, newVtyp uint64) {
		newValue = []byte("conflict")
		doWrite = true
		doDelete = true
		return
	})
	if err == nil {
		t.Fatal("expected error when both doWrite and doDelete are true")
	}
	// Key should be unchanged.
	mustGet(t, db, "key", "val")
}

// TestFlexDB_MergeIncrement tests a counter-increment pattern with merge.
func TestFlexDB_MergeIncrement(t *testing.T) {
	db, _ := openTestDB(t, nil)

	increment := func(old []byte, exists bool, oldVtyp uint64) (newValue []byte, doWrite bool, doDelete bool, newVtyp uint64) {
		n := 0
		if exists {
			n = int(old[0])
		}
		n++
		newValue = []byte{byte(n)}
		doWrite = true
		return
	}

	for i := 0; i < 10; i++ {
		err := db.sess().Merge("ctr", increment)
		if err != nil {
			t.Fatal(err)
		}
	}

	db.AllowReads()
	val, ok, _, _, err := db.sess().Get("ctr")
	panicOn(err)
	if !ok || val[0] != 10 {
		t.Fatalf("expected counter=10, got %v ok=%v", val, ok)
	}
}

// TestFlexDB_MergeAfterDelete tests merge after key has been deleted.
func TestFlexDB_MergeAfterDelete(t *testing.T) {
	db, _ := openTestDB(t, nil)

	mustPut(t, db, "key", "original")
	mustDelete(t, db, "key")

	err := db.sess().Merge("key", func(old []byte, exists bool, oldVtyp uint64) (newValue []byte, doWrite bool, doDelete bool, newVtyp uint64) {
		if exists {
			t.Fatal("expected key to not exist after delete")
		}
		newValue = []byte("revived")
		doWrite = true
		return
	})
	if err != nil {
		t.Fatal(err)
	}
	mustGet(t, db, "key", "revived")
}

// TestFlexDB_MergePersistence tests merge results survive close/reopen.
func TestFlexDB_MergePersistence(t *testing.T) {
	fs, dir := newTestFS(t)

	db := openTestDBAt(fs, t, dir, nil)
	mustPut(t, db, "k1", "v1")
	db.sess().Sync()

	err := db.sess().Merge("k1", func(old []byte, exists bool, oldVtyp uint64) (newValue []byte, doWrite bool, doDelete bool, newVtyp uint64) {
		newValue = []byte(string(old) + "+merged")
		doWrite = true
		return
	})
	if err != nil {
		t.Fatal(err)
	}
	db.sess().Sync()
	db.Close()

	db2 := openTestDBAt(fs, t, dir, nil)
	defer db2.Close()
	mustGet(t, db2, "k1", "v1+merged")
}

// TestFlexDB_MergeManyKeys tests merge across many keys with some in FlexSpace.
func TestFlexDB_MergeManyKeys(t *testing.T) {
	db, _ := openTestDB(t, nil)

	// Put 100 keys and flush to FlexSpace.
	for i := 0; i < 100; i++ {
		mustPut(t, db, fmt.Sprintf("key%03d", i), fmt.Sprintf("%d", i))
	}
	db.sess().Sync()

	// Merge all keys: append suffix.
	for i := 0; i < 100; i++ {
		k := fmt.Sprintf("key%03d", i)
		err := db.sess().Merge(k, func(old []byte, exists bool, oldVtyp uint64) (newValue []byte, doWrite bool, doDelete bool, newVtyp uint64) {
			if !exists {
				t.Fatalf("key %s should exist", k)
			}
			newValue = append(old, []byte("+m")...)
			doWrite = true
			return
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	// Verify.
	for i := 0; i < 100; i++ {
		mustGet(t, db, fmt.Sprintf("key%03d", i), fmt.Sprintf("%d+m", i))
	}
}

// ====================== Ascend / Descend tests ======================

// populateDB inserts keys aaa..eee with values v:aaa..v:eee and optionally syncs.
func populateDB(t *testing.T, db *FlexDB, doSync bool) {
	t.Helper()
	for _, k := range []string{"aaa", "bbb", "ccc", "ddd", "eee"} {
		mustPut(t, db, k, "v:"+k)
	}
	if doSync {
		db.sess().Sync()
	}
}

// collectAscend is a helper that collects all keys from db.Ascend.
func collectAscend(db *FlexDB, pivot string) []string {
	db.AllowReads()
	var keys []string
	db.sess().View(func(roDB *ReadOnlyTx) error {
		roDB.Ascend(pivot, func(key string, value []byte, vtyp uint64, hlc HLC) bool {
			keys = append(keys, key)
			return true
		})
		return nil
	})
	return keys
}

// collectDescend is a helper that collects all keys from db.Descend.
func collectDescend(db *FlexDB, pivot string) []string {
	db.AllowReads()
	var keys []string
	db.sess().View(func(roDB *ReadOnlyTx) error {
		roDB.Descend(pivot, func(key string, value []byte, vtyp uint64, hlc HLC) bool {
			keys = append(keys, key)
			return true
		})
		return nil
	})
	return keys
}

func expectKeys(t *testing.T, label string, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: got %d keys %v, want %d keys %v", label, len(got), got, len(want), want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("%s: key[%d] = %q, want %q (full: %v)", label, i, got[i], want[i], got)
		}
	}
}

// TestFlexDB_AscendAll tests Ascend with nil pivot (all keys ascending).
func TestFlexDB_AscendAll(t *testing.T) {
	db, _ := openTestDB(t, nil)
	populateDB(t, db, false)

	keys := collectAscend(db, "")
	expectKeys(t, "Ascend(nil)", keys, []string{"aaa", "bbb", "ccc", "ddd", "eee"})
}

// TestFlexDB_AscendPivot tests Ascend with a pivot key.
func TestFlexDB_AscendPivot(t *testing.T) {
	db, _ := openTestDB(t, nil)
	populateDB(t, db, false)

	// Exact match pivot
	keys := collectAscend(db, "ccc")
	expectKeys(t, "Ascend(ccc)", keys, []string{"ccc", "ddd", "eee"})

	// Pivot between keys
	keys = collectAscend(db, "bbc")
	expectKeys(t, "Ascend(bbc)", keys, []string{"ccc", "ddd", "eee"})

	// Pivot past all keys
	keys = collectAscend(db, "zzz")
	expectKeys(t, "Ascend(zzz)", keys, nil)
}

// TestFlexDB_AscendAfterSync tests Ascend with data in FlexSpace.
func TestFlexDB_AscendAfterSync(t *testing.T) {
	db, _ := openTestDB(t, nil)
	populateDB(t, db, true) // sync to FlexSpace

	keys := collectAscend(db, "bbb")
	expectKeys(t, "Ascend(bbb) after sync", keys, []string{"bbb", "ccc", "ddd", "eee"})
}

// TestFlexDB_AscendEarlyStop tests that returning false stops Ascend.
func TestFlexDB_AscendEarlyStop(t *testing.T) {
	db, _ := openTestDB(t, nil)
	populateDB(t, db, false)

	var keys []string
	db.AllowReads()
	db.sess().View(func(roDB *ReadOnlyTx) error {
		roDB.Ascend("", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
			keys = append(keys, key)
			return len(keys) < 3 // stop after 3
		})
		return nil
	})
	expectKeys(t, "Ascend stop at 3", keys, []string{"aaa", "bbb", "ccc"})
}

// TestFlexDB_DescendAll tests Descend with nil pivot (all keys descending).
func TestFlexDB_DescendAll(t *testing.T) {
	db, _ := openTestDB(t, nil)
	populateDB(t, db, false)

	keys := collectDescend(db, "")
	expectKeys(t, "Descend(nil)", keys, []string{"eee", "ddd", "ccc", "bbb", "aaa"})
}

func TestFlexDB_DescendAll_big(t *testing.T) {
	db, _ := openTestDB(t, nil)

	keys := generateBenchKeys()

	// Insert all keys
	batch := db.sess().NewBatch()
	for i, k := range keys {
		batch.Set(string(k), k, 0)
		if (i+1)%10000 == 0 {
			batch.Commit(false)
			batch = db.sess().NewBatch()
		}
	}
	batch.Commit(false)
	// omit! to test the rest. of the iteration using memtables too
	// db.Sync()

	slices.SortFunc(keys, bytes.Compare)
	slices.Reverse(keys) // compare to Descending

	db.AllowReads()
	db.sess().View(func(roDB *ReadOnlyTx) error {
		it := roDB.NewIter()
		it.SeekLast()
		count := 0
		for it.Valid() {
			if it.Key() != string(keys[count]) {
				panicf("Descending at count = %v, want '%v'; got '%v'", count, string(keys[count]), it.Key())
			}
			count++
			it.Prev()
		}
		it.Close()
		return nil
	})
}

// TestFlexDB_DescendPivot tests Descend with a pivot key.
func TestFlexDB_DescendPivot(t *testing.T) {
	db, _ := openTestDB(t, nil)
	populateDB(t, db, false)

	// Exact match pivot
	keys := collectDescend(db, "ccc")
	expectKeys(t, "Descend(ccc)", keys, []string{"ccc", "bbb", "aaa"})

	// Pivot between keys
	keys = collectDescend(db, "ccx")
	expectKeys(t, "Descend(ccx)", keys, []string{"ccc", "bbb", "aaa"})

	// Pivot before all keys
	keys = collectDescend(db, "aaa")
	expectKeys(t, "Descend(aaa)", keys, []string{"aaa"})

	keys = collectDescend(db, "a")
	expectKeys(t, "Descend(a)", keys, nil)
}

// TestFlexDB_DescendAfterSync tests Descend with data in FlexSpace.
func TestFlexDB_DescendAfterSync(t *testing.T) {
	db, _ := openTestDB(t, nil)
	populateDB(t, db, true)

	keys := collectDescend(db, "ddd")
	expectKeys(t, "Descend(ddd) after sync", keys, []string{"ddd", "ccc", "bbb", "aaa"})
}

// TestFlexDB_DescendEarlyStop tests that returning false stops Descend.
func TestFlexDB_DescendEarlyStop(t *testing.T) {
	db, _ := openTestDB(t, nil)
	populateDB(t, db, false)

	var keys []string
	db.AllowReads()
	db.sess().View(func(roDB *ReadOnlyTx) error {
		roDB.Descend("", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
			keys = append(keys, key)
			return len(keys) < 2
		})
		return nil
	})
	expectKeys(t, "Descend stop at 2", keys, []string{"eee", "ddd"})
}

// ====================== CheckIntegrity tests ======================

// TestFlexDB_CheckIntegrity_Clean verifies CheckIntegrity passes on a
// freshly populated database (no vacuum, no corruption).
func TestFlexDB_CheckIntegrity_Clean(t *testing.T) {
	fs, dir := newTestFS(t)
	db := openTestDBAt(fs, t, dir, nil)

	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("ikey%04d", i)
		mustPut(t, db, key, makeTestValue(30))
	}
	db.sess().Sync()
	mustCheckIntegrity(t, db)

	// Overwrite some keys and delete others.
	for i := 0; i < 50; i++ {
		key := fmt.Sprintf("ikey%04d", i)
		mustPut(t, db, key, makeTestValue(35))
	}
	for i := 50; i < 70; i++ {
		key := fmt.Sprintf("ikey%04d", i)
		mustDelete(t, db, key)
	}
	db.sess().Sync()
	mustCheckIntegrity(t, db)

	db.Close()

	// Verify after reopen.
	db2 := openTestDBAt(fs, t, dir, nil)
	defer db2.Close()
	mustCheckIntegrity(t, db2)

	// Verify data correctness.
	for i := 0; i < 50; i++ {
		key := fmt.Sprintf("ikey%04d", i)
		mustGet(t, db2, key, makeTestValue(35))
	}
	for i := 50; i < 70; i++ {
		key := fmt.Sprintf("ikey%04d", i)
		mustMiss(t, db2, key)
	}
	for i := 70; i < 100; i++ {
		key := fmt.Sprintf("ikey%04d", i)
		mustGet(t, db2, key, makeTestValue(30))
	}
}

// TestFlexDB_CheckIntegrity_VLOGValues verifies that CheckIntegrity validates
// the checksums of VLOG entries for keys with large values.
func TestFlexDB_CheckIntegrity_VLOGValues(t *testing.T) {
	fs, dir := newTestFS(t)
	db := openTestDBAt(fs, t, dir, nil)

	// Write keys with large values (above vlogInlineThreshold) so they go to VLOG.
	for i := 0; i < 50; i++ {
		key := fmt.Sprintf("vlog_b3_%04d", i)
		mustPut(t, db, key, makeTestValue(200+i))
	}
	db.sess().Sync()
	mustCheckIntegrity(t, db)

	// Overwrite half with same values and half with new values.
	for i := 0; i < 25; i++ {
		key := fmt.Sprintf("vlog_b3_%04d", i)
		mustPut(t, db, key, makeTestValue(200+i)) // same value
	}
	for i := 25; i < 50; i++ {
		key := fmt.Sprintf("vlog_b3_%04d", i)
		mustPut(t, db, key, makeTestValue(300+i)) // different value
	}
	db.sess().Sync()
	mustCheckIntegrity(t, db)

	// Close, reopen, verify integrity and data.
	db.Close()
	db2 := openTestDBAt(fs, t, dir, nil)
	defer db2.Close()
	mustCheckIntegrity(t, db2)

	for i := 0; i < 25; i++ {
		key := fmt.Sprintf("vlog_b3_%04d", i)
		mustGet(t, db2, key, makeTestValue(200+i))
	}
	for i := 25; i < 50; i++ {
		key := fmt.Sprintf("vlog_b3_%04d", i)
		mustGet(t, db2, key, makeTestValue(300+i))
	}
}

// TestFlexDB_CheckIntegrity_AfterVacuumAndReopen exercises the integrity
// checker through a full cycle: populate -> vacuum -> reopen -> verify.
func TestFlexDB_CheckIntegrity_AfterVacuumAndReopen(t *testing.T) {
	fs, dir := newTestFS(t)
	db := openTestDBAt(fs, t, dir, nil)

	// Phase 1: Initial population.
	numKeys := 300
	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("vk%04d", i)
		mustPut(t, db, key, makeTestValue(40))
	}
	db.sess().Sync()
	mustCheckIntegrity(t, db)

	// Phase 2: Close, reopen, overwrite half, delete a quarter.
	db.Close()
	db = openTestDBAt(fs, t, dir, nil)
	mustCheckIntegrity(t, db)

	for i := 0; i < numKeys/2; i++ {
		key := fmt.Sprintf("vk%04d", i)
		mustPut(t, db, key, makeTestValue(45))
	}
	for i := numKeys / 2; i < 3*numKeys/4; i++ {
		key := fmt.Sprintf("vk%04d", i)
		mustDelete(t, db, key)
	}
	db.sess().Sync()
	mustCheckIntegrity(t, db)

	// Phase 3: Vacuum.
	stats, err := db.sess().VacuumKV()
	if err != nil {
		t.Fatalf("VacuumKV: %v", err)
	}
	t.Logf("VacuumKV stats: %s", stats)
	mustCheckIntegrity(t, db)

	// Phase 4: Close, reopen, verify.
	db.Close()
	db2 := openTestDBAt(fs, t, dir, nil)
	defer db2.Close()
	mustCheckIntegrity(t, db2)

	// Verify data correctness.
	for i := 0; i < numKeys/2; i++ {
		key := fmt.Sprintf("vk%04d", i)
		mustGet(t, db2, key, makeTestValue(45))
	}
	for i := numKeys / 2; i < 3*numKeys/4; i++ {
		key := fmt.Sprintf("vk%04d", i)
		mustMiss(t, db2, key)
	}
	for i := 3 * numKeys / 4; i < numKeys; i++ {
		key := fmt.Sprintf("vk%04d", i)
		mustGet(t, db2, key, makeTestValue(40))
	}
}

// TestFlexDB_WA_Counters_are_persisted verifies that totalLogicalBytesWrit and
// TotalPhysicalBytesWrit survive across database restarts and monotonically
// increase as more data is written.
func TestFlexDB_WA_Counters_are_persisted(t *testing.T) {
	fs, dir := newTestFS(t)

	// Session 1: write some data, verify counters > 0, close.
	db := openTestDBAt(fs, t, dir, nil)
	for i := 0; i < 50; i++ {
		mustPut(t, db, fmt.Sprintf("key%04d", i), fmt.Sprintf("value%04d", i))
	}
	db.sess().Sync()

	logical1 := db.totalLogicalBytesWrit()
	physical1 := db.totalPhysicalBytesWrit()

	if logical1 <= 0 {
		t.Fatalf("session 1: totalLogicalBytesWrit = %d, want > 0", logical1)
	}
	if physical1 <= 0 {
		t.Fatalf("session 1: totalPhysicalBytesWrit = %d, want > 0", physical1)
	}
	if physical1 < logical1 {
		t.Fatalf("session 1: physical (%d) < logical (%d), impossible", physical1, logical1)
	}

	m1 := must(db.sess().MetricsSinceOpen())
	vv("m1 = %v", m1)
	if m1.totalLogicalBytesWrit != logical1 {
		t.Fatalf("session 1 metrics: totalLogicalBytesWrit = %d, want %d", m1.totalLogicalBytesWrit, logical1)
	}
	if m1.totalPhysicalBytesWrit != physical1 {
		t.Fatalf("session 1 metrics: totalPhysicalBytesWrit = %d, want %d", m1.totalPhysicalBytesWrit, physical1)
	}
	if m1.CumulativeWriteAmp <= 0 {
		t.Fatalf("session 1 metrics: CumulativeWriteAmp = %f, want > 0", m1.CumulativeWriteAmp)
	}

	closeMetrics1 := db.Close()
	if closeMetrics1 == nil {
		t.Fatal("session 1: Close() returned nil Metrics")
	}
	if closeMetrics1.totalLogicalBytesWrit < logical1 {
		t.Fatalf("session 1 Close() metrics: totalLogicalBytesWrit = %d, want >= %d", closeMetrics1.totalLogicalBytesWrit, logical1)
	}
	if closeMetrics1.totalPhysicalBytesWrit < physical1 {
		t.Fatalf("session 1 Close() metrics: totalPhysicalBytesWrit = %d, want >= %d", closeMetrics1.totalPhysicalBytesWrit, physical1)
	}
	if closeMetrics1.CumulativeWriteAmp <= 0 {
		t.Fatalf("session 1 Close() metrics: CumulativeWriteAmp = %f, want > 0", closeMetrics1.CumulativeWriteAmp)
	}
	vv("closeMetrics1 = %v", closeMetrics1)

	// Session 2: reopen, verify counters persisted, write more, verify they increase.
	db2 := openTestDBAt(fs, t, dir, nil)

	logical2a := db2.totalLogicalBytesWrit()
	physical2a := db2.totalPhysicalBytesWrit()

	if logical2a != logical1 {
		t.Fatalf("session 2 after reopen: totalLogicalBytesWrit = %d, want %d (from session 1)", logical2a, logical1)
	}
	// Physical bytes may be slightly larger than session 1's snapshot because
	// Close() writes CoW pages and META records after the last persistCounters().
	if physical2a < physical1 {
		t.Fatalf("session 2 after reopen: totalPhysicalBytesWrit = %d, want >= %d (from session 1)", physical2a, physical1)
	}

	// Write more data in session 2.
	for i := 50; i < 100; i++ {
		mustPut(t, db2, fmt.Sprintf("key%04d", i), fmt.Sprintf("value%04d", i))
	}
	db2.sess().Sync()

	logical2b := db2.totalLogicalBytesWrit()
	physical2b := db2.totalPhysicalBytesWrit()

	if logical2b <= logical1 {
		t.Fatalf("session 2 after more writes: totalLogicalBytesWrit = %d, want > %d", logical2b, logical1)
	}
	if physical2b <= physical1 {
		t.Fatalf("session 2 after more writes: totalPhysicalBytesWrit = %d, want > %d", physical2b, physical1)
	}

	closeMetrics2 := db2.Close()
	if closeMetrics2 == nil {
		t.Fatal("session 2: Close() returned nil Metrics")
	}
	// Close() metrics must reflect at least what we observed mid-session.
	if closeMetrics2.totalLogicalBytesWrit < logical2b {
		t.Fatalf("session 2 Close() metrics: totalLogicalBytesWrit = %d, want >= %d", closeMetrics2.totalLogicalBytesWrit, logical2b)
	}
	if closeMetrics2.totalPhysicalBytesWrit < physical2b {
		t.Fatalf("session 2 Close() metrics: totalPhysicalBytesWrit = %d, want >= %d", closeMetrics2.totalPhysicalBytesWrit, physical2b)
	}
	vv("closeMetrics2 = %v", closeMetrics2)

	// Session 3: reopen and verify the cumulative counters survived session 2.
	db3 := openTestDBAt(fs, t, dir, nil)
	defer db3.Close()

	logical3 := db3.totalLogicalBytesWrit()
	physical3 := db3.totalPhysicalBytesWrit()

	if logical3 != logical2b {
		t.Fatalf("session 3: totalLogicalBytesWrit = %d, want %d (from session 2)", logical3, logical2b)
	}
	if physical3 < physical2b {
		t.Fatalf("session 3: totalPhysicalBytesWrit = %d, want >= %d (from session 2)", physical3, physical2b)
	}

	// Verify CumulativeMetrics also reports correctly.
	m3 := must(db3.sess().CumulativeMetrics())
	if m3.totalLogicalBytesWrit != logical3 {
		t.Fatalf("session 3 cumulative metrics: totalLogicalBytesWrit = %d, want %d", m3.totalLogicalBytesWrit, logical3)
	}
	if m3.CumulativeWriteAmp <= 0 {
		t.Fatalf("session 3 cumulative metrics: CumulativeWriteAmp = %f, want > 0", m3.CumulativeWriteAmp)
	}
}

// TestFlexDB_HLC_UpdatedOnReload verifies that reloading the same dataset
// updates HLC timestamps in FlexSpace (not just in the memtable).
// Regression test for the bug where Overwrite bytes weren't counted in
// KV128BytesWritten, making it look like no data was written on reload.
func TestFlexDB_HLC_UpdatedOnReload(t *testing.T) {
	fs, dir := newTestFS(t)
	cfg := &Config{FS: fs}
	keys := []string{"alpha", "bravo", "charlie", "delta", "echo"}

	// Session 1: write initial data.
	db1, err := OpenFlexDB(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	db1.AllowReads()
	for _, k := range keys {
		if _, err := db1.sess().Put(k, []byte("val-"+k), 0); err != nil {
			t.Fatal(err)
		}
	}
	m1 := db1.Close()
	if m1.KV128BytesWritten == 0 {
		t.Fatal("session 1: expected KV128BytesWritten > 0")
	}

	// Session 2: reopen, read back HLCs from passthrough (session 1 values).
	db2, err := OpenFlexDB(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	db2.AllowReads()
	hlcs1 := make(map[string]HLC)
	const x = true
	for _, k := range keys {
		kv, ok, err := db2.getPassthroughKV(k, x)
		panicOn(err)
		if !ok {
			t.Fatalf("session 2: key %q not found in passthrough", k)
		}
		hlcs1[k] = kv.Hlc
		if kv.Hlc == 0 {
			t.Fatalf("session 2: key %q has zero HLC", k)
		}
	}

	// Re-put the same keys (new HLCs will be assigned).
	for _, k := range keys {
		if _, err := db2.sess().Put(k, []byte("val-"+k), 0); err != nil {
			t.Fatal(err)
		}
	}
	m2 := db2.Close()
	if m2.KV128BytesWritten == 0 {
		t.Fatal("session 2: expected KV128BytesWritten > 0 (dirty pages overwritten)")
	}

	// Session 3: reopen and verify HLCs have been updated.
	db3, err := OpenFlexDB(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	db3.AllowReads()
	for _, k := range keys {
		kv, ok, err := db3.getPassthroughKV(k, x)
		panicOn(err)
		if !ok {
			t.Fatalf("session 3: key %q not found in passthrough", k)
		}
		if kv.Hlc <= hlcs1[k] {
			t.Fatalf("session 3: key %q HLC not updated: got %v, session1 had %v", k, kv.Hlc, hlcs1[k])
		}
	}
	db3.Close()
}

// ====================== DeleteRange Tests ======================

func TestDeleteRange_Basic(t *testing.T) {
	db, _ := openTestDB(t, nil)

	// Insert keys a..z
	for c := byte('a'); c <= 'z'; c++ {
		mustPut(t, db, string([]byte{c}), fmt.Sprintf("val_%c", c))
	}

	// Delete range [c, f] - both inclusive
	n, _, err := db.sess().DeleteRange(true, "c", "f", true, true)
	if err != nil {
		t.Fatal(err)
	}
	if n != 4 {
		t.Fatalf("DeleteRange returned n=%d, want 4", n)
	}

	// Verify c-f are gone
	for c := byte('c'); c <= 'f'; c++ {
		mustMiss(t, db, string([]byte{c}))
	}
	// Verify a-b and g-z remain
	for c := byte('a'); c <= 'b'; c++ {
		mustGet(t, db, string([]byte{c}), fmt.Sprintf("val_%c", c))
	}
	for c := byte('g'); c <= 'z'; c++ {
		mustGet(t, db, string([]byte{c}), fmt.Sprintf("val_%c", c))
	}
}

func TestDeleteRange_EmptyRange(t *testing.T) {
	db, _ := openTestDB(t, nil)

	mustPut(t, db, "a", "1")
	mustPut(t, db, "z", "2")

	// Delete range with no keys in it
	n, _, err := db.sess().DeleteRange(true, "m", "n", true, true)
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("DeleteRange returned n=%d, want 0", n)
	}

	mustGet(t, db, "a", "1")
	mustGet(t, db, "z", "2")
}

func TestDeleteRange_EmptyStringBoundsAreOpen(t *testing.T) {
	t.Run("both_empty_deletes_all", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		mustPut(t, db, "a", "1")
		mustPut(t, db, "z", "2")

		n, allGone, err := db.sess().DeleteRange(true, "", "", false, true)
		if err != nil {
			t.Fatal(err)
		}
		if n != 0 || !allGone {
			t.Fatalf("DeleteRange(\"\", \"\", false, true) = n=%d allGone=%v, want 0 true", n, allGone)
		}
		mustMiss(t, db, "a")
		mustMiss(t, db, "z")
	})

	t.Run("open_lower", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		mustPut(t, db, "a", "1")
		mustPut(t, db, "b", "2")
		mustPut(t, db, "z", "3")

		n, allGone, err := db.sess().DeleteRange(true, "", "b", false, false)
		if err != nil {
			t.Fatal(err)
		}
		if n != 1 || allGone {
			t.Fatalf("DeleteRange(\"\", \"b\", false, false) = n=%d allGone=%v, want 1 false", n, allGone)
		}
		mustMiss(t, db, "a")
		mustGet(t, db, "b", "2")
		mustGet(t, db, "z", "3")
	})

	t.Run("open_upper", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		mustPut(t, db, "a", "1")
		mustPut(t, db, "b", "2")
		mustPut(t, db, "z", "3")

		n, allGone, err := db.sess().DeleteRange(true, "b", "", false, false)
		if err != nil {
			t.Fatal(err)
		}
		if n != 1 || allGone {
			t.Fatalf("DeleteRange(\"b\", \"\", false, false) = n=%d allGone=%v, want 1 false", n, allGone)
		}
		mustGet(t, db, "a", "1")
		mustGet(t, db, "b", "2")
		mustMiss(t, db, "z")
	})
}

func TestDeleteRange_SingleKey(t *testing.T) {
	db, _ := openTestDB(t, nil)

	mustPut(t, db, "x", "val")

	n, allGone, err := db.sess().DeleteRange(true, "x", "x", true, true)
	if err != nil {
		t.Fatal(err)
	}
	// Only key in DB -> allGone fast path.
	if !allGone {
		t.Fatal("expected allGone=true")
	}
	if n != 0 {
		t.Fatalf("DeleteRange returned n=%d, want 0 (allGone)", n)
	}
	mustMiss(t, db, "x")
}

func TestDeleteRange_Idempotent(t *testing.T) {
	db, _ := openTestDB(t, nil)

	for c := byte('a'); c <= 'e'; c++ {
		mustPut(t, db, string([]byte{c}), "v")
	}

	n1, _, err := db.sess().DeleteRange(true, "b", "d", true, true)
	if err != nil {
		t.Fatal(err)
	}
	if n1 != 3 {
		t.Fatalf("first DeleteRange returned n=%d, want 3", n1)
	}

	// Second call on same range should find 0 non-tombstone keys
	n2, _, err := db.sess().DeleteRange(true, "b", "d", true, true)
	if err != nil {
		t.Fatal(err)
	}
	if n2 != 0 {
		t.Fatalf("second DeleteRange returned n=%d, want 0", n2)
	}
}

func TestDeleteRange_FullRange(t *testing.T) {
	db, _ := openTestDB(t, nil)

	for i := 0; i < 100; i++ {
		mustPut(t, db, fmt.Sprintf("key%03d", i), fmt.Sprintf("val%03d", i))
	}

	n, allGone, err := db.sess().DeleteRange(true, "key000", "key999", true, true)
	if err != nil {
		t.Fatal(err)
	}
	// All keys in range -> allGone fast path.
	if !allGone {
		t.Fatal("expected allGone=true")
	}
	if n != 0 {
		t.Fatalf("DeleteRange returned n=%d, want 0 (allGone)", n)
	}

	for i := 0; i < 100; i++ {
		mustMiss(t, db, fmt.Sprintf("key%03d", i))
	}
}

func TestDeleteRange_InvalidRange(t *testing.T) {
	db, _ := openTestDB(t, nil)

	_, _, err := db.sess().DeleteRange(true, "z", "a", true, true)
	if err == nil {
		t.Fatal("expected error for begKey > endKey")
	}
}

func TestDeleteRange_Persistence(t *testing.T) {
	fs, dir := newTestFS(t)
	cfg := &Config{FS: fs}

	db, err := OpenFlexDB(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	db.AllowReads()

	for c := byte('a'); c <= 'j'; c++ {
		if _, err := db.sess().Put(string([]byte{c}), []byte{c}, 0); err != nil {
			t.Fatal(err)
		}
	}

	n, _, err := db.sess().DeleteRange(true, "c", "g", true, true)
	if err != nil {
		t.Fatal(err)
	}
	if n != 5 {
		t.Fatalf("DeleteRange returned n=%d, want 5", n)
	}

	db.Close()

	// Reopen and verify
	db2 := openTestDBAt(fs, t, dir, cfg)
	defer db2.Close()

	for c := byte('a'); c <= 'b'; c++ {
		mustGet(t, db2, string([]byte{c}), string([]byte{c}))
	}
	for c := byte('c'); c <= 'g'; c++ {
		mustMiss(t, db2, string([]byte{c}))
	}
	for c := byte('h'); c <= 'j'; c++ {
		mustGet(t, db2, string([]byte{c}), string([]byte{c}))
	}
}

func TestDeleteRange_LargeFlushToFlexSpace(t *testing.T) {
	db, _ := openTestDB(t, nil)

	// Insert 10K keys, flush to FlexSpace, then delete middle range
	const total = 10000
	for i := 0; i < total; i++ {
		mustPut(t, db, fmt.Sprintf("k%05d", i), fmt.Sprintf("v%05d", i))
	}
	// Force flush to FlexSpace
	if err := db.sess().Sync(); err != nil {
		t.Fatal(err)
	}

	// Delete middle 5K [k02500, k07499] both inclusive
	n, _, err := db.sess().DeleteRange(true, "k02500", "k07499", true, true)
	if err != nil {
		t.Fatal(err)
	}
	if n != 5000 {
		t.Fatalf("DeleteRange returned n=%d, want 5000", n)
	}

	// Verify boundaries
	mustGet(t, db, "k02499", "v02499")
	mustMiss(t, db, "k02500")
	mustMiss(t, db, "k07499")
	mustGet(t, db, "k07500", "v07500")

	// Spot check some deleted keys
	for i := 2500; i < 7500; i += 500 {
		mustMiss(t, db, fmt.Sprintf("k%05d", i))
	}
	// Spot check surviving keys
	for i := 0; i < 2500; i += 500 {
		mustGet(t, db, fmt.Sprintf("k%05d", i), fmt.Sprintf("v%05d", i))
	}
	for i := 7500; i < total; i += 500 {
		mustGet(t, db, fmt.Sprintf("k%05d", i), fmt.Sprintf("v%05d", i))
	}
}

// TestDeleteRange_Bounds tests all four bound combinations: [,], [,), (,], (,)
func TestDeleteRange_Bounds(t *testing.T) {
	// keys: a, b, c, d, e
	// We'll test DeleteRange("b", "d", ...) with all four combos.

	setup := func(t *testing.T) *FlexDB {
		t.Helper()
		db, _ := openTestDB(t, nil)
		for c := byte('a'); c <= 'e'; c++ {
			mustPut(t, db, string([]byte{c}), string([]byte{c}))
		}
		return db
	}

	t.Run("both_inclusive", func(t *testing.T) {
		db := setup(t)
		n, _, err := db.sess().DeleteRange(true, "b", "d", true, true)
		if err != nil {
			t.Fatal(err)
		}
		if n != 3 {
			t.Fatalf("n=%d, want 3", n)
		}
		mustGet(t, db, "a", "a")
		mustMiss(t, db, "b")
		mustMiss(t, db, "c")
		mustMiss(t, db, "d")
		mustGet(t, db, "e", "e")
	})

	t.Run("beg_inclusive_end_exclusive", func(t *testing.T) {
		db := setup(t)
		// [b, d) => deletes b, c
		n, _, err := db.sess().DeleteRange(true, "b", "d", true, false)
		if err != nil {
			t.Fatal(err)
		}
		if n != 2 {
			t.Fatalf("n=%d, want 2", n)
		}
		mustGet(t, db, "a", "a")
		mustMiss(t, db, "b")
		mustMiss(t, db, "c")
		mustGet(t, db, "d", "d")
		mustGet(t, db, "e", "e")
	})

	t.Run("beg_exclusive_end_inclusive", func(t *testing.T) {
		db := setup(t)
		// (b, d] => deletes c, d
		n, _, err := db.sess().DeleteRange(true, "b", "d", false, true)
		if err != nil {
			t.Fatal(err)
		}
		if n != 2 {
			t.Fatalf("n=%d, want 2", n)
		}
		mustGet(t, db, "a", "a")
		mustGet(t, db, "b", "b")
		mustMiss(t, db, "c")
		mustMiss(t, db, "d")
		mustGet(t, db, "e", "e")
	})

	t.Run("both_exclusive", func(t *testing.T) {
		db := setup(t)
		// (b, d) => deletes c only
		n, _, err := db.sess().DeleteRange(true, "b", "d", false, false)
		if err != nil {
			t.Fatal(err)
		}
		if n != 1 {
			t.Fatalf("n=%d, want 1", n)
		}
		mustGet(t, db, "a", "a")
		mustGet(t, db, "b", "b")
		mustMiss(t, db, "c")
		mustGet(t, db, "d", "d")
		mustGet(t, db, "e", "e")
	})

	t.Run("equal_keys_both_inclusive", func(t *testing.T) {
		db := setup(t)
		// [c, c] => deletes c
		n, _, err := db.sess().DeleteRange(true, "c", "c", true, true)
		if err != nil {
			t.Fatal(err)
		}
		if n != 1 {
			t.Fatalf("n=%d, want 1", n)
		}
		mustGet(t, db, "b", "b")
		mustMiss(t, db, "c")
		mustGet(t, db, "d", "d")
	})

	t.Run("equal_keys_beg_exclusive", func(t *testing.T) {
		db := setup(t)
		// (c, c] => empty range
		n, _, err := db.sess().DeleteRange(true, "c", "c", false, true)
		if err != nil {
			t.Fatal(err)
		}
		if n != 0 {
			t.Fatalf("n=%d, want 0", n)
		}
		mustGet(t, db, "c", "c")
	})

	t.Run("equal_keys_end_exclusive", func(t *testing.T) {
		db := setup(t)
		// [c, c) => empty range
		n, _, err := db.sess().DeleteRange(true, "c", "c", true, false)
		if err != nil {
			t.Fatal(err)
		}
		if n != 0 {
			t.Fatalf("n=%d, want 0", n)
		}
		mustGet(t, db, "c", "c")
	})

	t.Run("equal_keys_both_exclusive", func(t *testing.T) {
		db := setup(t)
		// (c, c) => empty range
		n, _, err := db.sess().DeleteRange(true, "c", "c", false, false)
		if err != nil {
			t.Fatal(err)
		}
		if n != 0 {
			t.Fatalf("n=%d, want 0", n)
		}
		mustGet(t, db, "c", "c")
	})
}

// TestDeleteRange_BoundsFlexSpace tests bound combos after flushing to FlexSpace.
func TestDeleteRange_BoundsFlexSpace(t *testing.T) {
	setup := func(t *testing.T) *FlexDB {
		t.Helper()
		db, _ := openTestDB(t, nil)
		for c := byte('a'); c <= 'e'; c++ {
			mustPut(t, db, string([]byte{c}), string([]byte{c}))
		}
		if err := db.sess().Sync(); err != nil {
			t.Fatal(err)
		}
		return db
	}

	t.Run("both_inclusive", func(t *testing.T) {
		db := setup(t)
		n, _, err := db.sess().DeleteRange(true, "b", "d", true, true)
		if err != nil {
			t.Fatal(err)
		}
		if n != 3 {
			t.Fatalf("n=%d, want 3", n)
		}
		mustGet(t, db, "a", "a")
		mustMiss(t, db, "b")
		mustMiss(t, db, "c")
		mustMiss(t, db, "d")
		mustGet(t, db, "e", "e")
	})

	t.Run("beg_inclusive_end_exclusive", func(t *testing.T) {
		db := setup(t)
		n, _, err := db.sess().DeleteRange(true, "b", "d", true, false)
		if err != nil {
			t.Fatal(err)
		}
		if n != 2 {
			t.Fatalf("n=%d, want 2", n)
		}
		mustGet(t, db, "a", "a")
		mustMiss(t, db, "b")
		mustMiss(t, db, "c")
		mustGet(t, db, "d", "d")
		mustGet(t, db, "e", "e")
	})

	t.Run("beg_exclusive_end_inclusive", func(t *testing.T) {
		db := setup(t)
		n, _, err := db.sess().DeleteRange(true, "b", "d", false, true)
		if err != nil {
			t.Fatal(err)
		}
		if n != 2 {
			t.Fatalf("n=%d, want 2", n)
		}
		mustGet(t, db, "a", "a")
		mustGet(t, db, "b", "b")
		mustMiss(t, db, "c")
		mustMiss(t, db, "d")
		mustGet(t, db, "e", "e")
	})

	t.Run("both_exclusive", func(t *testing.T) {
		db := setup(t)
		n, _, err := db.sess().DeleteRange(true, "b", "d", false, false)
		if err != nil {
			t.Fatal(err)
		}
		if n != 1 {
			t.Fatalf("n=%d, want 1", n)
		}
		mustGet(t, db, "a", "a")
		mustGet(t, db, "b", "b")
		mustMiss(t, db, "c")
		mustGet(t, db, "d", "d")
		mustGet(t, db, "e", "e")
	})
}

// TestDeleteRange_AllGone tests the fast "delete all" path and that
// the DB is fully usable afterward.
func TestDeleteRange_AllGone(t *testing.T) {

	t.Run("memtable_only", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		for c := byte('a'); c <= 'z'; c++ {
			mustPut(t, db, string([]byte{c}), string([]byte{c}))
		}
		_, allGone, err := db.sess().DeleteRange(true, "a", "z", true, true)
		if err != nil {
			t.Fatal(err)
		}
		if !allGone {
			t.Fatal("expected allGone=true")
		}
		// DB should be empty and usable.
		for c := byte('a'); c <= 'z'; c++ {
			mustMiss(t, db, string([]byte{c}))
		}
		// Can write new data.
		mustPut(t, db, "new", "data")
		mustGet(t, db, "new", "data")
	})

	t.Run("after_flush", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		for i := 0; i < 500; i++ {
			mustPut(t, db, fmt.Sprintf("k%04d", i), fmt.Sprintf("v%04d", i))
		}
		if err := db.sess().Sync(); err != nil {
			t.Fatal(err)
		}
		_, allGone, err := db.sess().DeleteRange(true, "k0000", "k9999", true, true)
		if err != nil {
			t.Fatal(err)
		}
		if !allGone {
			t.Fatal("expected allGone=true")
		}
		for i := 0; i < 500; i++ {
			mustMiss(t, db, fmt.Sprintf("k%04d", i))
		}
		mustPut(t, db, "after", "wipe")
		mustGet(t, db, "after", "wipe")
	})

	t.Run("superset_range", func(t *testing.T) {
		// Range much larger than actual keys - still triggers allGone.
		db, _ := openTestDB(t, nil)
		mustPut(t, db, "m", "1")
		mustPut(t, db, "n", "2")
		_, allGone, err := db.sess().DeleteRange(true, "a", "z", true, true)
		if err != nil {
			t.Fatal(err)
		}
		if !allGone {
			t.Fatal("expected allGone=true")
		}
		mustMiss(t, db, "m")
		mustMiss(t, db, "n")
	})

	t.Run("not_allGone_partial", func(t *testing.T) {
		// Partial delete should NOT trigger allGone.
		db, _ := openTestDB(t, nil)
		mustPut(t, db, "a", "1")
		mustPut(t, db, "b", "2")
		mustPut(t, db, "c", "3")
		n, allGone, err := db.sess().DeleteRange(true, "b", "b", true, true)
		if err != nil {
			t.Fatal(err)
		}
		if allGone {
			t.Fatal("expected allGone=false for partial delete")
		}
		if n != 1 {
			t.Fatalf("n=%d, want 1", n)
		}
		mustGet(t, db, "a", "1")
		mustMiss(t, db, "b")
		mustGet(t, db, "c", "3")
	})

	t.Run("empty_db", func(t *testing.T) {
		// Deleting range from empty DB should be allGone (no-op reinit).
		db, _ := openTestDB(t, nil)
		_, allGone, err := db.sess().DeleteRange(true, "a", "z", true, true)
		if err != nil {
			t.Fatal(err)
		}
		if !allGone {
			t.Fatal("expected allGone=true for empty DB")
		}
	})

	t.Run("persistence_after_allGone", func(t *testing.T) {
		fs, dir := newTestFS(t)
		cfg := &Config{FS: fs}

		db, err := OpenFlexDB(dir, cfg)
		if err != nil {
			t.Fatal(err)
		}
		db.AllowReads()
		for c := byte('a'); c <= 'e'; c++ {
			if _, err := db.sess().Put(string([]byte{c}), []byte{c}, 0); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.sess().Sync(); err != nil {
			t.Fatal(err)
		}
		_, allGone, err := db.sess().DeleteRange(true, "a", "e", true, true)
		if err != nil {
			t.Fatal(err)
		}
		if !allGone {
			t.Fatal("expected allGone=true")
		}
		// Write new data post-wipe.
		if _, err := db.sess().Put("fresh", []byte("start"), 0); err != nil {
			t.Fatal(err)
		}
		db.Close()

		// Reopen and verify.
		db2 := openTestDBAt(fs, t, dir, cfg)
		defer db2.Close()
		for c := byte('a'); c <= 'e'; c++ {
			mustMiss(t, db2, string([]byte{c}))
		}
		mustGet(t, db2, "fresh", "start")
	})
}

func TestDeleteRange_AllGoneFastPathChecksSentinelIntervalMinimum(t *testing.T) {
	db, _ := openTestDB(t, nil)
	mustPut(t, db, "a", "1")
	mustPut(t, db, "b", "2")
	mustPut(t, db, "c", "3")
	if err := db.sess().Sync(); err != nil {
		t.Fatal(err)
	}

	n, allGone, err := db.sess().DeleteRange(true, "c", "c", true, true)
	if err != nil {
		t.Fatal(err)
	}
	if allGone {
		t.Fatal("DeleteRange of only the last key took allGone fast path")
	}
	if n != 1 {
		t.Fatalf("DeleteRange deleted %d keys, want 1", n)
	}
	mustGet(t, db, "a", "1")
	mustGet(t, db, "b", "2")
	mustMiss(t, db, "c")
}

func TestDeleteRange_ReturnsFlexSpaceDecodeError(t *testing.T) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	mustPut(t, db, "a", "1")
	mustPut(t, db, "b", "2")
	mustPut(t, db, "c", "3")
	if err := db.sess().Sync(); err != nil {
		t.Fatal(err)
	}
	corruptFirstFlexSpaceIntervalCRC(t, db)

	n, allGone, err := db.sess().DeleteRange(true, "a", "c", true, true)
	if err == nil {
		t.Fatalf("DeleteRange returned nil error after corrupted FlexSpace interval; n=%d allGone=%v", n, allGone)
	}
	if allGone {
		t.Fatal("DeleteRange took allGone fast path after corrupted FlexSpace interval")
	}
}

func TestFlexDB_GetReportsCorruptedSlottedInterval(t *testing.T) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	mustPut(t, db, "a", "1")
	mustPut(t, db, "b", "2")
	if err := db.sess().Sync(); err != nil {
		t.Fatal(err)
	}
	corruptFirstFlexSpaceIntervalCRC(t, db)

	db.AllowReads()
	val, found, _, _, err := db.sess().Get("a")
	if err == nil {
		t.Fatalf("Get returned nil error after corrupted FlexSpace interval; found=%v val=%q", found, val)
	}
}

func TestFlexDB_GetLoadErrorReleasesCacheEntry(t *testing.T) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	mustPut(t, db, "a", "1")
	mustPut(t, db, "b", "2")
	if err := db.sess().Sync(); err != nil {
		t.Fatal(err)
	}

	anchor, _ := firstFlexSpaceAnchor(t, db)
	origPsize := anchor.psize
	discardAllIntervalCacheForTest(db)
	anchor.psize = origPsize + 1
	defer func() {
		anchor.psize = origPsize
		discardAllIntervalCacheForTest(db)
	}()

	db.AllowReads()
	_, found, _, _, err := db.sess().Get("a")
	if err == nil {
		t.Fatalf("Get returned nil error after oversized anchor psize; found=%v", found)
	}
	fce := anchor.loadFce()
	if fce == nil {
		t.Fatal("expected failed load to leave a cache entry recording the load error")
	}
	if fce.loadErr == nil {
		t.Fatal("failed load cache entry did not record loadErr")
	}
	if got := atomic.LoadInt32(&fce.refcnt); got != 0 {
		t.Fatalf("failed load cache entry refcnt = %d, want 0 after Get returns error", got)
	}
}

func TestFlexDB_IteratorReportsCachedLoadErrorOnForwardAdvance(t *testing.T) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	val := bytes.Repeat([]byte("v"), int(vlogInlineThreshold))
	for i := 0; i < 300; i++ {
		key := fmt.Sprintf("k%04d", i)
		if _, err := db.sess().Put(key, val, 0); err != nil {
			t.Fatalf("Put(%q): %v", key, err)
		}
	}
	if err := db.sess().Sync(); err != nil {
		t.Fatal(err)
	}

	_, _ = firstFlexSpaceAnchor(t, db)
	badAnchor, _ := nthFlexSpaceAnchor(t, db, 1)
	discardAllIntervalCacheForTest(db)

	badErr := errors.New("cached load failure for test")
	badPartition := db.cache.getPartition(badAnchor)
	badFCE := &intervalCacheEntry{anchor: badAnchor, loadErr: badErr}
	badPartition.mu.Lock()
	badAnchor.storeFce(badFCE)
	badPartition.insertIntoClock(badFCE)
	badPartition.size += 32
	badPartition.mu.Unlock()
	defer discardAllIntervalCacheForTest(db)

	db.AllowReads()
	err := db.sess().View(func(ro *ReadOnlyTx) error {
		it := ro.NewIter()
		it.SeekFirst()
		for it.Valid() {
			it.Next()
		}
		return nil
	})
	if !errors.Is(err, badErr) {
		t.Fatalf("iterator View error = %v, want cached load error %v", err, badErr)
	}
	if got := atomic.LoadInt32(&badFCE.refcnt); got != 0 {
		t.Fatalf("cached load error entry refcnt = %d, want 0 after iterator returns error", got)
	}
}

func TestFlexDB_SyncReturnsErrorWhenInitialFlexSpaceInsertBorks(t *testing.T) {
	fs, dir := newTestFS(t)
	db, err := OpenFlexDB(dir, &Config{
		FS:                     fs,
		DisableBackgroundFlush: true,
	})
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}

	anchor := db.tree.root.anchors[0]
	origLoff := anchor.loff
	origPSize := anchor.psize
	defer db.Close()
	defer func() {
		anchor.loff = origLoff
		anchor.psize = origPSize
		anchor.unsorted = 0
		discardAllIntervalCacheForTest(db)
		db.mt.reset()
	}()

	db.AllowReads()
	if _, err := db.sess().Put("a", []byte("value"), 0); err != nil {
		t.Fatalf("Put: %v", err)
	}

	anchor.loff = 1 // makes putPassthroughInitial call ff.Insert past MaxLoff.
	syncErr, panicked := func() (err error, panicked bool) {
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("panic: %v", r)
				panicked = true
			}
		}()
		err = db.sess().Sync()
		return err, false
	}()
	if panicked {
		t.Fatalf("Sync panicked after FlexSpace Insert failed; want returned error: %v", syncErr)
	}
	if syncErr == nil {
		t.Fatal("Sync returned nil after FlexSpace Insert failed")
	}
	if !strings.Contains(syncErr.Error(), "putPassthroughInitial") ||
		!strings.Contains(syncErr.Error(), "insert") {
		t.Fatalf("Sync error = %v, want putPassthroughInitial insert context", syncErr)
	}
	if got := db.ff.Size(); got != 0 {
		t.Fatalf("FlexSpace size = %d after failed initial insert, want 0", got)
	}
	if anchor.psize != origPSize {
		t.Fatalf("anchor psize = %d after failed initial insert, want %d", anchor.psize, origPSize)
	}
	if fce := anchor.loadFce(); fce != nil && (fce.count != 0 || fce.dirty) {
		t.Fatalf("failed initial insert left cache entry count=%d dirty=%v, want empty clean entry", fce.count, fce.dirty)
	}
}

func TestFlexDB_VacuumVLOGReturnsFlexSpaceUpdateError(t *testing.T) {
	fs, dir := newTestFS(t)
	db, err := OpenFlexDB(dir, &Config{
		FS:                     fs,
		DisableBackgroundFlush: true,
	})
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	db.AllowReads()

	// Write the key twice so the VLOG holds a dead entry: VacuumVLOG
	// returns early (no rewrite) when there is no garbage to reclaim.
	for _, b := range []byte("xy") {
		largeVal := bytes.Repeat([]byte{b}, int(vlogInlineThreshold)+1)
		if _, err := db.sess().Put("big", largeVal, 0); err != nil {
			t.Fatalf("Put: %v", err)
		}
		if err := db.sess().Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}
	}

	anchor, _ := firstFlexSpaceAnchor(t, db)
	fce := anchor.loadFce()
	if fce == nil || fce.count != 1 || !fce.kvs[0].HasVPtr() {
		t.Fatalf("expected cached VLOG interval, fce=%#v", fce)
	}
	origPSize := anchor.psize
	origKVs := append([]KV(nil), fce.kvs[:fce.count]...)
	defer db.Close()
	defer func() {
		anchor.psize = origPSize
		copy(fce.kvs, origKVs)
		discardAllIntervalCacheForTest(db)
	}()

	anchor.psize = origPSize + 1 // cached load succeeds, but ff.Update is out of range.
	stats, err := db.sess().VacuumVLOG()
	if err == nil {
		t.Fatalf("VacuumVLOG returned nil after FlexSpace Update failed; stats=%v", stats)
	}
	if !strings.Contains(err.Error(), "vacuum: update FlexSpace") {
		t.Fatalf("VacuumVLOG error = %v, want update FlexSpace context", err)
	}
	if stats.EntriesCopied != 0 || stats.IntervalsRewritten != 0 {
		t.Fatalf("VacuumVLOG stats after failed update = copied %d rewritten %d, want 0/0",
			stats.EntriesCopied, stats.IntervalsRewritten)
	}
	if got, want := fce.kvs[0].Vptr, origKVs[0].Vptr; got != want {
		t.Fatalf("cached VPtr changed after failed VacuumVLOG update: got %+v want %+v", got, want)
	}
}

// ====================== DeleteRange includeLarge Tests ======================

func TestDeleteRange_SkipLargeValues(t *testing.T) {
	// Values > vlogInlineThreshold (64 bytes) go to VLOG -> HasVPtr=true.
	bigVal := makeTestValue(bigLen(200))
	smallVal := "small"

	t.Run("memtable_only", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		mustPut(t, db, "a", smallVal)
		mustPut(t, db, "b", bigVal)
		mustPut(t, db, "c", smallVal)
		mustPut(t, db, "d", bigVal)
		mustPut(t, db, "e", smallVal)

		// Delete range [a, e], skip large values.
		n, allGone, err := db.sess().DeleteRange(false, "a", "e", true, true)
		if err != nil {
			t.Fatal(err)
		}
		if allGone {
			t.Fatal("expected allGone=false when skipping large values")
		}
		if n != 3 {
			t.Fatalf("n=%d, want 3 (only small-value keys)", n)
		}
		// Small keys deleted.
		mustMiss(t, db, "a")
		mustMiss(t, db, "c")
		mustMiss(t, db, "e")
		// Large keys survive.
		val, ok, _, _, err := db.sess().Get("b")
		panicOn(err)
		if !ok {
			t.Fatal("large key 'b' should survive")
		}
		if string(val) != bigVal {
			t.Fatalf("large key 'b' wrong value: got %d bytes", len(val))
		}
		val, ok, _, _, err = db.sess().Get("d")
		panicOn(err)
		if !ok {
			t.Fatal("large key 'd' should survive")
		}
		if string(val) != bigVal {
			t.Fatalf("large key 'd' wrong value: got %d bytes", len(val))
		}
	})

	t.Run("after_flush", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		mustPut(t, db, "k1", smallVal)
		mustPut(t, db, "k2", bigVal)
		mustPut(t, db, "k3", smallVal)
		if err := db.sess().Sync(); err != nil {
			t.Fatal(err)
		}

		n, _, err := db.sess().DeleteRange(false, "k1", "k3", true, true)
		if err != nil {
			t.Fatal(err)
		}
		if n != 2 {
			t.Fatalf("n=%d, want 2", n)
		}
		mustMiss(t, db, "k1")
		mustMiss(t, db, "k3")
		val, ok, _, _, err := db.sess().Get("k2")
		panicOn(err)
		if !ok {
			t.Fatal("large key 'k2' should survive")
		}
		if string(val) != bigVal {
			t.Fatalf("large key 'k2' wrong value")
		}
	})

	t.Run("includeLarge_true_deletes_all", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		mustPut(t, db, "x", bigVal)
		mustPut(t, db, "y", smallVal)

		_, allGone, err := db.sess().DeleteRange(true, "x", "y", true, true)
		if err != nil {
			t.Fatal(err)
		}
		if !allGone {
			t.Fatal("expected allGone=true")
		}
		mustMiss(t, db, "x")
		mustMiss(t, db, "y")
	})

	t.Run("all_large_no_deletes", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		mustPut(t, db, "a", bigVal)
		mustPut(t, db, "b", bigVal)

		n, allGone, err := db.sess().DeleteRange(false, "a", "b", true, true)
		if err != nil {
			t.Fatal(err)
		}
		if allGone {
			t.Fatal("expected allGone=false")
		}
		if n != 0 {
			t.Fatalf("n=%d, want 0 (all keys are large)", n)
		}
		// Both keys survive.
		db.AllowReads()
		_, ok, _, _, err := db.sess().Get("a")
		panicOn(err)
		if !ok {
			t.Fatal("key 'a' should survive")
		}
		_, ok, _, _, err = db.sess().Get("b")
		panicOn(err)
		if !ok {
			t.Fatal("key 'b' should survive")
		}
	})
}

// ====================== Clear Tests ======================

func TestClear(t *testing.T) {

	t.Run("clear_all", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		for i := 0; i < 50; i++ {
			mustPut(t, db, fmt.Sprintf("k%03d", i), fmt.Sprintf("v%03d", i))
		}
		allGone, err := db.sess().Clear(true)
		if err != nil {
			t.Fatal(err)
		}
		if !allGone {
			t.Fatal("expected allGone=true")
		}
		for i := 0; i < 50; i++ {
			mustMiss(t, db, fmt.Sprintf("k%03d", i))
		}
		// DB is usable after clear.
		mustPut(t, db, "new", "data")
		mustGet(t, db, "new", "data")
	})

	t.Run("clear_all_after_flush", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		for i := 0; i < 50; i++ {
			mustPut(t, db, fmt.Sprintf("k%03d", i), fmt.Sprintf("v%03d", i))
		}
		if err := db.sess().Sync(); err != nil {
			t.Fatal(err)
		}
		allGone, err := db.sess().Clear(true)
		if err != nil {
			t.Fatal(err)
		}
		if !allGone {
			t.Fatal("expected allGone=true")
		}
		for i := 0; i < 50; i++ {
			mustMiss(t, db, fmt.Sprintf("k%03d", i))
		}
	})

	t.Run("clear_small_only", func(t *testing.T) {
		bigVal := makeTestValue(bigLen(200))
		db, _ := openTestDB(t, nil)
		mustPut(t, db, "a", "small1")
		mustPut(t, db, "b", bigVal)
		mustPut(t, db, "c", "small2")
		mustPut(t, db, "d", bigVal)

		allGone, err := db.sess().Clear(false)
		if err != nil {
			t.Fatal(err)
		}
		if allGone {
			t.Fatal("expected allGone=false when skipping large values")
		}
		mustMiss(t, db, "a")
		mustMiss(t, db, "c")
		val, ok, _, _, err := db.sess().Get("b")
		panicOn(err)
		if !ok {
			t.Fatal("large key 'b' should survive")
		}
		if string(val) != bigVal {
			t.Fatalf("wrong value for 'b'")
		}
		val, ok, _, _, err = db.sess().Get("d")
		panicOn(err)
		if !ok {
			t.Fatal("large key 'd' should survive")
		}
		if string(val) != bigVal {
			t.Fatalf("wrong value for 'd'")
		}
	})

	t.Run("clear_small_after_flush", func(t *testing.T) {
		bigVal := makeTestValue(bigLen(200))
		db, _ := openTestDB(t, nil)
		mustPut(t, db, "x", "tiny")
		mustPut(t, db, "y", bigVal)
		if err := db.sess().Sync(); err != nil {
			t.Fatal(err)
		}
		allGone, err := db.sess().Clear(false)
		if err != nil {
			t.Fatal(err)
		}
		if allGone {
			t.Fatal("expected allGone=false")
		}
		mustMiss(t, db, "x")
		val, ok, _, _, err := db.sess().Get("y")
		panicOn(err)
		if !ok {
			t.Fatal("large key 'y' should survive")
		}
		if string(val) != bigVal {
			t.Fatalf("wrong value for 'y'")
		}
	})

	t.Run("clear_small_returns_flexspace_decode_error", func(t *testing.T) {
		db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
		mustPut(t, db, "a", "small1")
		mustPut(t, db, "b", "small2")
		if err := db.sess().Sync(); err != nil {
			t.Fatal(err)
		}
		corruptFirstFlexSpaceIntervalCRC(t, db)

		allGone, err := db.sess().Clear(false)
		if err == nil {
			t.Fatalf("Clear(false) returned nil error after corrupted FlexSpace interval; allGone=%v", allGone)
		}
		if allGone {
			t.Fatal("Clear(false) returned allGone=true")
		}
	})

	t.Run("clear_empty_db", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		allGone, err := db.sess().Clear(true)
		if err != nil {
			t.Fatal(err)
		}
		if !allGone {
			t.Fatal("expected allGone=true for empty DB")
		}
	})

	t.Run("clear_persistence", func(t *testing.T) {
		fs, dir := newTestFS(t)
		cfg := &Config{FS: fs}

		db, err := OpenFlexDB(dir, cfg)
		if err != nil {
			t.Fatal(err)
		}
		db.AllowReads()
		for i := 0; i < 20; i++ {
			if _, err := db.sess().Put(fmt.Sprintf("k%02d", i), []byte(fmt.Sprintf("v%02d", i)), 0); err != nil {
				t.Fatal(err)
			}
		}
		allGone, err := db.sess().Clear(true)
		if err != nil {
			t.Fatal(err)
		}
		if !allGone {
			t.Fatal("expected allGone=true")
		}
		if _, err := db.sess().Put("post", []byte("clear"), 0); err != nil {
			t.Fatal(err)
		}
		db.Close()

		db2 := openTestDBAt(fs, t, dir, cfg)
		defer db2.Close()
		for i := 0; i < 20; i++ {
			mustMiss(t, db2, fmt.Sprintf("k%02d", i))
		}
		mustGet(t, db2, "post", "clear")
	})
}

func TestLen(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		db.AllowReads()
		if n := must(db.sess().LenExact()); n != 0 {
			t.Fatalf("empty DB Len() = %d, want 0", n)
		}
		big, small := must2(db.sess().LenBigSmallExact())
		if big != 0 || small != 0 {
			t.Fatalf("empty DB LenBigSmall() = (%d,%d), want (0,0)", big, small)
		}
	})

	t.Run("put_small_keys", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		N := 50
		for i := 0; i < N; i++ {
			db.sess().Put(fmt.Sprintf("key%04d", i), []byte("val"), 0)
		}
		db.AllowReads()
		if n := must(db.sess().LenExact()); n != int64(N) {
			t.Fatalf("Len() = %d, want %d", n, N)
		}
		big, small := must2(db.sess().LenBigSmallExact())
		if big != 0 || small != int64(N) {
			t.Fatalf("LenBigSmall() = (%d,%d), want (0,%d)", big, small, N)
		}
	})

	t.Run("put_large_values", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		largeVal := make([]byte, bigLen(128)) // > vlogInlineThreshold
		for i := range largeVal {
			largeVal[i] = byte(i)
		}
		N := 10
		for i := 0; i < N; i++ {
			db.sess().Put(fmt.Sprintf("big%04d", i), largeVal, 0)
		}
		db.AllowReads()
		if n := must(db.sess().LenExact()); n != int64(N) {
			t.Fatalf("Len() = %d, want %d", n, N)
		}
		big, small := must2(db.sess().LenBigSmallExact())
		if big != int64(N) || small != 0 {
			t.Fatalf("LenBigSmall() = (%d,%d), want (%d,0)", big, small, N)
		}
	})

	t.Run("overwrite_small_to_big", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		key := "mykey"
		db.sess().Put(key, []byte("small"), 0)
		db.AllowReads()
		if big, small := must2(db.sess().LenBigSmallExact()); big != 0 || small != 1 {
			t.Fatalf("after small put: (%d,%d), want (0,1)", big, small)
		}
		largeVal := make([]byte, bigLen(128))
		db.sess().Put(key, largeVal, 0)
		if n := must(db.sess().LenExact()); n != 1 {
			t.Fatalf("Len() = %d, want 1", n)
		}
		big, small := must2(db.sess().LenBigSmallExact())
		if big != 1 || small != 0 {
			t.Fatalf("after big overwrite: (%d,%d), want (1,0)", big, small)
		}
	})

	t.Run("overwrite_big_to_small", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		key := "mykey"
		largeVal := make([]byte, bigLen(128))
		db.sess().Put(key, largeVal, 0)
		db.AllowReads()
		if big, small := must2(db.sess().LenBigSmallExact()); big != 1 || small != 0 {
			t.Fatalf("after big put: (%d,%d), want (1,0)", big, small)
		}
		db.sess().Put(key, []byte("small"), 0)
		if n := must(db.sess().LenExact()); n != 1 {
			t.Fatalf("Len() = %d, want 1", n)
		}
		big, small := must2(db.sess().LenBigSmallExact())
		if big != 0 || small != 1 {
			t.Fatalf("after small overwrite: (%d,%d), want (0,1)", big, small)
		}
	})

	t.Run("delete_key", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		db.sess().Put("a", []byte("1"), 0)
		db.sess().Put("b", []byte("2"), 0)
		db.sess().Put("c", []byte("3"), 0)
		db.AllowReads()
		if n := must(db.sess().LenExact()); n != 3 {
			t.Fatalf("Len() = %d, want 3", n)
		}
		db.sess().Delete("b")
		if n := must(db.sess().LenExact()); n != 2 {
			t.Fatalf("after Del: Len() = %d, want 2", n)
		}
	})

	t.Run("delete_nonexistent", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		db.sess().Put("a", []byte("1"), 0)
		db.sess().Delete("nonexistent")
		db.AllowReads()
		if n := must(db.sess().LenExact()); n != 1 {
			t.Fatalf("Len() = %d, want 1", n)
		}
	})

	t.Run("tombstone_overwrites_tombstone", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		db.sess().Put("a", []byte("1"), 0)
		db.sess().Delete("a")
		db.AllowReads()
		if n := must(db.sess().LenExact()); n != 0 {
			t.Fatalf("after first Del: Len() = %d, want 0", n)
		}
		db.sess().Delete("a") // delete again
		if n := must(db.sess().LenExact()); n != 0 {
			t.Fatalf("after second Del: Len() = %d, want 0", n)
		}
	})

	t.Run("reinsert_after_delete", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		db.sess().Put("a", []byte("1"), 0)
		db.sess().Delete("a")
		db.AllowReads()
		if n := must(db.sess().LenExact()); n != 0 {
			t.Fatalf("after Del: Len() = %d, want 0", n)
		}
		db.sess().Put("a", []byte("2"), 0)
		if n := must(db.sess().LenExact()); n != 1 {
			t.Fatalf("after re-Put: Len() = %d, want 1", n)
		}
	})

	t.Run("clear", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		for i := 0; i < 20; i++ {
			db.sess().Put(fmt.Sprintf("k%02d", i), []byte("v"), 0)
		}
		db.AllowReads()
		if n := must(db.sess().LenExact()); n != 20 {
			t.Fatalf("Len() = %d, want 20", n)
		}
		db.sess().Clear(false)
		if n := must(db.sess().LenExact()); n != 0 {
			t.Fatalf("after Clear: Len() = %d, want 0", n)
		}
		big, small := must2(db.sess().LenBigSmallExact())
		if big != 0 || small != 0 {
			t.Fatalf("after Clear: LenBigSmall() = (%d,%d), want (0,0)", big, small)
		}
	})

	t.Run("persistence", func(t *testing.T) {
		fs, dir := newTestFS(t)
		cfg := &Config{FS: fs}
		db, err := OpenFlexDB(dir, cfg)
		if err != nil {
			t.Fatal(err)
		}
		db.AllowReads()
		N := 30
		largeVal := make([]byte, bigLen(128))
		for i := 0; i < N; i++ {
			if i%3 == 0 {
				db.sess().Put(fmt.Sprintf("key%04d", i), largeVal, 0)
			} else {
				db.sess().Put(fmt.Sprintf("key%04d", i), []byte("small"), 0)
			}
		}
		// Delete a few
		db.sess().Delete("key0003")
		db.sess().Delete("key0006")

		wantLen := must(db.sess().LenExact())
		wantBig, wantSmall := must2(db.sess().LenBigSmallExact())
		db.Close()

		db2, err := OpenFlexDB(dir, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer db2.Close()
		db2.AllowReads()
		if n := must(db2.sess().LenExact()); n != wantLen {
			t.Fatalf("after reopen: Len() = %d, want %d", n, wantLen)
		}
		big, small := must2(db2.sess().LenBigSmallExact())
		if big != wantBig || small != wantSmall {
			t.Fatalf("after reopen: LenBigSmall() = (%d,%d), want (%d,%d)", big, small, wantBig, wantSmall)
		}
	})

	t.Run("after_flush", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		N := 100
		for i := 0; i < N; i++ {
			db.sess().Put(fmt.Sprintf("key%04d", i), []byte("val"), 0)
		}
		db.sess().Sync()
		db.AllowReads()
		if n := must(db.sess().LenExact()); n != int64(N) {
			t.Fatalf("after Sync: Len() = %d, want %d", n, N)
		}
		// Add more after flush
		for i := N; i < N+20; i++ {
			db.sess().Put(fmt.Sprintf("key%04d", i), []byte("val"), 0)
		}
		if n := must(db.sess().LenExact()); n != int64(N+20) {
			t.Fatalf("after more puts: Len() = %d, want %d", n, N+20)
		}
	})

	t.Run("mixed_memtable_and_flexspace", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		// Put keys, flush to FlexSpace
		for i := 0; i < 50; i++ {
			db.sess().Put(fmt.Sprintf("key%04d", i), []byte("val"), 0)
		}
		db.sess().Sync()
		// Overwrite some from memtable (shadow FlexSpace)
		for i := 0; i < 10; i++ {
			db.sess().Put(fmt.Sprintf("key%04d", i), []byte("newval"), 0)
		}
		// Delete some
		for i := 10; i < 15; i++ {
			db.sess().Delete(fmt.Sprintf("key%04d", i))
		}
		// Add new keys in memtable
		for i := 50; i < 60; i++ {
			db.sess().Put(fmt.Sprintf("key%04d", i), []byte("val"), 0)
		}
		// Expected: 50 original - 5 deleted + 10 new = 55
		db.AllowReads()
		if n := must(db.sess().LenExact()); n != 55 {
			t.Fatalf("mixed: Len() = %d, want 55", n)
		}
	})

	t.Run("batch", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		b := db.sess().NewBatch()
		for i := 0; i < 25; i++ {
			b.Set(fmt.Sprintf("bk%04d", i), []byte("bv"), 0)
		}
		b.Commit(false)
		db.AllowReads()
		if n := must(db.sess().LenExact()); n != 25 {
			t.Fatalf("after batch: Len() = %d, want 25", n)
		}

		// Batch with overwrites
		b2 := db.sess().NewBatch()
		for i := 0; i < 10; i++ {
			b.Set(fmt.Sprintf("bk%04d", i), []byte("updated"), 0)
		}
		b2.Commit(false)
		if n := must(db.sess().LenExact()); n != 25 {
			t.Fatalf("after overwrite batch: Len() = %d, want 25", n)
		}
	})

	t.Run("delete_range", func(t *testing.T) {
		db, _ := openTestDB(t, nil)
		for i := 0; i < 20; i++ {
			db.sess().Put(fmt.Sprintf("key%04d", i), []byte("val"), 0)
		}
		db.AllowReads()
		if n := must(db.sess().LenExact()); n != 20 {
			t.Fatalf("Len() = %d, want 20", n)
		}
		// Delete range [key0005, key0014] - should delete 10 keys (0005..0014)
		db.sess().DeleteRange(false, "key0005", "key0014", true, true)
		want := int64(10) // 20 - 10 = 10
		if n := must(db.sess().LenExact()); n != want {
			t.Fatalf("after DeleteRange: Len() = %d, want %d", n, want)
		}
	})
}

func TestFlexDB_ZeroLengthValueEquivalence(t *testing.T) {
	db, _ := openTestDB(t, nil)

	_, err := db.sess().Put("setkey", nil, 0)
	if err != nil {
		t.Fatal(err)
	}

	db.AllowReads()
	val, found, _, _, err := db.sess().Get("setkey")
	panicOn(err)
	if !found {
		t.Fatal("zero-length key should be found")
	}
	if len(val) != 0 {
		t.Fatalf("expected zero-length value, got %q", val)
	}
	if val != nil {
		t.Fatalf("expected canonical nil slice for zero-length value, got %#v", val)
	}

	if must(db.sess().LenExact()) != 1 {
		t.Fatalf("expected Len=1, got %d", must(db.sess().LenExact()))
	}

	// Now actually delete it
	err = db.sess().Delete("setkey")
	if err != nil {
		t.Fatal(err)
	}

	_, found, _, _, err = db.sess().Get("setkey")
	panicOn(err)
	if found {
		t.Fatal("deleted key should not be found")
	}
	if must(db.sess().LenExact()) != 0 {
		t.Fatalf("expected Len=0, got %d", must(db.sess().LenExact()))
	}

	_, err = db.sess().Put("setkey2", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	err = db.sess().Sync()
	if err != nil {
		t.Fatal(err)
	}

	val, found, _, _, err = db.sess().Get("setkey2")
	panicOn(err)
	if !found {
		t.Fatal("zero-length key should survive Sync")
	}
	if len(val) != 0 {
		t.Fatalf("expected zero-length value after Sync, got %q", val)
	}
	if val != nil {
		t.Fatalf("expected canonical nil slice after Sync, got %#v", val)
	}

	var vtyp0, vtyp1 uint64
	vtyp0 = 123

	_, err = db.sess().Put("emptykey", []byte{}, vtyp0)
	if err != nil {
		t.Fatal(err)
	}
	val, found, vtyp1, _, err = db.sess().Get("emptykey")
	panicOn(err)
	if !found {
		t.Fatal("empty-value key should be found")
	}
	if len(val) != 0 {
		t.Fatalf("expected []byte{} to read back as a zero-length value, got %q", val)
	}
	if val != nil {
		t.Fatalf("expected []byte{} to read back as canonical nil, got %#v", val)
	}
	if must(db.sess().LenExact()) != 2 {
		t.Fatalf("expected Len=2, got %d", must(db.sess().LenExact()))
	}
	if vtyp1 != vtyp0 {
		t.Fatalf("expected vtyp1(%v) to equal vtyp0(%v)", vtyp1, vtyp0)
	}
}
