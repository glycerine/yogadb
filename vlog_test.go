package yogadb

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"path/filepath"
	"strings"

	"testing"

	"github.com/glycerine/vfs"
)

type shortWriteAtFileForTest struct {
	vfs.File
}

func (f shortWriteAtFileForTest) WriteAt(p []byte, off int64) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	return len(p) - 1, nil
}

type shortCountReadAtFileForTest struct {
	vfs.File
}

func (f shortCountReadAtFileForTest) ReadAt(p []byte, off int64) (int, error) {
	n, err := f.File.ReadAt(p, off)
	if err != nil {
		return n, err
	}
	if n == 0 {
		return 0, nil
	}
	return n - 1, nil
}

// ====================== VLOG Value Separation Tests ======================

// makeTestValue creates a deterministic value of the given size.
func makeTestValue(size int) string {
	b := make([]byte, size)
	for i := range b {
		b[i] = byte('A' + (i % 26))
	}
	return string(b)
}

func TestValueLogReadRejectsInvalidVPtrsBeforeAllocation(t *testing.T) {
	fs, dir := newTestFS(t)
	vl, err := openValueLog(filepath.Join(dir, "LARGE.VLOG"), fs)
	if err != nil {
		t.Fatalf("openValueLog: %v", err)
	}
	defer vl.close()

	maxInt := int(^uint(0) >> 1)
	cases := []struct {
		name       string
		vp         VPtr
		wantErrSub string
	}{
		{name: "zero inline length", vp: VPtr{Length: 0}, wantErrSub: "invalid VPtr length"},
		{name: "inline threshold length", vp: VPtr{Length: vlogInlineThreshold}, wantErrSub: "invalid VPtr length"},
		{name: "tombstone", vp: VPtr{Length: rawVlenTombstone}, wantErrSub: "tombstone"},
		{name: "impossible allocation length", vp: VPtr{Length: uint64(maxInt)}, wantErrSub: "too large"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("valueLog.read panicked for %s VPtr: %v", tc.name, r)
				}
			}()
			const x = false
			_, err := vl.read(tc.vp)
			if err == nil {
				t.Fatalf("valueLog.read(%#v) error = nil, want %q", tc.vp, tc.wantErrSub)
			}
			if !strings.Contains(err.Error(), tc.wantErrSub) {
				t.Fatalf("valueLog.read(%#v) error = %v, want substring %q", tc.vp, err, tc.wantErrSub)
			}
		})
	}
}

func TestValueLogAppendRejectsShortWriteAt(t *testing.T) {
	fs, dir := newTestFS(t)
	vl, err := openValueLog(filepath.Join(dir, "LARGE.VLOG"), fs)
	if err != nil {
		t.Fatalf("openValueLog: %v", err)
	}
	defer vl.close()
	vl.fd = shortWriteAtFileForTest{File: vl.fd}

	// Small appends are buffered; the short write surfaces when the buffer
	// is written out (before any WAL write, FlexSpace sync, or fsync).
	_, err = vl.append([]byte(makeTestValue(128)), HLC(1))
	if err == nil {
		err = vl.flushBuf()
	}
	if err == nil {
		t.Fatal("valueLog.append accepted a short WriteAt with nil error")
	}
	if !strings.Contains(err.Error(), "short write") {
		t.Fatalf("valueLog.append err=%v, want short write", err)
	}
}

func TestValueLogCloseThenReopenIsSafe(t *testing.T) {
	fs := vfs.NewMem()
	dir := "/db"
	path := filepath.Join(dir, "LARGE.VLOG")
	if err := fs.MkdirAll(dir, 0755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	vl, err := openValueLog(path, fs)
	if err != nil {
		t.Fatalf("openValueLog: %v", err)
	}
	if _, err := vl.close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := vl.reopen(path); err != nil {
		t.Fatalf("reopen after close: %v", err)
	}
	if vl.fd == nil || isNil(vl.fd) {
		t.Fatalf("reopen left valueLog with nil fd")
	}
	if _, err := vl.close(); err != nil {
		t.Fatalf("final close: %v", err)
	}
}

func TestValueLogReadRejectsShortReadAtCount(t *testing.T) {
	fs, dir := newTestFS(t)
	vl, err := openValueLog(filepath.Join(dir, "LARGE.VLOG"), fs)
	if err != nil {
		t.Fatalf("openValueLog: %v", err)
	}
	defer vl.close()

	vp, err := vl.append([]byte(makeTestValue(bigLen(128))), HLC(1))
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	panicOn(vl.flushBuf()) // so the read goes to the file, not the append buffer
	vl.fd = shortCountReadAtFileForTest{File: vl.fd}

	const x = false
	_, err = vl.read(vp)
	if err == nil {
		t.Fatal("valueLog.read accepted a short ReadAt count with nil error")
	}
	if !strings.Contains(err.Error(), "short read") && !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("valueLog.read err=%v, want short read", err)
	}
}

// TestFlexDB_VLOG_SmallInlineLargeVLOG verifies that small values stay inline
// and large values go to the VLOG file.
func TestFlexDB_VLOG_SmallInlineLargeVLOG(t *testing.T) {
	fs, dir := newTestFS(t)
	db := openTestDBAt(fs, t, dir, nil)

	smallVal := makeTestValue(32)  // <= vlogInlineThreshold (64)
	largeVal := makeTestValue(128) // above threshold

	mustPut(t, db, "small", smallVal)
	mustPut(t, db, "large", largeVal)
	mustGet(t, db, "small", smallVal)
	mustGet(t, db, "large", largeVal)

	// VLOG file should exist since we wrote a large value.
	vlogPath := filepath.Join(dir, "LARGE.VLOG")
	if !fileExists(fs, vlogPath) {
		t.Fatal("LARGE.VLOG file should exist after writing a large value")
	}
	db.Close()
}

// TestFlexDB_VLOG_PutGetMemtable tests Get of a large value before Sync (memtable path).
func TestFlexDB_VLOG_PutGetMemtable(t *testing.T) {
	db, _ := openTestDB(t, nil)
	val := makeTestValue(200)
	mustPut(t, db, "k", val)
	mustGet(t, db, "k", val)
}

// TestFlexDB_VLOG_PutSyncGet tests that a large value survives Sync (FlexSpace VPtr round-trip).
func TestFlexDB_VLOG_PutSyncGet(t *testing.T) {
	db, _ := openTestDB(t, nil)
	val := makeTestValue(256)
	mustPut(t, db, "key1", val)
	db.Sync()
	mustGet(t, db, "key1", val)
}

// TestFlexDB_VLOG_Persistence tests that a large value survives Close + reopen.
func TestFlexDB_VLOG_Persistence(t *testing.T) {
	fs, dir := newTestFS(t)
	val := makeTestValue(300)

	db := openTestDBAt(fs, t, dir, nil)
	mustPut(t, db, "persist_key", val)
	db.Sync()
	db.Close()

	db2 := openTestDBAt(fs, t, dir, nil)
	defer db2.Close()
	mustGet(t, db2, "persist_key", val)
}

// TestFlexDB_VLOG_WALRecovery tests that a large VPtr in the WAL survives recovery.
func TestFlexDB_VLOG_WALRecovery(t *testing.T) {
	fs, dir := newTestFS(t)
	val := makeTestValue(500)

	db := openTestDBAt(fs, t, dir, nil)
	mustPut(t, db, "wal_key", val)
	// Flush WAL but don't Sync to FlexSpace.
	if err := db.flushMemWal(); err != nil {
		t.Fatalf("flush memwal: %v", err)
	}
	db.Close()

	db2 := openTestDBAt(fs, t, dir, nil)
	defer db2.Close()
	mustGet(t, db2, "wal_key", val)
}

// TestFlexDB_VLOG_MixedSizes tests values of various sizes around the threshold.
func TestFlexDB_VLOG_MixedSizes(t *testing.T) {
	db, _ := openTestDB(t, nil)
	sizes := []int{32, 63, 64, 128, 3000}
	for _, sz := range sizes {
		key := fmt.Sprintf("k_%d", sz)
		val := makeTestValue(sz)
		mustPut(t, db, key, val)
	}
	db.Sync()
	for _, sz := range sizes {
		key := fmt.Sprintf("k_%d", sz)
		val := makeTestValue(sz)
		mustGet(t, db, key, val)
	}
}

// TestFlexDB_VLOG_Overwrite tests overwriting a large value returns the new value.
func TestFlexDB_VLOG_Overwrite(t *testing.T) {
	db, _ := openTestDB(t, nil)
	val1 := makeTestValue(128)
	val2 := makeTestValue(256)
	mustPut(t, db, "ow", val1)
	db.Sync()
	mustPut(t, db, "ow", val2)
	db.Sync()
	mustGet(t, db, "ow", val2)
}

// TestFlexDB_VLOG_Delete tests that deleting a large-value key works after Sync.
func TestFlexDB_VLOG_Delete(t *testing.T) {
	db, _ := openTestDB(t, nil)
	val := makeTestValue(128)
	mustPut(t, db, "del", val)
	db.Sync()
	mustGet(t, db, "del", val)
	mustDelete(t, db, "del")
	db.Sync()
	mustMiss(t, db, "del")
}

// TestFlexDB_VLOG_Batch tests Batch with mixed small/large values.
func TestFlexDB_VLOG_Batch(t *testing.T) {
	db, _ := openTestDB(t, nil)
	b := db.NewBatch()
	b.Set("small", []byte("tiny"), 0)
	b.Set("big", []byte(makeTestValue(200)), 0)
	if _, err := b.Commit(false); err != nil {
		t.Fatal(err)
	}
	mustGet(t, db, "small", "tiny")
	mustGet(t, db, "big", makeTestValue(200))
	db.Sync()
	mustGet(t, db, "small", "tiny")
	mustGet(t, db, "big", makeTestValue(200))
}

// TestFlexDB_VLOG_Ascend tests Ascend/Descend with large values after Sync.
// This exercises the loadInterval VPtr copy fix.
func TestFlexDB_VLOG_Ascend(t *testing.T) {
	db, _ := openTestDB(t, nil)
	keys := []string{"aaa", "bbb", "ccc"}
	vals := make(map[string]string)
	for _, k := range keys {
		v := makeTestValue(128 + len(k))
		vals[k] = v
		mustPut(t, db, k, v)
	}
	db.Sync()

	// Ascend and verify values
	var gotKeys []string
	db.View(func(roDB *ReadOnlyTx) error {
		roDB.Ascend("", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
			k := string(key)
			gotKeys = append(gotKeys, k)
			want := vals[k]
			if string(value) != want {
				t.Errorf("Ascend: key=%q got len=%d, want len=%d", k, len(value), len(want))
			}
			return true
		})
		return nil
	})
	if len(gotKeys) != 3 {
		t.Fatalf("Ascend got %d keys, want 3", len(gotKeys))
	}

	// Descend
	var descKeys []string
	db.View(func(roDB *ReadOnlyTx) error {
		roDB.Descend("", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
			k := string(key)
			descKeys = append(descKeys, k)
			want := vals[k]
			if string(value) != want {
				t.Errorf("Descend: key=%q got len=%d, want len=%d", k, len(value), len(want))
			}
			return true
		})
		return nil
	})
	if len(descKeys) != 3 {
		t.Fatalf("Descend got %d keys, want 3", len(descKeys))
	}
}

func TestViewAscendReturnsErrorForCorruptVLOGValue(t *testing.T) {
	fs, dir := newTestFS(t)
	db := openTestDBAt(fs, t, dir, &Config{DisableBackgroundFlush: true})
	defer db.Close()

	val := makeTestValue(bigLen(256))
	mustPut(t, db, "large-corrupt", val)
	if err := db.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}

	kvc, exact, err := db.Find(Exact|LAZY_LARGE, "large-corrupt")
	if err != nil {
		t.Fatalf("Find LAZY_LARGE: %v", err)
	}
	if !exact || kvc == nil || !kvc.HasVPtr() {
		t.Fatalf("Find LAZY_LARGE exact=%v kvc=%#v, want VPtr-backed result", exact, kvc)
	}
	vp := kvc.Vptr
	kvc.Close()

	fd, err := fs.OpenReadWrite(filepath.Join(dir, "LARGE.VLOG"), vfs.WriteCategoryUnspecified)
	if err != nil {
		t.Fatalf("open LARGE.VLOG for corruption: %v", err)
	}
	n, err := fd.WriteAt([]byte{0xff}, int64(vp.Offset)+vlogEntryHeaderSize)
	if err != nil || n != 1 {
		t.Fatalf("corrupt LARGE.VLOG: n=%d err=%v", n, err)
	}
	if err := fd.Close(); err != nil {
		t.Fatalf("close corrupted LARGE.VLOG: %v", err)
	}

	var viewErr error
	didPanic := false
	func() {
		defer func() {
			if r := recover(); r != nil {
				didPanic = true
			}
		}()
		viewErr = db.View(func(ro *ReadOnlyTx) error {
			ro.Ascend("", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
				return true
			})
			return nil
		})
	}()
	if didPanic {
		t.Fatal("View/Ascend panicked for corrupt VLOG value; want returned error")
	}
	if viewErr == nil {
		t.Fatal("View/Ascend returned nil error for corrupt VLOG value")
	}
}

// TestFlexDB_VLOG_Merge tests Merge on a key with a large value.
func TestFlexDB_VLOG_Merge(t *testing.T) {
	db, _ := openTestDB(t, nil)
	val := makeTestValue(128)
	mustPut(t, db, "mkey", val)
	db.Sync()

	err := db.Merge("mkey", func(old []byte, exists bool, oldVtyp uint64) (newValue []byte, doWrite bool, doDelete bool, newVtyp uint64) {
		if !exists {
			t.Fatal("Merge: key should exist")
		}
		if string(old) != val {
			t.Fatalf("Merge: old value mismatch (len %d vs %d)", len(old), len(val))
		}
		newValue = []byte("merged_result")
		doWrite = true
		return
	})
	if err != nil {
		t.Fatal(err)
	}
	mustGet(t, db, "mkey", "merged_result")
}

/* DisableVLOG disabled; it is not supported: all the kv128 encoding assumes VLOG
and we would have to thread a *Config for the flag to tons of places that
currently do not take a *Config at all: iter.go iterators, db.go kv128Encode() etc.

// TestFlexDB_VLOG_DisableVLOG tests that with DisableVLOG, large values stay inline.
func TestFlexDB_VLOG_DisableVLOG(t *testing.T) {
	fs, dir := newTestFS(t)
	cfg := &Config{DisableVLOG: true, FS: fs}
	db := openTestDBAt(fs, t, dir, cfg)

	val := makeTestValue(128)
	mustPut(t, db, "k", val)
	mustGet(t, db, "k", val)

	vlogPath := filepath.Join(dir, "LARGE.VLOG")
	if fileExists(fs, vlogPath) {
		t.Fatal("VLOG file should NOT exist when DisableVLOG is true")
	}
	db.Close()
}
*/

// TestFlexDB_VLOG_ThresholdBoundary tests values at the exact threshold boundary.
func TestFlexDB_VLOG_ThresholdBoundary(t *testing.T) {
	fs, dir := newTestFS(t)
	db := openTestDBAt(fs, t, dir, nil)

	below := makeTestValue(63)       // inline
	atThreshold := makeTestValue(64) // VLOG

	mustPut(t, db, "below", below)
	mustPut(t, db, "at", atThreshold)
	db.Sync()
	mustGet(t, db, "below", below)
	mustGet(t, db, "at", atThreshold)
	db.Close()

	db2 := openTestDBAt(fs, t, dir, nil)
	defer db2.Close()
	mustGet(t, db2, "below", below)
	mustGet(t, db2, "at", atThreshold)
}

// TestFlexDB_VLOG_ManyKeysPersistence inserts 100 large-value keys, syncs, closes, reopens, verifies all.
func TestFlexDB_VLOG_ManyKeysPersistence(t *testing.T) {
	fs, dir := newTestFS(t)
	db := openTestDBAt(fs, t, dir, nil)

	const n = 100
	vals := make(map[string]string, n)
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("key%03d", i)
		val := makeTestValue(128 + i)
		vals[key] = val
		mustPut(t, db, key, val)
	}
	db.Sync()
	db.Close()

	db2 := openTestDBAt(fs, t, dir, nil)
	defer db2.Close()
	for key, want := range vals {
		mustGet(t, db2, key, want)
	}
}

// TestFlexDB_VLOG_VacuumBasic tests VacuumVLOG reclaims dead space.
func TestFlexDB_VLOG_VacuumBasic(t *testing.T) {
	fs, dir := newTestFS(t)
	db := openTestDBAt(fs, t, dir, nil)

	// Put 10 large values.
	for i := 0; i < 10; i++ {
		key := fmt.Sprintf("vk%02d", i)
		mustPut(t, db, key, makeTestValue(bigLen(200+i)))
	}
	db.Sync()

	// Overwrite 5 of them (old values become dead).
	for i := 0; i < 5; i++ {
		key := fmt.Sprintf("vk%02d", i)
		mustPut(t, db, key, makeTestValue(bigLen(300+i)))
	}
	db.Sync()

	// Delete 2 more (those values become dead too).
	mustDelete(t, db, "vk05")
	mustDelete(t, db, "vk06")
	db.Sync()

	sizeBeforeVacuum := db.vlog.size()

	stats, err := db.VacuumVLOG()
	if err != nil {
		t.Fatalf("VacuumVLOG: %v", err)
	}

	if stats.OldVLOGSize != sizeBeforeVacuum {
		t.Errorf("OldVLOGSize: got %d, want %d", stats.OldVLOGSize, sizeBeforeVacuum)
	}
	if stats.BytesReclaimed <= 0 {
		t.Errorf("expected positive BytesReclaimed, got %d", stats.BytesReclaimed)
	}
	if stats.NewVLOGSize >= stats.OldVLOGSize {
		t.Errorf("NewVLOGSize %d should be less than OldVLOGSize %d", stats.NewVLOGSize, stats.OldVLOGSize)
	}

	// Verify all live values are correct.
	for i := 0; i < 5; i++ {
		key := fmt.Sprintf("vk%02d", i)
		mustGet(t, db, key, makeTestValue(bigLen(300+i)))
	}
	mustMiss(t, db, "vk05")
	mustMiss(t, db, "vk06")
	for i := 7; i < 10; i++ {
		key := fmt.Sprintf("vk%02d", i)
		mustGet(t, db, key, makeTestValue(bigLen(200+i)))
	}

	db.Close()

	// Reopen and verify again.
	db2 := openTestDBAt(fs, t, dir, nil)
	defer db2.Close()
	for i := 0; i < 5; i++ {
		key := fmt.Sprintf("vk%02d", i)
		mustGet(t, db2, key, makeTestValue(bigLen(300+i)))
	}
	mustMiss(t, db2, "vk05")
	mustMiss(t, db2, "vk06")
	for i := 7; i < 10; i++ {
		key := fmt.Sprintf("vk%02d", i)
		mustGet(t, db2, key, makeTestValue(bigLen(200+i)))
	}
}

func TestVacuumVLOGTruncatesStaleTempFile(t *testing.T) {
	fs, dir := newTestFS(t)
	db := openTestDBAt(fs, t, dir, &Config{DisableBackgroundFlush: true})
	defer db.Close()

	mustPut(t, db, "dead", makeTestValue(256))
	mustPut(t, db, "live", makeTestValue(300))
	if err := db.Sync(); err != nil {
		t.Fatalf("initial Sync: %v", err)
	}
	mustDelete(t, db, "dead")
	if err := db.Sync(); err != nil {
		t.Fatalf("delete Sync: %v", err)
	}

	const junkSize = 1 << 20
	tempPath := filepath.Join(dir, "VLOG.new")
	temp, err := fs.OpenReadWrite(tempPath, vfs.WriteCategoryUnspecified)
	if err != nil {
		t.Fatalf("open stale VLOG.new: %v", err)
	}
	junk := make([]byte, junkSize)
	for i := range junk {
		junk[i] = byte(i)
	}
	n, err := temp.WriteAt(junk, 0)
	if err != nil || n != len(junk) {
		t.Fatalf("write stale VLOG.new: n=%d err=%v", n, err)
	}
	if err := temp.Sync(); err != nil {
		t.Fatalf("sync stale VLOG.new: %v", err)
	}
	if err := temp.Close(); err != nil {
		t.Fatalf("close stale VLOG.new: %v", err)
	}

	stats, err := db.VacuumVLOG()
	if err != nil {
		t.Fatalf("VacuumVLOG: %v", err)
	}
	if stats.NewVLOGSize >= junkSize {
		t.Fatalf("VacuumVLOG preserved stale VLOG.new prefix: NewVLOGSize=%d junkSize=%d stats=%v",
			stats.NewVLOGSize, junkSize, stats)
	}
	mustGet(t, db, "live", makeTestValue(300))
	mustMiss(t, db, "dead")
}

// TestFlexDB_VLOG_DedupSameValue verifies single-key Put dedup: rewriting a
// key with the same large value does NOT grow the VLOG while the previous
// version is still in the memtable (the blake3 in the VLOG header detects
// the identical value). Against a version already flushed to FlexSpace,
// Put does not dedup (that would cost a random VLOG header read on every
// overwrite); the duplicate entry is dead space that VacuumVLOG reclaims.
func TestFlexDB_VLOG_DedupSameValue(t *testing.T) {
	fs, dir := newTestFS(t)
	db := openTestDBAt(fs, t, dir, &Config{DisableBackgroundFlush: true})

	// Write 50 keys with large values (> vlogInlineThreshold).
	numKeys := 50
	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("dedup_%04d", i)
		mustPut(t, db, key, makeTestValue(bigLen(200+i)))
	}
	db.Sync()
	sizeAfterFirstWrite := db.vlog.size()
	t.Logf("VLOG size after first write: %d", sizeAfterFirstWrite)

	// Record HLCs from the first write.
	hlcAfterFirst := make([]HLC, numKeys)
	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("dedup_%04d", i)
		kv, err := db.GetKV(key)
		panicOn(err)
		if kv == nil {
			t.Fatalf("GetKV(%q) not found after first write", key)
		}
		hlcAfterFirst[i] = kv.Hlc
		kv.Close()
	}

	// Rewrite ALL keys with the SAME values. The old versions were flushed
	// to FlexSpace, so Put appends new VLOG entries (no read-before-write).
	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("dedup_%04d", i)
		mustPut(t, db, key, makeTestValue(bigLen(200+i)))
	}
	sizeAfterFlushedRewrite := db.vlog.size()
	if sizeAfterFlushedRewrite != 2*sizeAfterFirstWrite {
		t.Fatalf("rewrite of flushed keys: VLOG %d -> %d, want %d (no dedup against FlexSpace)",
			sizeAfterFirstWrite, sizeAfterFlushedRewrite, 2*sizeAfterFirstWrite)
	}

	// Rewrite again while those versions are hot in the memtable: blake3
	// dedup must skip every VLOG write.
	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("dedup_%04d", i)
		mustPut(t, db, key, makeTestValue(bigLen(200+i)))
	}
	db.Sync()
	sizeAfterSecondWrite := db.vlog.size()
	t.Logf("VLOG size after hot rewrite (same values): %d", sizeAfterSecondWrite)

	if sizeAfterSecondWrite != sizeAfterFlushedRewrite {
		t.Fatalf("VLOG grew from %d to %d on identical hot overwrite; dedup failed",
			sizeAfterFlushedRewrite, sizeAfterSecondWrite)
	}

	// The flushed-rewrite duplicates are dead space; VacuumVLOG reclaims it.
	db.AllowReads()
	vst, err := db.VacuumVLOG()
	panicOn(err)
	if vst.NewVLOGSize != sizeAfterFirstWrite {
		t.Fatalf("VacuumVLOG left %d bytes, want %d", vst.NewVLOGSize, sizeAfterFirstWrite)
	}
	sizeAfterSecondWrite = vst.NewVLOGSize

	// Verify all values are correct AND that the HLC has advanced.
	// Even though the VLOG entry is reused, the KV's authoritative HLC
	// (stored in KV.SLOT_BLOCKS / memtable) must reflect the latest write.
	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("dedup_%04d", i)
		mustGet(t, db, key, makeTestValue(bigLen(200+i)))
		kv, err := db.GetKV(key)
		panicOn(err)
		if kv == nil {
			t.Fatalf("GetKV(%q) not found after dedup overwrite", key)
		}
		if kv.Hlc <= hlcAfterFirst[i] {
			t.Fatalf("key %q: HLC did not advance after dedup overwrite: first=%d, second=%d",
				key, hlcAfterFirst[i], kv.Hlc)
		}
		kv.Close()
	}

	// Now overwrite with DIFFERENT values — VLOG should grow.
	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("dedup_%04d", i)
		mustPut(t, db, key, makeTestValue(bigLen(300+i)))
	}
	db.Sync()
	sizeAfterThirdWrite := db.vlog.size()
	t.Logf("VLOG size after third write (different values): %d", sizeAfterThirdWrite)

	if sizeAfterThirdWrite <= sizeAfterSecondWrite {
		t.Fatalf("VLOG did not grow on changed values: before %d, after %d",
			sizeAfterSecondWrite, sizeAfterThirdWrite)
	}

	// Verify updated values.
	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("dedup_%04d", i)
		mustGet(t, db, key, makeTestValue(bigLen(300+i)))
	}

	db.Close()

	// Reopen and verify persistence.
	db2 := openTestDBAt(fs, t, dir, nil)
	defer db2.Close()
	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("dedup_%04d", i)
		mustGet(t, db2, key, makeTestValue(bigLen(300+i)))
	}
}

// TestFlexDB_VLOG_DedupBatch verifies that batch writes also skip VLOG
// entries for unchanged large values via blake3 dedup.
func TestFlexDB_VLOG_DedupBatch(t *testing.T) {
	fs, dir := newTestFS(t)
	db := openTestDBAt(fs, t, dir, nil)

	numKeys := 30

	// First batch write.
	batch := db.NewBatch()
	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("bdedup_%04d", i)
		batch.Set(key, []byte(makeTestValue(150+i)), 0)
	}
	batch.Commit(false)
	db.Sync()
	sizeAfterFirst := db.vlog.size()
	t.Logf("VLOG size after first batch: %d", sizeAfterFirst)

	// Record HLCs from the first batch.
	hlcAfterFirst := make([]HLC, numKeys)
	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("bdedup_%04d", i)
		kv, err := db.GetKV(key)
		panicOn(err)
		if kv == nil {
			t.Fatalf("GetKV(%q) not found after first batch", key)
		}
		hlcAfterFirst[i] = kv.Hlc
		kv.Close()
	}

	// Second batch with identical values.
	batch2 := db.NewBatch()
	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("bdedup_%04d", i)
		batch2.Set(key, []byte(makeTestValue(150+i)), 0)
	}
	batch2.Commit(false)
	db.Sync()
	sizeAfterSecond := db.vlog.size()
	t.Logf("VLOG size after second batch (same values): %d", sizeAfterSecond)

	if sizeAfterSecond != sizeAfterFirst {
		t.Fatalf("VLOG grew from %d to %d on identical batch overwrite; dedup failed",
			sizeAfterFirst, sizeAfterSecond)
	}

	// Verify all values are correct AND HLCs advanced despite dedup.
	for i := 0; i < numKeys; i++ {
		key := fmt.Sprintf("bdedup_%04d", i)
		mustGet(t, db, key, makeTestValue(150+i))
		kv, err := db.GetKV(key)
		panicOn(err)
		if kv == nil {
			t.Fatalf("GetKV(%q) not found after dedup batch", key)
		}
		if kv.Hlc <= hlcAfterFirst[i] {
			t.Fatalf("key %q: HLC did not advance after dedup batch: first=%d, second=%d",
				key, hlcAfterFirst[i], kv.Hlc)
		}
		kv.Close()
	}

	db.Close()
}

// corruptReadAtFileForTest returns file bytes with mutate applied to what
// was read, simulating on-disk corruption at a known spot.
type corruptReadAtFileForTest struct {
	vfs.File
	mutate func(p []byte, off int64)
}

func (f corruptReadAtFileForTest) ReadAt(p []byte, off int64) (int, error) {
	n, err := f.File.ReadAt(p, off)
	if n > 0 {
		f.mutate(p[:n], off)
	}
	return n, err
}

// Scans (the readahead path) check blake3 only if Blake3_OnScan, and
// always keep the CRC checks; point reads (valueLog.read) keep all of them.
func TestValueLogScanSkipsBlake3KeepsCRC(t *testing.T) {
	fs, dir := newTestFS(t)
	vl, err := openValueLog(filepath.Join(dir, "LARGE.VLOG"), fs)
	if err != nil {
		t.Fatalf("openValueLog: %v", err)
	}
	defer vl.close()

	want := []byte(makeTestValue(bigLen(256)))
	vp, err := vl.append(want, HLC(1))
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	panicOn(vl.flushBuf()) // reads go to the file, through the wrapper
	clean := vl.fd
	defer func() { vl.fd = clean }()

	// at applies fn to the entry bytes in p, given p was read at off.
	at := func(fn func(entry []byte)) func(p []byte, off int64) {
		return func(p []byte, off int64) {
			start := int64(vp.Offset) - off
			// The entry may be shorter than this (a compressed value),
			// and a read may stop at the log's end.
			end := min(start+vlogEntryHeaderSize+int64(vp.Length), int64(len(p)))
			if start >= 0 && end >= start+vlogEntryHeaderSize+8 {
				fn(p[start:end])
			}
		}
	}

	// 1. Stored blake3 is wrong but the header CRC matches it (so only the
	// blake3 check can notice): point read rejects; scan read rejects only
	// if Blake3_OnScan.
	vl.fd = corruptReadAtFileForTest{File: clean, mutate: at(func(e []byte) {
		e[vlogHdrB3] ^= 0xff
		binary.LittleEndian.PutUint32(e[0:4], crc32.Checksum(e[4:vlogEntryHeaderSize], crc32cTable))
	})}
	if _, err := vl.read(vp); err == nil || !strings.Contains(err.Error(), "blake3 mismatch") {
		t.Fatalf("point read with bad blake3: err=%v, want blake3 mismatch", err)
	}
	var ra vlogReadahead
	got, err := vl.readAheadAppend(nil, vp, &ra, false)
	if Blake3_OnScan {
		if err == nil || !strings.Contains(err.Error(), "blake3 mismatch") {
			t.Fatalf("scan read with bad blake3 (Blake3_OnScan): err=%v, want blake3 mismatch", err)
		}
	} else if err != nil || string(got) != string(want) {
		t.Fatalf("scan read with bad blake3: err=%v, value ok=%v; want the value (blake3 skipped)", err, string(got) == string(want))
	}

	// 2. A flipped stored byte (the value is stored compressed, in fewer
	// than 256 bytes): both paths reject it via the value CRC.
	vl.fd = corruptReadAtFileForTest{File: clean, mutate: at(func(e []byte) {
		e[vlogEntryHeaderSize+5] ^= 0x01
	})}
	if _, err := vl.read(vp); err == nil || !strings.Contains(err.Error(), "value CRC mismatch") {
		t.Fatalf("point read with flipped value byte: err=%v, want value CRC mismatch", err)
	}
	ra = vlogReadahead{}
	if _, err := vl.readAheadAppend(nil, vp, &ra, false); err == nil || !strings.Contains(err.Error(), "value CRC mismatch") {
		t.Fatalf("scan read with flipped value byte: err=%v, want value CRC mismatch", err)
	}

	// 3. A corrupted header field: both paths reject it via the header CRC.
	vl.fd = corruptReadAtFileForTest{File: clean, mutate: at(func(e []byte) {
		e[5] ^= 0x01 // inside the HLC
	})}
	ra = vlogReadahead{}
	if _, err := vl.readAheadAppend(nil, vp, &ra, false); err == nil || !strings.Contains(err.Error(), "header CRC mismatch") {
		t.Fatalf("scan read with corrupted header: err=%v, want header CRC mismatch", err)
	}
}
