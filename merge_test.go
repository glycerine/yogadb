package yogadb

import (
	"fmt"
	"testing"
	"time"

	"github.com/glycerine/vfs"
)

func loadBatchForMergeTest(t *testing.T, db *FlexDB, records ...struct {
	key    string
	value  string
	delete bool
}) {
	t.Helper()
	b := db.sess().NewBatch()
	defer b.Close()
	for _, rec := range records {
		if rec.delete {
			b.Delete(rec.key)
			continue
		}
		if err := b.Set(rec.key, []byte(rec.value), 0); err != nil {
			t.Fatalf("Set(%q): %v", rec.key, err)
		}
	}
	if _, err := b.Commit(false); err != nil {
		t.Fatalf("Commit: %v", err)
	}
}

func mergeTestFutureSeed(deltaLC int64) HLC {
	base := (PhysicalTime48() + HLC(int64(time.Hour))) & getLC
	return base + HLC(deltaLC)*(getCount+1)
}

func mustPutWithHLCSeed(t *testing.T, db *FlexDB, seed HLC, key, value string) HLC {
	t.Helper()
	db.hlc.ReceiveMessageWithHLC(seed)
	hlc, err := db.sess().Put(key, []byte(value), 0)
	if err != nil {
		t.Fatalf("Put(%q, %q): %v", key, value, err)
	}
	return hlc
}

func mustDeleteWithHLCSeed(t *testing.T, db *FlexDB, seed HLC, key string) HLC {
	t.Helper()
	db.hlc.ReceiveMessageWithHLC(seed)
	if err := db.sess().Delete(key); err != nil {
		t.Fatalf("Delete(%q): %v", key, err)
	}
	return db.hlc.Aload()
}

func TestMergeFromDatabaseHigherHLCAndTombstoneWins(t *testing.T) {
	fs, dstDir := newTestFS(t)
	srcDir := dstDir + "-src"
	cfg := &Config{
		FS:                     fs,
		OmitMemWalFsync:        true,
		DisableBackgroundFlush: true,
	}

	dst, err := OpenFlexDB(dstDir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	loadBatchForMergeTest(t, dst,
		struct {
			key    string
			value  string
			delete bool
		}{"a", "dst-a", false},
		struct {
			key    string
			value  string
			delete bool
		}{"b", "dst-b", false},
		struct {
			key    string
			value  string
			delete bool
		}{"c", "dst-c", false},
	)
	if err := dst.sess().Sync(); err != nil {
		t.Fatal(err)
	}
	dst.AllowReads()
	defer dst.Close()

	src, err := OpenFlexDB(srcDir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	src.AllowReads()
	mustPut(t, src, "b", "src-b")
	mustPut(t, src, "d", "src-d")
	mustDelete(t, src, "c")
	if err := src.sess().Sync(); err != nil {
		t.Fatal(err)
	}
	defer src.Close()

	stats, err := dst.sess().MergeFrom(src)
	if err != nil {
		t.Fatal(err)
	}
	if stats.SourceKeys == 0 {
		t.Fatalf("MergeFrom stats did not count source keys: %#v", stats)
	}

	mustGet(t, dst, "a", "dst-a")
	mustGet(t, dst, "b", "src-b")
	mustNotGet(t, dst, "c")
	mustGet(t, dst, "d", "src-d")
	if got := must(dst.sess().LenExact()); got != 3 {
		t.Fatalf("Len() = %d, want 3", got)
	}
	mustCheckIntegrity(t, dst)
}

func TestMergeFromEqualHLCDefaultSourceWins(t *testing.T) {
	fs, dstDir := newTestFS(t)
	srcDir := dstDir + "-src"
	cfg := &Config{
		FS:                     fs,
		OmitMemWalFsync:        true,
		DisableBackgroundFlush: true,
	}

	dst, err := OpenFlexDB(dstDir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	dst.AllowReads()
	defer dst.Close()

	src, err := OpenFlexDB(srcDir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	src.AllowReads()
	defer src.Close()

	seed := mergeTestFutureSeed(1)
	dstHLC := mustPutWithHLCSeed(t, dst, seed, "same", "dest")
	srcHLC := mustPutWithHLCSeed(t, src, seed, "same", "source")
	if dstHLC != srcHLC {
		t.Fatalf("test setup expected equal HLCs: dst=%d src=%d", dstHLC, srcHLC)
	}

	if _, err := dst.sess().MergeFrom(src); err != nil {
		t.Fatal(err)
	}
	mustGet(t, dst, "same", "source")
	mustCheckIntegrity(t, dst)
}

func TestMergeFromEqualHLCTiesToDestinationOption(t *testing.T) {
	fs, dstDir := newTestFS(t)
	srcDir := dstDir + "-src"
	cfg := &Config{
		FS:                     fs,
		OmitMemWalFsync:        true,
		DisableBackgroundFlush: true,
	}

	dst, err := OpenFlexDB(dstDir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	dst.AllowReads()
	defer dst.Close()

	src, err := OpenFlexDB(srcDir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	src.AllowReads()
	defer src.Close()

	seed := mergeTestFutureSeed(2)
	dstHLC := mustPutWithHLCSeed(t, dst, seed, "same", "dest")
	srcHLC := mustPutWithHLCSeed(t, src, seed, "same", "source")
	if dstHLC != srcHLC {
		t.Fatalf("test setup expected equal HLCs: dst=%d src=%d", dstHLC, srcHLC)
	}

	if _, err := dst.sess().MergeFromWithOptions(src, MergeOptions{TiesToDestination: true}); err != nil {
		t.Fatal(err)
	}
	mustGet(t, dst, "same", "dest")
	mustCheckIntegrity(t, dst)
}

func TestMergeFromTombstoneUsesHLCNotSourceRole(t *testing.T) {
	fs, dstDir := newTestFS(t)
	srcDir := dstDir + "-src"
	cfg := &Config{
		FS:                     fs,
		OmitMemWalFsync:        true,
		DisableBackgroundFlush: true,
	}

	dst, err := OpenFlexDB(dstDir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	dst.AllowReads()
	defer dst.Close()

	src, err := OpenFlexDB(srcDir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	src.AllowReads()
	defer src.Close()

	oldSeed := mergeTestFutureSeed(3)
	newSeed := mergeTestFutureSeed(4)
	tombHLC := mustDeleteWithHLCSeed(t, src, oldSeed, "same")
	valueHLC := mustPutWithHLCSeed(t, dst, newSeed, "same", "newer-dest")
	if tombHLC >= valueHLC {
		t.Fatalf("test setup expected source tombstone older than destination value: tomb=%d value=%d", tombHLC, valueHLC)
	}
	if _, err := dst.sess().MergeFrom(src); err != nil {
		t.Fatal(err)
	}
	mustGet(t, dst, "same", "newer-dest")

	newerTombSeed := mergeTestFutureSeed(5)
	newerTombHLC := mustDeleteWithHLCSeed(t, src, newerTombSeed, "same")
	if newerTombHLC <= valueHLC {
		t.Fatalf("test setup expected source tombstone newer than destination value: tomb=%d value=%d", newerTombHLC, valueHLC)
	}
	if _, err := dst.sess().MergeFrom(src); err != nil {
		t.Fatal(err)
	}
	mustNotGet(t, dst, "same")
	mustCheckIntegrity(t, dst)
}

func TestMergeFromDatabaseReusesUntouchedDestinationExtents(t *testing.T) {
	fs, dstDir := newTestFS(t)
	srcDir := dstDir + "-src"
	cfg := &Config{
		FS:                     fs,
		OmitMemWalFsync:        true,
		DisableBackgroundFlush: true,
	}

	dst, err := OpenFlexDB(dstDir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	b := dst.sess().NewBatch()
	for i := 0; i < 2000; i++ {
		key := fmt.Sprintf("k%05d", i)
		if err := b.Set(key, []byte("dst-"+key), 0); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := b.Commit(false); err != nil {
		t.Fatal(err)
	}
	b.Close()
	if err := dst.sess().Sync(); err != nil {
		t.Fatal(err)
	}
	dst.AllowReads()
	defer dst.Close()

	src, err := OpenFlexDB(srcDir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	src.AllowReads()
	mustPut(t, src, "k01000", "src-k01000")
	if err := src.sess().Sync(); err != nil {
		t.Fatal(err)
	}
	defer src.Close()

	stats, err := dst.sess().MergeFrom(src)
	if err != nil {
		t.Fatal(err)
	}
	if stats.ReusedBytes == 0 || stats.ReusedExtents == 0 {
		t.Fatalf("MergeFrom did not reuse untouched destination extents: %#v", stats)
	}
	if stats.RewrittenPages == 0 {
		t.Fatalf("MergeFrom should rewrite the touched destination interval: %#v", stats)
	}
	mustGet(t, dst, "k00000", "dst-k00000")
	mustGet(t, dst, "k01000", "src-k01000")
	mustGet(t, dst, "k01999", "dst-k01999")
	mustCheckIntegrity(t, dst)
}

func TestMergeFromDatabaseCopiesSourceVLOGValues(t *testing.T) {
	fs, dstDir := newTestFS(t)
	srcDir := dstDir + "-src"
	cfg := &Config{
		FS:                     fs,
		OmitMemWalFsync:        true,
		DisableBackgroundFlush: true,
	}

	dst, err := OpenFlexDB(dstDir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	dst.AllowReads()
	defer dst.Close()

	src, err := OpenFlexDB(srcDir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	src.AllowReads()
	large := make([]byte, vlogInlineThreshold+77)
	for i := range large {
		large[i] = byte('A' + i%23)
	}
	if _, err := src.sess().Put("large", large, 99); err != nil {
		t.Fatal(err)
	}
	if err := src.sess().Sync(); err != nil {
		t.Fatal(err)
	}

	if _, err := dst.sess().MergeFrom(src); err != nil {
		t.Fatal(err)
	}
	src.Close()

	got, found, vtyp, _, err := dst.sess().Get("large")
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Fatal("merged large value not found")
	}
	if string(got) != string(large) {
		t.Fatalf("merged large value mismatch: len got %d want %d", len(got), len(large))
	}
	if vtyp != 99 {
		t.Fatalf("merged large value vtyp=%d, want 99", vtyp)
	}
	mustCheckIntegrity(t, dst)
}

// A merge checkpoints a new FlexTree after the pages of the one it
// replaces, which are then free. They were not put on the free list, so
// until the database was reopened no checkpoint used them, and every merge
// grew FLEXTREE.PAGES by a whole tree.
func TestMergeFromReusesTreeSlots(t *testing.T) {
	dst, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	for i := 0; i < 20000; i++ {
		if _, err := dst.sess().Put(fmt.Sprintf("k%06d", i), []byte("valuevaluevalue"), 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := dst.sess().Sync(); err != nil {
		t.Fatal(err)
	}
	var slots []int64
	for round := 0; round < 5; round++ {
		src, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
		if _, err := src.sess().Put(fmt.Sprintf("s%06d", round), []byte("x"), 0); err != nil {
			t.Fatal(err)
		}
		if err := src.sess().Sync(); err != nil {
			t.Fatal(err)
		}
		if _, err := dst.sess().MergeFrom(src); err != nil {
			t.Fatal(err)
		}
		src.Close()
		slots = append(slots, dst.ff.tree.maxSlotID)
	}
	nodes := dst.ff.tree.NodeCount
	if nodes < 5 {
		t.Fatalf("tree of %d nodes: too small to tell", nodes)
	}
	// Two trees' worth of slots is all a checkpoint ever needs: the tree
	// and the one it replaces.
	if last := slots[len(slots)-1]; last > 3*int64(nodes) {
		t.Errorf("FLEXTREE.PAGES has %d slots for a tree of %d nodes after 5 merges (after each: %v)", last, nodes, slots)
	}
	if slots[4] != slots[3] {
		t.Errorf("the fifth merge took new slots: %v", slots)
	}
	// And the tree is what it should be.
	for i := 0; i < 20000; i += 997 {
		k := fmt.Sprintf("k%06d", i)
		v, found, _, _, err := dst.sess().Get(k)
		if err != nil || !found || string(v) != "valuevaluevalue" {
			t.Fatalf("Get(%q) = %q, %v, %v", k, v, found, err)
		}
	}
}

// A crash inside a merge's checkpoint, after its pages and before its
// commit record, finds the destination as it was before the merge: the
// new tree's pages went into slots the old tree had free and after its
// last one, never over a page of the old tree.
func TestRecovery_CrashInsideMergeCheckpoint(t *testing.T) {
	for _, omit := range []bool{false, true} {
		t.Run(fmt.Sprintf("omitRedoLog=%v", omit), func(t *testing.T) {
			fs := vfs.NewCrashableMem()
			cfg := func() *Config {
				return &Config{FS: fs, OmitFlexSpaceOpsRedoLog: omit, DisableBackgroundFlush: true}
			}
			dstDir, srcDir := "/merge-crash-dst", "/merge-crash-src"
			if err := fs.MkdirAll(dstDir, 0755); err != nil {
				t.Fatal(err)
			}
			if err := fs.MkdirAll(srcDir, 0755); err != nil {
				t.Fatal(err)
			}
			dst, err := OpenFlexDB(dstDir, cfg())
			if err != nil {
				t.Fatal(err)
			}
			dst.AllowReads()
			val := func(i, gen int) []byte { return []byte(fmt.Sprintf("v%06d-gen%d-%040d", i, gen, i)) }
			const n = 6000
			// Several merges first, so that the tree on disk has free
			// slots among its pages for the last one to use.
			for gen := 0; gen < 4; gen++ {
				for i := gen; i < n; i += 3 {
					if _, err := dst.sess().Put(fmt.Sprintf("k%06d", i), val(i, gen), 0); err != nil {
						t.Fatal(err)
					}
				}
				if err := dst.sess().Sync(); err != nil {
					t.Fatal(err)
				}
				src, err := OpenFlexDB(fmt.Sprintf("%s%d", srcDir, gen), cfg())
				if err != nil {
					t.Fatal(err)
				}
				src.AllowReads()
				if _, err := src.sess().Put(fmt.Sprintf("early%06d", gen), []byte("e"), 0); err != nil {
					t.Fatal(err)
				}
				if err := src.sess().Sync(); err != nil {
					t.Fatal(err)
				}
				if _, err := dst.sess().MergeFrom(src); err != nil {
					t.Fatal(err)
				}
				src.Close()
			}
			if len(dst.ff.tree.freeSlots) == 0 {
				t.Fatalf("the tree has no free slot: the test would not show a page written over one in use")
			}
			// What the destination holds now.
			it := func(db *FlexDB) map[string]string {
				m := map[string]string{}
				err := db.sess().View(func(ro *ReadOnlyTx) error {
					ro.Ascend("", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
						m[key] = string(value)
						return true
					})
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
				return m
			}
			want := it(dst)
			if len(want) < n/2 {
				t.Fatalf("only %d keys", len(want))
			}

			src, err := OpenFlexDB(srcDir, cfg())
			if err != nil {
				t.Fatal(err)
			}
			src.AllowReads()
			for i := 0; i < n; i += 2 {
				if _, err := src.sess().Put(fmt.Sprintf("k%06d", i), []byte("from-the-source"), 0); err != nil {
					t.Fatal(err)
				}
			}
			if err := src.sess().Sync(); err != nil {
				t.Fatal(err)
			}
			wasFree := map[int64]bool{}
			for _, sl := range dst.ff.tree.freeSlots {
				wasFree[sl] = true
			}
			// The last checkpoint under the hook is the merge's own.
			var crashed *vfs.MemFS
			testHookSyncCoWBeforeCommit = func() {
				crashed = fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})
			}
			_, err = dst.sess().MergeFrom(src)
			testHookSyncCoWBeforeCommit = nil
			if err != nil {
				t.Fatal(err)
			}
			if crashed == nil {
				t.Fatalf("the merge made no checkpoint")
			}
			reused := 0
			for i := range dst.ff.tree.LeafArena {
				if lf := &dst.ff.tree.LeafArena[i]; !lf.Freed && wasFree[lf.SlotID] {
					reused++
				}
			}
			if reused == 0 {
				t.Fatalf("the merge's tree took none of the %d free slots", len(wasFree))
			}
			merged := it(dst)
			if merged["k000000"] != "from-the-source" {
				t.Fatalf("the merge did not take the source's value: %q", merged["k000000"])
			}
			src.Close()
			dst.Close()

			db2, err := OpenFlexDB(dstDir, &Config{FS: crashed, OmitFlexSpaceOpsRedoLog: omit, DisableBackgroundFlush: true})
			if err != nil {
				t.Fatalf("open after a crash inside the merge's checkpoint: %v", err)
			}
			defer db2.Close()
			db2.AllowReads()
			got := it(db2)
			if len(got) != len(want) {
				t.Errorf("%d keys after the crash, %d before the merge", len(got), len(want))
			}
			bad := 0
			for k, v := range want {
				if got[k] != v {
					if bad++; bad <= 3 {
						t.Errorf("key %q: %q after the crash, %q before the merge", k, got[k], v)
					}
				}
			}
			if bad > 0 {
				t.Errorf("%d keys differ", bad)
			}
		})
	}
}
