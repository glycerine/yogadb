package yogadb

import (
	"fmt"
	"math/rand"
	"testing"
)

// checkReaderIndex: the published reader index is of db.tree and holds
// exactly its anchors, and floor finds the anchor the tree finds.
func checkReaderIndex(t *testing.T, db *FlexDB, probes []string) {
	t.Helper()
	ri := db.ridxPub.Load()
	if ri == nil || ri.t != db.tree {
		t.Fatalf("reader index not published for the current tree")
	}
	var want []*dbAnchor
	for n := db.tree.leafHead; n != nil; n = n.next {
		for i := 0; i < n.count; i++ {
			want = append(want, n.anchors[i])
		}
	}
	if ri.ix.Len() != len(want) {
		t.Fatalf("reader index has %d anchors, tree %d", ri.ix.Len(), len(want))
	}
	i := 0
	ri.ix.Scan(func(it ridxItem) bool {
		if it.a != want[i] || it.key != want[i].key {
			t.Fatalf("reader index anchor %d is %q, tree's %q", i, it.key, want[i].key)
		}
		i++
		return true
	})
	for _, k := range probes {
		var nh memSparseIndexTreeHandler
		db.tree.findAnchorPos(k, &nh)
		if a := ri.floor(k); a != nh.node.anchors[nh.idx] {
			t.Fatalf("floor(%q) = %q, tree finds %q", k, a.key, nh.node.anchors[nh.idx].key)
		}
	}
}

// TestReaderIndexFollowsTree: through flushes that split intervals and
// append new ones, and across a reopen (a tree rebuilt from disk), the
// reader index published when a sweep ends holds the tree's anchors.
func TestReaderIndexFollowsTree(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenFlexDB(dir, &Config{OmitMemWalFsync: true})
	panicOn(err)
	db.AllowReads()
	rng := rand.New(rand.NewSource(5))
	var probes []string
	for i := 0; i < 500; i++ {
		probes = append(probes, fmt.Sprintf("k%06d", rng.Intn(60000)))
	}
	probes = append(probes, "", "a", "zzz")
	for round := 0; round < 10; round++ {
		for i := 0; i < 4000; i++ {
			k := fmt.Sprintf("k%06d", rng.Intn(20000)+round*4000)
			_, err := db.Put(k, []byte("v"), 0)
			panicOn(err)
		}
		panicOn(db.Sync())
		checkReaderIndex(t, db, probes)
	}
	if n := db.ridxPub.Load().ix.Len(); n < 100 {
		t.Fatalf("only %d anchors; the test needs many splits", n)
	}
	db.Close()
	db, err = OpenFlexDB(dir, &Config{OmitMemWalFsync: true})
	panicOn(err)
	defer db.Close()
	db.AllowReads()
	_, err = db.Put("k000001", []byte("w"), 0)
	panicOn(err)
	panicOn(db.Sync())
	checkReaderIndex(t, db, probes)
}
