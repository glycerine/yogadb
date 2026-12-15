package yogadb

import (
	"bytes"
	"fmt"
	"sort"
	"testing"
)

// TestWriteTxRangeDeleteBelowFrozen: DeleteRange and Clear in a WriteTx
// that runs over a frozen memtable.
//
// A WriteTx that begins while viewGate is held (a View is open, or a
// maintenance operation or the flusher is inside dbLocks.Lock) rotates the
// memtable and does not install it (beginSharedTx). It then reads three
// layers: its own active memtable, the frozen one, FlexSpace. DeleteRange
// and Clear looked for the keys to delete in the active memtable and in
// FlexSpace only, so a key whose newest version was in the frozen memtable
// was decided by an older version, or by none: a key written since the
// last flush survived the delete, in the transaction and after its commit
// (TestYogaDBAPI under -race: "tx iterator visited unknown key").
//
// The keys, by where their versions are when the transaction begins:
//
//	a*  frozen memtable only, inline value
//	b*  frozen memtable only, large value
//	c*  FlexSpace only, inline value
//	d*  FlexSpace only, large value
//	e*  FlexSpace large, then frozen inline: the inline one is newest
//	f*  FlexSpace inline, then frozen large: the large one is newest
//	g*  FlexSpace inline or large, then a tombstone in the frozen memtable
func TestWriteTxRangeDeleteBelowFrozen(t *testing.T) {
	type del struct {
		name string
		run  func(tx *WriteTx) (n int64, counted bool, err error)
		// gone reports whether the operation deletes a live key.
		gone func(key string, large bool) bool
	}
	delRange := func(includeLarge bool, beg, end string, begIn, endIn bool) del {
		return del{
			name: fmt.Sprintf("DeleteRange(large=%v,%q,%q,%v,%v)", includeLarge, beg, end, begIn, endIn),
			run: func(tx *WriteTx) (int64, bool, error) {
				n, allGone, err := tx.DeleteRange(includeLarge, beg, end, begIn, endIn)
				if allGone {
					return n, true, fmt.Errorf("allGone from a transaction that runs with readers going on")
				}
				return n, true, err
			},
			gone: func(key string, large bool) bool {
				return deleteRangeInBounds(key, beg, end, begIn, endIn) && (includeLarge || !large)
			},
		}
	}
	clearAll := func(includeLarge bool) del {
		return del{
			name: fmt.Sprintf("Clear(large=%v)", includeLarge),
			run: func(tx *WriteTx) (int64, bool, error) {
				allGone, err := tx.Clear(includeLarge)
				if allGone {
					return 0, false, fmt.Errorf("allGone from a transaction that runs with readers going on")
				}
				return 0, false, err
			},
			gone: func(key string, large bool) bool { return includeLarge || !large },
		}
	}
	dels := []del{
		delRange(true, "", "", true, true),
		delRange(false, "", "", true, true),
		delRange(true, "a2", "f1", true, true),
		delRange(false, "a1", "g2", false, false),
		clearAll(true),
		clearAll(false),
	}
	// What holds viewGate when the transaction begins.
	for _, holder := range []string{"view", "maintenance"} {
		for _, d := range dels {
			t.Run(holder+"/"+d.name, func(t *testing.T) {
				writeTxRangeDeleteBelowFrozen(t, holder == "view", d.run, d.gone)
			})
		}
	}
}

func writeTxRangeDeleteBelowFrozen(t *testing.T, byView bool,
	run func(tx *WriteTx) (n int64, counted bool, err error), gone func(key string, large bool) bool) {

	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	small := func(key string, gen int) []byte { return []byte(fmt.Sprintf("%s.%d", key, gen)) }
	large := func(key string, gen int) []byte {
		return bytes.Repeat([]byte(fmt.Sprintf("%s.%d,", key, gen)), vlogInlineThreshold)
	}
	// The model: every live key's newest value.
	model := map[string][]byte{}
	put := func(key string, v []byte) {
		t.Helper()
		if _, err := db.sess().Put(key, v, 0); err != nil {
			t.Fatalf("Put(%q): %v", key, err)
		}
		model[key] = v
	}
	remove := func(key string) {
		t.Helper()
		if err := db.sess().Delete(key); err != nil {
			t.Fatalf("Delete(%q): %v", key, err)
		}
		delete(model, key)
	}
	key := func(c byte, i int) string { return fmt.Sprintf("%c%d", c, i) }
	const each = 4

	// Into FlexSpace.
	for i := 0; i < each; i++ {
		put(key('c', i), small(key('c', i), 0))
		put(key('d', i), large(key('d', i), 0))
		put(key('e', i), large(key('e', i), 0))
		put(key('f', i), small(key('f', i), 0))
		if i%2 == 0 {
			put(key('g', i), small(key('g', i), 0))
		} else {
			put(key('g', i), large(key('g', i), 0))
		}
	}
	if err := db.sess().Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if db.frozen != nil || !db.mt.empty.Load() {
		t.Fatalf("after Sync: frozen=%v, active empty=%v; want everything in FlexSpace", db.frozen != nil, db.mt.empty.Load())
	}
	// Into the active memtable, which the transaction's begin freezes.
	for i := 0; i < each; i++ {
		put(key('a', i), small(key('a', i), 1))
		put(key('b', i), large(key('b', i), 1))
		put(key('e', i), small(key('e', i), 1))
		put(key('f', i), large(key('f', i), 1))
		remove(key('g', i))
	}

	// viewGate is held when the transaction begins: by a View, or as
	// dbLocks.Lock holds it while it waits for flushMu, which the
	// transaction has (every maintenance operation goes through Lock;
	// so did the background flusher on each tick that found nothing to
	// rotate, which is how TestYogaDBAPI came to this).
	L := &db.topMutRW
	// The View is another goroutine's: a WriteTx inside a View of its own
	// goroutine is refused (ErrNestedTx).
	var closeView func()
	if byView {
		closeView = holdView(db)
	} else {
		L.viewGate.Lock()
	}
	letGo := func() {
		if closeView != nil {
			closeView()
			closeView = nil
		} else if !byView {
			L.viewGate.Unlock()
			byView = true // once
		}
	}
	defer letGo()

	tx, err := db.sess().BeginUpdate()
	if err != nil {
		t.Fatalf("BeginUpdate: %v", err)
	}
	defer tx.Rollback()
	if !tx.shared || db.frozen == nil {
		t.Fatalf("the transaction began shared=%v with frozen memtable=%v: this test needs a shared transaction over a frozen memtable",
			tx.shared, db.frozen != nil)
	}

	// The transaction's own writes, before the delete: one more key in
	// each class, and an overwrite of a frozen key each way.
	txPut := func(key string, v []byte) {
		t.Helper()
		if _, err := tx.Put(key, v, 0); err != nil {
			t.Fatalf("tx.Put(%q): %v", key, err)
		}
		model[key] = v
	}
	txPut("a9", small("a9", 2))
	txPut("b9", large("b9", 2))
	txPut(key('a', 0), large(key('a', 0), 2))
	txPut(key('b', 0), small(key('b', 0), 2))

	want := map[string][]byte{}
	var wantN int64
	for k, v := range model {
		if gone(k, len(v) > vlogInlineThreshold) {
			wantN++
			continue
		}
		want[k] = v
	}
	n, counted, err := run(tx)
	if err != nil {
		t.Fatalf("delete: %v", err)
	}

	sorted := func(m map[string][]byte) []string {
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		return keys
	}
	check := func(what string, get func(key string) ([]byte, bool, error), scan func() ([]string, error)) {
		t.Helper()
		got, err := scan()
		if err != nil {
			t.Fatalf("%s: scan: %v", what, err)
		}
		if w := sorted(want); fmt.Sprint(got) != fmt.Sprint(w) {
			t.Fatalf("%s: the iterator sees\n  %v\nwant\n  %v", what, got, w)
		}
		for _, k := range sorted(model) {
			v, found, err := get(k)
			if err != nil {
				t.Fatalf("%s: Get(%q): %v", what, k, err)
			}
			w, wantFound := want[k]
			if found != wantFound || (found && !bytes.Equal(v, w)) {
				t.Fatalf("%s: Get(%q) found=%v len=%d, want found=%v len=%d", what, k, found, len(v), wantFound, len(w))
			}
		}
	}
	scanIter := func(it *Iter) ([]string, error) {
		defer it.Close()
		var keys []string
		for it.SeekFirst(); it.Valid(); it.Next() {
			k, v, _, _, found, err := it.GetAnySize()
			if err != nil || !found {
				return nil, fmt.Errorf("GetAnySize(%q): found=%v err=%v", k, found, err)
			}
			w, ok := want[k]
			if !ok {
				return nil, fmt.Errorf("the iterator visits %q, which the delete removes", k)
			}
			if !bytes.Equal(v, w) {
				return nil, fmt.Errorf("key %q has a value of %d bytes, want %d", k, len(v), len(w))
			}
			keys = append(keys, k)
		}
		return keys, nil
	}

	check("in the transaction",
		func(k string) ([]byte, bool, error) {
			v, found, _, _, err := tx.Get(k)
			return v, found, err
		},
		func() ([]string, error) { return scanIter(tx.NewIter()) })
	if counted && n != wantN {
		t.Fatalf("DeleteRange returned n=%d, want %d: one tombstone for each live key it deletes", n, wantN)
	}
	if got := tx.LenExact(); got != int64(len(want)) {
		t.Fatalf("in the transaction: LenExact=%d, want %d", got, len(want))
	}

	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	letGo()

	dbCheck := func(what string) {
		t.Helper()
		check(what,
			func(k string) ([]byte, bool, error) {
				v, found, _, _, err := db.sess().Get(k)
				return v, found, err
			},
			func() (keys []string, err error) {
				err = db.sess().View(func(ro *ReadOnlyTx) error {
					keys, err = scanIter(ro.NewIter())
					return err
				})
				return
			})
		if got := must(db.sess().LenExact()); got != int64(len(want)) {
			t.Fatalf("%s: LenExact=%d, want %d", what, got, len(want))
		}
	}
	dbCheck("after Commit")
	if err := db.sess().Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	dbCheck("after Sync")
}
