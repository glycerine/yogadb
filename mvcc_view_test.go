package yogadb

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Views at a snapshot, with the writers running (MVCC.md, step 3b).

// TestPutReturnsWhileViewOpen: a View no longer stops the writers.
func TestPutReturnsWhileViewOpen(t *testing.T) {
	db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true})
	panicOn(err)
	defer db.Close()
	db.AllowReads()
	_, err = db.sess().Put("a", []byte("1"), 0)
	panicOn(err)

	inView := make(chan struct{})
	leave := make(chan struct{})
	viewDone := make(chan struct{})
	go func() {
		defer close(viewDone)
		panicOn(db.sess().View(func(ro *ReadOnlyTx) error {
			close(inView)
			<-leave
			// Written after the View began: not seen.
			if val, found, _, _, err := ro.Get("b"); err != nil || found {
				t.Errorf("View sees a write made after it began: %q found=%v err=%v", val, found, err)
			}
			if val, found, _, _, err := ro.Get("a"); err != nil || !found || string(val) != "1" {
				t.Errorf("View reads a=%q found=%v err=%v, want the value before it began", val, found, err)
			}
			return nil
		}))
	}()
	<-inView
	putDone := make(chan error, 1)
	go func() {
		_, err := db.sess().Put("b", []byte("2"), 0)
		if err == nil {
			_, err = db.sess().Put("a", []byte("3"), 0)
		}
		putDone <- err
	}()
	select {
	case err := <-putDone:
		panicOn(err)
	case <-time.After(5 * time.Second):
		close(leave)
		<-viewDone
		t.Fatal("a Put did not return while a View was open")
	}
	close(leave)
	<-viewDone
}

// TestViewScanUnderWriters: writers keep writing (new keys, overwrites,
// deletes and Batches) while Views scan. Every scan in a View returns
// the same rows; every Batch is seen whole or not at all; and every write
// that returned before the View began is seen (or a newer one).
func TestViewScanUnderWriters(t *testing.T) {
	db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true})
	panicOn(err)
	defer db.Close()
	db.AllowReads()

	const writers, keysPer = 4, 200
	// returned[w][i]: the counter of the last write of key (w,i) that has
	// returned; -1 for a delete.
	var returned [writers][keysPer]atomic.Int64
	key := func(w, i int) string { return fmt.Sprintf("w%d-%04d", w, i) }
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for c := 1; ; c++ {
				select {
				case <-stop:
					return
				default:
				}
				i := (c * 37) % keysPer
				switch c % 5 {
				case 4:
					panicOn(db.sess().Delete(key(w, i)))
					returned[w][i].Store(-1)
				case 3:
					// A Batch: keys i and i+1 of this writer, and a pair
					// key, all with counter c.
					j := (i + 1) % keysPer
					b := db.sess().NewBatch()
					v := []byte(strconv.Itoa(c))
					panicOn(b.Set(key(w, i), v, 0))
					panicOn(b.Set(key(w, j), v, 0))
					panicOn(b.Set(fmt.Sprintf("pair-w%d-a", w), v, 0))
					panicOn(b.Set(fmt.Sprintf("pair-w%d-b", w), v, 0))
					_, err := b.Commit(false)
					panicOn(err)
					returned[w][i].Store(int64(c))
					returned[w][j].Store(int64(c))
				default:
					_, err := db.sess().Put(key(w, i), []byte(strconv.Itoa(c)), 0)
					panicOn(err)
					returned[w][i].Store(int64(c))
				}
			}
		}(w)
	}

	scan := func(ro *ReadOnlyTx) map[string]string {
		rows := map[string]string{}
		ro.Ascend("", func(k string, v []byte, _ uint64, _ HLC) bool {
			rows[k] = string(v)
			return true
		})
		return rows
	}
	// A failure stops the writers before it is reported: Close must not
	// run under them.
	var failed error
	deadline := time.Now().Add(2 * time.Second)
	views := 0
	for time.Now().Before(deadline) {
		var before [writers][keysPer]int64
		for w := range before {
			for i := range before[w] {
				before[w][i] = returned[w][i].Load()
			}
		}
		failed = db.sess().View(func(ro *ReadOnlyTx) error {
			first := scan(ro)
			time.Sleep(time.Millisecond) // let the writers move on
			second := scan(ro)
			if len(first) != len(second) {
				return fmt.Errorf("two scans in one View: %d rows, then %d", len(first), len(second))
			}
			for k, v := range first {
				if second[k] != v {
					return fmt.Errorf("two scans in one View: %s=%q, then %q", k, v, second[k])
				}
			}
			for w := 0; w < writers; w++ {
				a, b := first[fmt.Sprintf("pair-w%d-a", w)], first[fmt.Sprintf("pair-w%d-b", w)]
				if a != b {
					return fmt.Errorf("a Batch seen in part: pair-w%d-a=%q, pair-w%d-b=%q", w, a, w, b)
				}
				for i := 0; i < keysPer; i++ {
					want := before[w][i]
					got, ok := first[key(w, i)]
					switch {
					case want == 0:
					case want < 0:
						// Deleted before the View; may be written again.
						if ok {
							if c, _ := strconv.Atoi(got); c < 1 {
								return fmt.Errorf("%s: %q", key(w, i), got)
							}
						}
					default:
						// Deleted since, or the value written or a newer one.
						if ok {
							if c, _ := strconv.Atoi(got); int64(c) < want {
								return fmt.Errorf("%s: View reads counter %d, but %d had returned before it began", key(w, i), c, want)
							}
						}
					}
					// A deleted key's row is absent; a row is never a
					// tombstone or empty.
					if ok && strings.TrimSpace(got) == "" {
						return fmt.Errorf("%s: empty row", key(w, i))
					}
				}
			}
			return nil
		})
		if failed != nil {
			break
		}
		views++
	}
	close(stop)
	wg.Wait()
	if failed != nil {
		t.Fatal(failed)
	}
	if views < 3 {
		t.Fatalf("only %d Views in 2s", views)
	}
}

// TestOrderedFindUnderWriters: an ordered Find reads at a snapshot with
// writers running (MVCC.md, step 3b). One writer counts key "k" up in
// Batches, along with fresh keys that keep the ordered index growing; a
// Find for "k" from either side returns it, and the values a reader sees,
// by Find and then by Get, never go back.
func TestOrderedFindUnderWriters(t *testing.T) {
	db, _ := openTestDB(t, nil)
	_, err := db.sess().Put("k", []byte("0"), 0)
	panicOn(err)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for n := 1; ; n++ {
			select {
			case <-stop:
				return
			default:
			}
			b := db.sess().NewBatch()
			panicOn(b.Set("k", []byte(strconv.Itoa(n)), 0))
			panicOn(b.Set(fmt.Sprintf("x%08d", n*7919%100003), []byte("x"), 0))
			panicOn(b.Set(fmt.Sprintf("a%08d", n), []byte("a"), 0))
			_, err := b.Commit(false)
			panicOn(err)
		}
	}()
	var failed atomic.Value
	var finds atomic.Int64
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			last := -1
			see := func(how string, v []byte) bool {
				n, err := strconv.Atoi(string(v))
				if err != nil || n < last {
					failed.Store(fmt.Sprintf("%s read k=%q after %d", how, v, last))
					return false
				}
				last = n
				return true
			}
			for {
				select {
				case <-stop:
					return
				default:
				}
				for _, q := range []struct {
					smod SearchModifier
					key  string
				}{{GTE, "j"}, {GT, "jz"}, {LTE, "kz"}, {LT, "l"}} {
					kvc, exact, err := db.sess().Find(q.smod, q.key)
					if err != nil || kvc == nil || exact || kvc.Key != "k" {
						failed.Store(fmt.Sprintf("Find(%v, %q) = %v exact=%v err=%v, want k", q.smod, q.key, kvc, exact, err))
						return
					}
					v := append([]byte(nil), kvc.Value...)
					kvc.Close()
					if !see("Find", v) {
						return
					}
					finds.Add(1)
				}
				v, ok, _, _, err := db.sess().Get("k")
				if err != nil || !ok || !see("Get", v) {
					if failed.Load() == nil {
						failed.Store(fmt.Sprintf("Get k = %q %v %v", v, ok, err))
					}
					return
				}
			}
		}()
	}
	time.Sleep(time.Second)
	close(stop)
	wg.Wait()
	if f := failed.Load(); f != nil {
		t.Fatal(f)
	}
	if finds.Load() < 100 {
		t.Fatalf("only %d Finds ran beside the writer", finds.Load())
	}
}

// TestPutInsideView: a Put and a Delete made inside a View's callback
// return (before step 3c a Put that had to wait for the flusher could
// deadlock against the View's flushMu), and the View does not see them.
// The memtable is rotated and flushed meanwhile, by the flusher, while the
// View is open.
func TestPutInsideView(t *testing.T) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	_, err := db.sess().Put("a", []byte("1"), 0)
	panicOn(err)
	flushed := make(chan error, 1)
	panicOn(db.sess().View(func(ro *ReadOnlyTx) error {
		for i := 0; i < 100; i++ {
			_, err := db.sess().Put(fmt.Sprintf("k%03d", i), []byte("v"), 0)
			panicOn(err)
		}
		_, err := db.sess().Put("a", []byte("2"), 0)
		panicOn(err)
		panicOn(db.sess().Delete("k000"))
		go func() { flushed <- db.doFlush() }()
		// The View registered before the rotation: the install waits
		// for it, and the rotation does not.
		v, ok, _, _, err := ro.Get("a")
		if err != nil || !ok || string(v) != "1" {
			t.Errorf("View reads a=%q %v %v, want 1", v, ok, err)
		}
		if _, ok, _, _, _ := ro.Get("k050"); ok {
			t.Errorf("View sees a key Put inside it")
		}
		n := 0
		ro.Ascend("", func(string, []byte, uint64, HLC) bool { n++; return true })
		if n != 1 {
			t.Errorf("View scans %d keys, want 1", n)
		}
		select {
		case err := <-flushed:
			t.Errorf("the flush (err %v) installed under a View registered before its rotation", err)
		case <-time.After(100 * time.Millisecond):
		}
		return nil
	}))
	select {
	case err := <-flushed:
		panicOn(err)
	case <-time.After(5 * time.Second):
		t.Fatal("the flush did not finish after the View")
	}
	v, ok, _, _, err := db.sess().Get("a")
	if err != nil || !ok || string(v) != "2" {
		t.Fatalf("after the View, a=%q %v %v", v, ok, err)
	}
	if _, ok, _, _, _ := db.sess().Get("k000"); ok {
		t.Fatal("k000 deleted inside the View is back")
	}
}
