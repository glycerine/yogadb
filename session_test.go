package yogadb

import (
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"
)

// Tests of SessionPerGoro's rules (SESSIONS.md, sections 4 to 7). Every
// call that used to wait for its own transaction runs under noHang, so a
// regression fails the test rather than hanging the suite.

// noHang runs fn, on the calling goroutine (sessions belong to it), and
// ends the test binary with every goroutine's stack if fn has not
// returned in 30s: a hang fails, rather than stalling the suite.
func noHang(t *testing.T, what string, fn func()) {
	t.Helper()
	timer := time.AfterFunc(30*time.Second, func() {
		buf := make([]byte, 1<<22)
		buf = buf[:runtime.Stack(buf, true)]
		panic(fmt.Sprintf("%s: %s hung\n%s", t.Name(), what, buf))
	})
	defer timer.Stop()
	fn()
}

// wantNested fails unless err is ErrNestedTx.
func wantNested(t *testing.T, what string, err error) {
	t.Helper()
	if !errors.Is(err, ErrNestedTx) {
		t.Fatalf("%s: want ErrNestedTx, got %v", what, err)
	}
}

func wantOK(t *testing.T, what string, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: %v", what, err)
	}
}

// panics reports whether fn panics.
func panics(fn func()) (msg string, did bool) {
	defer func() {
		if r := recover(); r != nil {
			msg, did = toStr(r), true
		}
	}()
	fn()
	return "", false
}

func toStr(r any) string {
	if e, ok := r.(error); ok {
		return e.Error()
	}
	if s, ok := r.(string); ok {
		return s
	}
	return "?"
}

// waitCalls are the session calls that wait for Views or for writers:
// each must return ErrNestedTx while the session holds anything.
func waitCalls(s *SessionPerGoro, other *FlexDB) map[string]func() error {
	return map[string]func() error{
		"Update":      func() error { return s.Update(func(*WriteTx) error { return nil }) },
		"BeginUpdate": func() error { _, err := s.BeginUpdate(); return err },
		"Sync":        func() error { return s.Sync() },
		"MetricsSinceOpen": func() error {
			_, err := s.MetricsSinceOpen()
			return err
		},
		"CheckIntegrity": func() error { _, err := s.CheckIntegrity(); return err },
		"VacuumVLOG":     func() error { _, err := s.VacuumVLOG(); return err },
		"VacuumKV":       func() error { _, err := s.VacuumKV(); return err },
		"BeginSnapshot":  func() error { _, err := s.BeginSnapshot(); return err },
		"EndSnapshot":    func() error { _, err := s.EndSnapshot(); return err },
		"InjestSnapshotWAL": func() error {
			return s.InjestSnapshotWAL(nil)
		},
		"MergeFrom": func() error { _, err := s.MergeFrom(other); return err },
		"MergeFromWithOptions": func() error {
			_, err := s.MergeFromWithOptions(other, MergeOptions{})
			return err
		},
		"CommitGetMetrics": func() error {
			b := s.NewBatch()
			b.Set("cgm", []byte("v"), 0)
			_, _, err := b.CommitGetMetrics(false)
			return err
		},
	}
}

// TestSessionInsideView: inside a View, the calls that wait for Views
// return ErrNestedTx, at once; reads, writes, nested Views and Batch
// commits work.
func TestSessionInsideView(t *testing.T) {
	db, _ := openTestDB(t, nil)
	other, _ := openTestDB(t, nil)
	s := db.NewSessionPerGoro()
	wantOK(t, "seed", s.Update(func(rw *WriteTx) error {
		_, err := rw.Put("a", []byte("1"), 0)
		return err
	}))
	noHang(t, "View", func() {
		err := s.View(func(ro *ReadOnlyTx) error {
			for name, call := range waitCalls(s, other) {
				wantNested(t, name+" inside View", call())
			}
			// DeleteRange and Clear wait for Views too.
			_, _, err := s.DeleteRange(false, "a", "z", true, true)
			wantNested(t, "DeleteRange inside View", err)
			_, err = s.Clear(false)
			wantNested(t, "Clear inside View", err)

			// What works.
			v, ok, _, _, err := s.Get("a")
			if err != nil || !ok || string(v) != "1" {
				t.Fatalf("Get inside View: %q %v %v", v, ok, err)
			}
			_, err = s.Put("b", []byte("2"), 0)
			wantOK(t, "Put inside View", err)
			wantOK(t, "Delete inside View", s.Delete("b"))
			wantOK(t, "Merge inside View", s.Merge("c", func([]byte, bool, uint64) ([]byte, bool, bool, uint64) {
				return []byte("3"), true, false, 0
			}))
			b := s.NewBatch()
			b.Set("d", []byte("4"), 0)
			_, err = b.Commit(false)
			wantOK(t, "Batch.Commit inside View", err)
			kvc, _, err := s.Find(GTE, "a")
			wantOK(t, "ordered Find inside View", err)
			if kvc == nil || kvc.Key != "a" {
				t.Fatalf("Find GTE a: %v", kvc)
			}
			kvc.Close()
			_, err = s.LenExact()
			wantOK(t, "LenExact inside View", err)
			_, err = s.CumulativeMetrics()
			wantOK(t, "CumulativeMetrics inside View", err)
			wantOK(t, "nested View", s.View(func(ro2 *ReadOnlyTx) error {
				_, ok, _, _, err := ro2.Get("a")
				if !ok {
					t.Fatalf("nested View lost a")
				}
				return err
			}))
			ro3, err := s.BeginView()
			wantOK(t, "BeginView inside View", err)
			ro3.Close()
			// Close is refused while the View is open.
			if err := s.Close(); err == nil {
				t.Fatalf("Close with a View open succeeded")
			}
			return nil
		})
		wantOK(t, "View", err)
	})
	// After the View, the same calls work.
	noHang(t, "after View", func() {
		wantOK(t, "Sync after View", s.Sync())
		wantOK(t, "Update after View", s.Update(func(*WriteTx) error { return nil }))
		if s.holds() {
			t.Fatalf("open = %v after View", s.open)
		}
	})
}

// TestSessionInsideBeginView: as TestSessionInsideView, for a View made by
// BeginView: the session counts it open until Close.
func TestSessionInsideBeginView(t *testing.T) {
	db, _ := openTestDB(t, nil)
	other, _ := openTestDB(t, nil)
	s := db.NewSessionPerGoro()
	ro, err := s.BeginView()
	wantOK(t, "BeginView", err)
	noHang(t, "inside BeginView", func() {
		for name, call := range waitCalls(s, other) {
			wantNested(t, name+" inside BeginView", call())
		}
	})
	ro.Close()
	noHang(t, "after Close", func() {
		wantOK(t, "Sync after Close", s.Sync())
	})
}

// TestSessionInsideUpdate: inside an Update the session's calls go to the
// WriteTx: its reads see the transaction's writes, its writes are part of
// it (a rollback undoes them), and a View is a read-only face of it.
func TestSessionInsideUpdate(t *testing.T) {
	db, _ := openTestDB(t, nil)
	other, _ := openTestDB(t, nil)
	s := db.NewSessionPerGoro()
	_, err := s.Put("kept", []byte("k"), 0)
	wantOK(t, "seed", err)

	rollback := errors.New("roll back")
	noHang(t, "Update", func() {
		err := s.Update(func(rw *WriteTx) error {
			_, err := s.Put("x", []byte("1"), 0)
			wantOK(t, "session Put inside Update", err)
			v, ok, _, _, err := rw.Get("x")
			if err != nil || !ok || string(v) != "1" {
				t.Fatalf("WriteTx does not see the session's Put: %q %v %v", v, ok, err)
			}
			_, err = rw.Put("y", []byte("2"), 0)
			wantOK(t, "rw.Put", err)
			v, ok, _, _, err = s.Get("y")
			if err != nil || !ok || string(v) != "2" {
				t.Fatalf("session Get does not see the WriteTx's Put: %q %v %v", v, ok, err)
			}
			wantOK(t, "session Delete inside Update", s.Delete("kept"))
			wantOK(t, "session Merge inside Update", s.Merge("x", func(old []byte, ok bool, _ uint64) ([]byte, bool, bool, uint64) {
				return append(old, '+'), true, false, 0
			}))
			kvc, _, err := s.Find(GTE, "x")
			wantOK(t, "Find inside Update", err)
			if kvc == nil || string(kvc.Value) != "1+" {
				t.Fatalf("Find inside Update: %v", kvc)
			}
			kvc.Close()
			n, err := s.LenExact()
			wantOK(t, "LenExact inside Update", err)
			if n != 2 {
				t.Fatalf("LenExact inside Update = %d, want 2", n)
			}

			// A View is the WriteTx, read-only.
			wantOK(t, "View inside Update", s.View(func(ro *ReadOnlyTx) error {
				v, ok, _, _, err := ro.Get("y")
				if err != nil || !ok || string(v) != "2" {
					t.Fatalf("View inside Update does not see the tx: %q %v %v", v, ok, err)
				}
				seen := 0
				ro.Ascend("", func(string, []byte, uint64, HLC) bool { seen++; return true })
				if seen != 2 {
					t.Fatalf("Ascend in backed View saw %d keys, want 2", seen)
				}
				return nil
			}))
			ro, err := s.BeginView()
			wantOK(t, "BeginView inside Update", err)
			if _, ok, _, _, _ := ro.Get("x"); !ok {
				t.Fatalf("BeginView inside Update missed x")
			}
			ro.Close()
			if !SessionDebug {
				ro.Close() // idempotent
			}

			for name, call := range waitCalls(s, other) {
				wantNested(t, name+" inside Update", call())
			}
			b := s.NewBatch()
			b.Set("z", []byte("3"), 0)
			_, err = b.Commit(false)
			wantNested(t, "Batch.Commit inside Update", err)
			_, err = s.CumulativeMetrics()
			wantNested(t, "CumulativeMetrics inside Update", err)
			return rollback
		})
		if !errors.Is(err, rollback) {
			t.Fatalf("Update: %v", err)
		}
	})
	// The session's writes inside the Update were rolled back with it.
	for _, k := range []string{"x", "y"} {
		if _, ok, _, _, _ := s.Get(k); ok {
			t.Fatalf("%s survived the rollback", k)
		}
	}
	if _, ok, _, _, _ := s.Get("kept"); !ok {
		t.Fatalf("the session's Delete inside the Update survived the rollback")
	}
	if s.tx() != nil {
		t.Fatalf("session still holds the WriteTx")
	}
}

// TestSessionBeginUpdate: BeginUpdate holds the session's WriteTx until
// Commit or Rollback; the backed View ends with it.
func TestSessionBeginUpdate(t *testing.T) {
	db, _ := openTestDB(t, nil)
	s := db.NewSessionPerGoro()
	tx, err := s.BeginUpdate()
	wantOK(t, "BeginUpdate", err)
	_, err = s.Put("a", []byte("1"), 0)
	wantOK(t, "Put", err)
	ro, err := s.BeginView()
	wantOK(t, "BeginView", err)
	noHang(t, "Sync inside BeginUpdate", func() { wantNested(t, "Sync", s.Sync()) })
	wantOK(t, "Commit", tx.Commit())
	if _, _, _, _, err := ro.Get("a"); !errors.Is(err, ErrTxClosed) {
		t.Fatalf("backed View after Commit: want ErrTxClosed, got %v", err)
	}
	ro.Close()
	noHang(t, "Sync after Commit", func() { wantOK(t, "Sync", s.Sync()) })
	if v, ok, _, _, _ := s.Get("a"); !ok || string(v) != "1" {
		t.Fatalf("a not committed")
	}
}

// TestSessionInsideMerge: inside a Merge callback, every session call and
// every call on the session's WriteTx returns ErrNestedTx.
func TestSessionInsideMerge(t *testing.T) {
	db, _ := openTestDB(t, nil)
	s := db.NewSessionPerGoro()
	check := func(where string, rw *WriteTx) func([]byte, bool, uint64) ([]byte, bool, bool, uint64) {
		return func([]byte, bool, uint64) ([]byte, bool, bool, uint64) {
			_, _, _, _, err := s.Get("m")
			wantNested(t, where+": Get", err)
			_, err = s.Put("p", nil, 0)
			wantNested(t, where+": Put", err)
			wantNested(t, where+": Delete", s.Delete("p"))
			wantNested(t, where+": Merge", s.Merge("p", nil))
			wantNested(t, where+": View", s.View(func(*ReadOnlyTx) error { return nil }))
			_, err = s.BeginView()
			wantNested(t, where+": BeginView", err)
			wantNested(t, where+": Update", s.Update(func(*WriteTx) error { return nil }))
			wantNested(t, where+": Sync", s.Sync())
			_, err = s.LenExact()
			wantNested(t, where+": LenExact", err)
			_, _, err = s.Find(GTE, "")
			wantNested(t, where+": Find", err)
			b := s.NewBatch()
			b.Set("q", []byte("v"), 0)
			_, err = b.Commit(false)
			wantNested(t, where+": Batch.Commit", err)
			if rw != nil {
				_, err = rw.Put("p", nil, 0)
				wantNested(t, where+": rw.Put", err)
				_, _, _, _, err = rw.Get("p")
				wantNested(t, where+": rw.Get", err)
			}
			return []byte("v"), true, false, 0
		}
	}
	noHang(t, "Merge", func() {
		wantOK(t, "Merge", s.Merge("m", check("Merge", nil)))
		wantOK(t, "Update", s.Update(func(rw *WriteTx) error {
			return rw.Merge("m2", check("WriteTx.Merge", rw))
		}))
		wantOK(t, "Update/session Merge", s.Update(func(rw *WriteTx) error {
			return s.Merge("m3", check("session Merge inside Update", rw))
		}))
	})
	if s.holds() {
		t.Fatalf("open = %v after the merges", s.open)
	}
	for _, k := range []string{"m", "m2", "m3"} {
		if _, ok, _, _, _ := s.Get(k); !ok {
			t.Fatalf("%s not merged", k)
		}
	}
}

// TestMergePanicReleasesStripe (D-7): a Merge callback that panics, and
// is recovered by the caller, gave up neither its write stripe nor the
// session's merge state, and the next write waited for ever.
func TestMergePanicReleasesStripe(t *testing.T) {
	db, _ := openTestDB(t, nil)
	s := db.NewSessionPerGoro()
	_, did := panics(func() {
		s.Merge("k", func([]byte, bool, uint64) ([]byte, bool, bool, uint64) {
			panic("callback panic")
		})
	})
	if !did {
		t.Fatalf("Merge did not pass on the callback's panic")
	}
	if s.holds() {
		t.Fatalf("open = %v after a panic", s.open)
	}
	noHang(t, "writes after the panic", func() {
		for i := 0; i < 100; i++ {
			_, err := s.Put("k", []byte("v"), 0)
			wantOK(t, "Put", err)
		}
		wantOK(t, "Sync", s.Sync())
		wantOK(t, "Update", s.Update(func(*WriteTx) error { return nil }))
	})
}

// TestBatchErrorInsideView (D-4): a Batch that recorded an error took the
// whole database before returning it, so inside a View it waited for
// that View for ever. It returns the error first now.
func TestBatchErrorInsideView(t *testing.T) {
	db, _ := openTestDB(t, nil)
	s := db.NewSessionPerGoro()
	noHang(t, "View", func() {
		wantOK(t, "View", s.View(func(*ReadOnlyTx) error {
			b := s.NewBatch()
			b.Set("good", []byte("v"), 0)
			if err := b.Set("", []byte("v"), 0); err == nil {
				t.Fatalf("empty key accepted")
			}
			_, err := b.Commit(false)
			if !errors.Is(err, ErrKeyEmpty) {
				t.Fatalf("Commit: want ErrKeyEmpty, got %v", err)
			}
			// The batch was emptied; it is usable again.
			b.Set("good2", []byte("v"), 0)
			_, err = b.Commit(false)
			return err
		}))
	})
	if _, ok, _, _, _ := s.Get("good"); ok {
		t.Fatalf("a key of the failed batch was committed")
	}
	if _, ok, _, _, _ := s.Get("good2"); !ok {
		t.Fatalf("the batch did not work after its error")
	}
}

// TestPutInsideViewDuringSnapshot (D-3): while a snapshot is active,
// writes need the whole database, so a Put inside a View waited for that
// View. The session now returns ErrNestedTx; outside the View it works.
func TestPutInsideViewDuringSnapshot(t *testing.T) {
	db, _ := openTestDB(t, nil)
	s := db.NewSessionPerGoro()
	_, err := s.Put("a", []byte("1"), 0)
	wantOK(t, "seed", err)
	_, err = s.BeginSnapshot()
	wantOK(t, "BeginSnapshot", err)
	noHang(t, "View", func() {
		wantOK(t, "View", s.View(func(*ReadOnlyTx) error {
			_, err := s.Put("b", []byte("2"), 0)
			wantNested(t, "Put", err)
			wantNested(t, "Delete", s.Delete("a"))
			wantNested(t, "Merge", s.Merge("a", func([]byte, bool, uint64) ([]byte, bool, bool, uint64) {
				return nil, false, false, 0
			}))
			b := s.NewBatch()
			b.Set("c", []byte("3"), 0)
			_, err = b.Commit(false)
			wantNested(t, "Batch.Commit", err)
			return nil
		}))
		_, err := s.Put("b", []byte("2"), 0)
		wantOK(t, "Put outside the View", err)
	})
	_, err = s.EndSnapshot()
	wantOK(t, "EndSnapshot", err)
}

// TestReadOnlyTxDoubleClose (D-28): a second Close drove the reader count
// of the View's epoch below zero. Now it does nothing.
func TestReadOnlyTxDoubleClose(t *testing.T) {
	db, _ := openTestDB(t, nil)
	s := db.NewSessionPerGoro()
	ro, err := s.BeginView()
	wantOK(t, "BeginView", err)
	ro.Close()
	if !SessionDebug {
		ro.Close()
	}
	if s.holds() {
		t.Fatalf("open = %v", s.open)
	}
	// A Close inside View, of the View's own tx, does not end it early.
	wantOK(t, "View", s.View(func(ro *ReadOnlyTx) error {
		ro.Close()
		_, _, _, _, err := ro.Get("a")
		return err
	}))
	noHang(t, "Sync", func() { wantOK(t, "Sync", s.Sync()) })
}

// TestReadOnlyTxAfterClose (D-31): a View used after it ended read
// outside its snapshot. Now its calls return ErrTxClosed, or panic with
// it where they have no error result.
func TestReadOnlyTxAfterClose(t *testing.T) {
	db, _ := openTestDB(t, nil)
	s := db.NewSessionPerGoro()
	var kept *ReadOnlyTx
	wantOK(t, "View", s.View(func(ro *ReadOnlyTx) error { kept = ro; return nil }))
	ro, err := s.BeginView()
	wantOK(t, "BeginView", err)
	ro.Close()
	for _, r := range []*ReadOnlyTx{kept, ro} {
		if _, _, _, _, err := r.Get("a"); !errors.Is(err, ErrTxClosed) {
			t.Fatalf("Get: %v", err)
		}
		if _, err := r.GetKV("a"); !errors.Is(err, ErrTxClosed) {
			t.Fatalf("GetKV: %v", err)
		}
		if _, _, err := r.Find(GTE, ""); !errors.Is(err, ErrTxClosed) {
			t.Fatalf("Find: %v", err)
		}
		if _, _, _, err := r.FetchLarge(&KV{Key: "a"}); !errors.Is(err, ErrTxClosed) {
			t.Fatalf("FetchLarge: %v", err)
		}
		for name, fn := range map[string]func(){
			"NewIter":  func() { r.NewIter() },
			"LenExact": func() { r.LenExact() },
			"Ascend":   func() { r.Ascend("", func(string, []byte, uint64, HLC) bool { return true }) },
		} {
			if msg, did := panics(fn); !did || !strings.Contains(msg, ErrTxClosed.Error()) {
				t.Fatalf("%s after Close: panicked=%v %q", name, did, msg)
			}
		}
	}
}

// TestKVcloserFetchAfterViewClosed (D-30): a KVcloser found in a View and
// fetched after the View ended read with a lock it no longer had.
func TestKVcloserFetchAfterViewClosed(t *testing.T) {
	db, _ := openTestDB(t, nil)
	s := db.NewSessionPerGoro()
	big := []byte(strings.Repeat("v", 1000))
	_, err := s.Put("big", big, 0)
	wantOK(t, "Put", err)
	wantOK(t, "Sync", s.Sync())

	ro, err := s.BeginView()
	wantOK(t, "BeginView", err)
	kvc, _, err := ro.Find(Exact|LAZY_LARGE, "big")
	wantOK(t, "Find", err)
	if kvc == nil || !kvc.HasVPtr() {
		t.Skipf("value not in the VLOG: %v", kvc)
	}
	ro.Close()
	if err := kvc.Fetch(); !errors.Is(err, ErrTxClosed) {
		t.Fatalf("Fetch after Close: want ErrTxClosed, got %v", err)
	}
	kvc.Close()

	// Fetched while the View is open, it works.
	ro, err = s.BeginView()
	wantOK(t, "BeginView", err)
	kvc, _, err = ro.Find(Exact|LAZY_LARGE, "big")
	wantOK(t, "Find", err)
	wantOK(t, "Fetch", kvc.Fetch())
	if string(kvc.Value) != string(big) {
		t.Fatalf("Fetch read %d bytes", len(kvc.Value))
	}
	kvc.Close()
	ro.Close()
}

// TestSessionClose: Close refuses while something is open, then makes the
// session refuse calls with ErrClosed; db.Close does the same for all.
func TestSessionClose(t *testing.T) {
	db, _ := openTestDB(t, nil)
	s := db.NewSessionPerGoro()
	tx, err := s.BeginUpdate()
	wantOK(t, "BeginUpdate", err)
	if err := s.Close(); err == nil {
		t.Fatalf("Close with a WriteTx open succeeded")
	}
	wantOK(t, "Rollback", tx.Rollback())
	wantOK(t, "Close", s.Close())
	wantOK(t, "Close again", s.Close())
	if _, err := s.Put("a", nil, 0); !errors.Is(err, ErrClosed) {
		t.Fatalf("Put on a closed session: %v", err)
	}
	if err := s.Sync(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Sync on a closed session: %v", err)
	}

	s2 := db.NewSessionPerGoro()
	db.Close()
	if _, _, _, _, err := s2.Get("a"); !errors.Is(err, ErrClosed) {
		t.Fatalf("Get after db.Close: %v", err)
	}
	if _, err := s2.BeginView(); !errors.Is(err, ErrClosed) {
		t.Fatalf("BeginView after db.Close: %v", err)
	}
	if err := s2.Update(func(*WriteTx) error { return nil }); !errors.Is(err, ErrClosed) {
		t.Fatalf("Update after db.Close: %v", err)
	}
}

// TestSessionNestedErrorSaysWhat: ErrNestedTx names the call and what was
// open.
func TestSessionNestedErrorSaysWhat(t *testing.T) {
	db, _ := openTestDB(t, nil)
	s := db.NewSessionPerGoro()
	s.View(func(*ReadOnlyTx) error {
		err := s.Sync()
		want := "Sync inside 1 View"
		if SessionDebug {
			want = "Sync inside View"
		}
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("err = %v", err)
		}
		return nil
	})
	s.Update(func(*WriteTx) error {
		err := s.Sync()
		want := "Sync inside 1 Update"
		if SessionDebug {
			want = "Sync inside Update"
		}
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("err = %v", err)
		}
		return nil
	})
}

// withSessionDebug turns on SessionDebug for the test.
func withSessionDebug(t *testing.T) {
	old := SessionDebug
	SessionDebug = true
	t.Cleanup(func() { SessionDebug = old })
}

// TestSessionDebugOwner: in debug mode a session used by another
// goroutine panics, as do its transactions and iterators.
func TestSessionDebugOwner(t *testing.T) {
	withSessionDebug(t)
	db, _ := openTestDB(t, nil)
	s := db.NewSessionPerGoro()
	ro, err := s.BeginView()
	wantOK(t, "BeginView", err)
	it := ro.NewIter()
	tx2 := db.NewSessionPerGoro() // for a WriteTx, after the View

	calls := map[string]func(){
		"Get":          func() { s.Get("a") },
		"Put":          func() { s.Put("a", nil, 0) },
		"ro.Get":       func() { ro.Get("a") },
		"it.SeekFirst": func() { it.SeekFirst() },
	}
	for name, fn := range calls {
		ch := make(chan string, 1)
		go func() {
			msg, did := panics(fn)
			if !did {
				msg = ""
			}
			ch <- msg
		}()
		if msg := <-ch; !strings.Contains(msg, "each goroutine must use its own session") {
			t.Fatalf("%s from another goroutine: %q", name, msg)
		}
	}
	ro.Close()

	w, err := tx2.BeginUpdate()
	wantOK(t, "BeginUpdate", err)
	ch := make(chan string, 1)
	go func() {
		msg, _ := panics(func() { w.Put("a", nil, 0) })
		ch <- msg
	}()
	if msg := <-ch; !strings.Contains(msg, "each goroutine must use its own session") {
		t.Fatalf("WriteTx.Put from another goroutine: %q", msg)
	}
	wantOK(t, "Rollback", w.Rollback())
}

// TestSessionDebugTwoSessions: in debug mode a goroutine's second session
// does not get around the rules: a call that waits for Views, inside a
// View of the first session, returns ErrNestedTx.
func TestSessionDebugTwoSessions(t *testing.T) {
	withSessionDebug(t)
	db, _ := openTestDB(t, nil)
	s1 := db.NewSessionPerGoro()
	s2 := db.NewSessionPerGoro()
	noHang(t, "View", func() {
		wantOK(t, "View", s1.View(func(*ReadOnlyTx) error {
			err := s2.Update(func(*WriteTx) error { return nil })
			wantNested(t, "Update of a second session", err)
			if !strings.Contains(err.Error(), "another session of this goroutine") {
				t.Fatalf("err = %v", err)
			}
			// It says where the View began.
			if !strings.Contains(err.Error(), "opened at") || !strings.Contains(err.Error(), "session_test.go") {
				t.Fatalf("err has no stack: %v", err)
			}
			wantNested(t, "Sync of a second session", s2.Sync())
			return nil
		}))
	})
	// Sessions of another database are not counted.
	other, _ := openTestDB(t, nil)
	so := other.NewSessionPerGoro()
	wantOK(t, "View", s1.View(func(*ReadOnlyTx) error {
		return so.Sync()
	}))
}

// TestSessionDebugDoubleCloseAndDBClose: in debug mode, a ReadOnlyTx
// closed twice panics, as does db.Close from a goroutine with a View open
// on it.
func TestSessionDebugDoubleCloseAndDBClose(t *testing.T) {
	withSessionDebug(t)
	db, _ := openTestDB(t, nil)
	s := db.NewSessionPerGoro()
	ro, err := s.BeginView()
	wantOK(t, "BeginView", err)
	ro.Close()
	if msg, did := panics(ro.Close); !did || !strings.Contains(msg, "called twice") {
		t.Fatalf("double Close: %v %q", did, msg)
	}
	ro, err = s.BeginView()
	wantOK(t, "BeginView", err)
	if msg, did := panics(func() { db.Close() }); !did || !strings.Contains(msg, "Close would wait") {
		t.Fatalf("db.Close with a View open: %v %q", did, msg)
	}
	ro.Close()
	// Close of a session with a View open says where it began.
	ro, err = s.BeginView()
	wantOK(t, "BeginView after the refused db.Close", err)
	if err := s.Close(); err == nil || !strings.Contains(err.Error(), "opened at") {
		t.Fatalf("session Close with a View open: %v", err)
	}
	ro.Close()
	wantOK(t, "Close", s.Close())
}

// TestSessionDebugOffIsCheap: with SessionDebug off a session has no
// debug state and checks no goroutine.
func TestSessionDebugOffIsCheap(t *testing.T) {
	old := SessionDebug
	SessionDebug = false
	defer func() { SessionDebug = old }()
	db, _ := openTestDB(t, nil)
	s := db.NewSessionPerGoro()
	if s.dbg != nil {
		t.Fatalf("debug state without SessionDebug")
	}
	allocs := testing.AllocsPerRun(100, func() {
		s.LenApprox()
	})
	if allocs != 0 {
		t.Fatalf("LenApprox allocates %v", allocs)
	}
}

// TestIterGetAnySizeInlineHlc: GetAnySize returned an HLC of 0 for an
// inline value (found by matching ramflextree's API).
func TestIterGetAnySizeInlineHlc(t *testing.T) {
	db, _ := openTestDB(t, nil)
	s := db.NewSessionPerGoro()
	h, err := s.Put("k", []byte("small"), 0)
	wantOK(t, "Put", err)
	wantOK(t, "View", s.View(func(ro *ReadOnlyTx) error {
		it := ro.NewIter()
		it.SeekFirst()
		_, v, _, hlc, found, err := it.GetAnySize()
		if err != nil || !found || string(v) != "small" || hlc != h {
			t.Fatalf("GetAnySize: %q found=%v hlc=%v want %v err=%v", v, found, hlc, h, err)
		}
		return nil
	}))
}

// nestViews opens depth Views, each inside the last, as helper functions
// that each open their own would, and calls fn in the innermost.
func nestViews(t *testing.T, s *SessionPerGoro, depth int, fn func()) {
	if depth == 0 {
		fn()
		return
	}
	wantOK(t, "nested View", s.View(func(ro *ReadOnlyTx) error {
		if _, ok, _, _, _ := ro.Get("a"); !ok {
			t.Fatalf("View at depth %d lost a", depth)
		}
		// An ordered Find and a BeginView in each.
		kvc, _, err := s.Find(GTE, "")
		wantOK(t, "Find", err)
		kvc.Close()
		bv, err := s.BeginView()
		wantOK(t, "BeginView", err)
		defer bv.Close()
		nestViews(t, s, depth-1, fn)
		return nil
	}))
}

// TestSessionDeepNesting: Views nest to any depth, as helper functions
// open them; the rules hold at every depth, and the session ends with
// nothing open.
func TestSessionDeepNesting(t *testing.T) {
	db, _ := openTestDB(t, nil)
	s := db.NewSessionPerGoro()
	_, err := s.Put("a", []byte("1"), 0)
	wantOK(t, "Put", err)
	noHang(t, "deep", func() {
		nestViews(t, s, 20, func() {
			if n := s.viewsOpen(); n != 40 {
				t.Fatalf("viewsOpen = %d, want 40", n)
			}
			err := s.Sync()
			wantNested(t, "Sync at depth 20", err)
			if !SessionDebug && !strings.Contains(err.Error(), "20 View, 20 BeginView") {
				t.Fatalf("err = %v", err)
			}
			if SessionDebug && !strings.Contains(err.Error(), "View > BeginView > View") {
				t.Fatalf("err = %v", err)
			}
			_, err = s.Put("b", []byte("2"), 0)
			wantOK(t, "Put at depth 20", err)
		})
		// A BeginView handle that outlives the View it was opened in.
		var kept *ReadOnlyTx
		wantOK(t, "View", s.View(func(*ReadOnlyTx) error {
			kept, err = s.BeginView()
			return err
		}))
		wantNested(t, "Sync with a BeginView open", s.Sync())
		kept.Close()
		if s.holds() {
			t.Fatalf("open = %v at the end", s.open)
		}
		wantOK(t, "Sync", s.Sync())
	})
}

// TestSessionNoAllocs: the checks a Get makes allocate nothing.
func TestSessionNoAllocs(t *testing.T) {
	if SessionDebug {
		t.Skip("debug mode records stacks")
	}
	db, _ := openTestDB(t, nil)
	s := db.NewSessionPerGoro()
	s.Put("a", []byte("1"), 0)
	n := testing.AllocsPerRun(100, func() {
		if err := s.inMergeErr("Get"); err != nil {
			t.Fatal(err)
		}
		s.pushOp(opView)
		s.popOp(opView)
		_ = s.holds()
	})
	if n != 0 {
		t.Fatalf("allocs = %v", n)
	}
}

// waitMaintAtGate waits until a maintenance call holds the turnstile,
// waiting at viewGate for the open View group.
func waitMaintAtGate(t *testing.T, db *FlexDB) {
	t.Helper()
	for i := 0; ; i++ {
		if !db.topMutRW.viewTurn.TryLock() {
			return
		}
		db.topMutRW.viewTurn.Unlock()
		if i > 10000 {
			t.Fatalf("no maintenance call waiting")
		}
		time.Sleep(time.Millisecond)
	}
}

// TestNestedViewWhileMaintWaits (D-9): a View inside a View passed the
// turnstile, which a maintenance call waiting for the outer View held:
// the nested View waited for the call, the call for the outer View, and
// the outer View for the nested one. A session's nested Views now rejoin
// the view group past the turnstile (rejoinView), at any depth.
func TestNestedViewWhileMaintWaits(t *testing.T) {
	db, _ := openTestDB(t, nil)
	s := db.NewSessionPerGoro()
	_, err := s.Put("a", []byte("1"), 0)
	wantOK(t, "Put", err)
	var kept *ReadOnlyTx
	maintDone := make(chan error, 1)
	noHang(t, "nested Views", func() {
		wantOK(t, "View", s.View(func(*ReadOnlyTx) error {
			go func() {
				_, err := db.NewSessionPerGoro().VacuumKV()
				maintDone <- err
			}()
			waitMaintAtGate(t, db)
			nestViews(t, s, 5, func() {
				select {
				case <-maintDone:
					t.Fatalf("maintenance ran with Views open")
				default:
				}
			})
			// A BeginView that outlives this View.
			kept, err = s.BeginView()
			return err
		}))
		// The group holds on while kept is open; a View opened now
		// rejoins too.
		wantOK(t, "View with a BeginView open", s.View(func(ro *ReadOnlyTx) error {
			_, _, _, _, err := ro.Get("a")
			return err
		}))
		select {
		case <-maintDone:
			t.Fatalf("maintenance ran with a BeginView open")
		case <-time.After(50 * time.Millisecond):
		}
		kept.Close()
		wantOK(t, "VacuumKV", <-maintDone)
	})
	if v := db.topMutRW.viewCount; v != 0 {
		t.Fatalf("viewCount = %d", v)
	}
}

// TestViewInsideUpdateWhileMaintWaits (D-2): a View inside an Update
// passed the turnstile, which a maintenance call held while it waited
// for the Update to end. The session's View inside its Update is now the
// WriteTx's own read-only face, with no lock: it never waits.
func TestViewInsideUpdateWhileMaintWaits(t *testing.T) {
	db, _ := openTestDB(t, nil)
	s := db.NewSessionPerGoro()
	_, err := s.Put("a", []byte("1"), 0)
	wantOK(t, "Put", err)
	maintDone := make(chan error, 1)
	noHang(t, "View inside Update", func() {
		wantOK(t, "Update", s.Update(func(rw *WriteTx) error {
			_, err := rw.Put("b", []byte("2"), 0)
			wantOK(t, "rw.Put", err)
			go func() {
				_, err := db.NewSessionPerGoro().VacuumKV()
				maintDone <- err
			}()
			time.Sleep(50 * time.Millisecond) // the call is waiting for this WriteTx
			return s.View(func(ro *ReadOnlyTx) error {
				for _, k := range []string{"a", "b"} {
					if _, ok, _, _, err := ro.Get(k); err != nil || !ok {
						t.Fatalf("View inside Update: Get %s = %v %v", k, ok, err)
					}
				}
				kvc, _, err := s.Find(GTE, "")
				wantOK(t, "ordered Find", err)
				kvc.Close()
				return nil
			})
		}))
		wantOK(t, "VacuumKV", <-maintDone)
	})
}

// TestViewInsideExclusiveUpdate: an Update that has the database to
// itself (a snapshot is active) has Views inside it backed by it, which
// read its writes; a real View would wait for it for ever.
func TestViewInsideExclusiveUpdate(t *testing.T) {
	db, _ := openTestDB(t, nil)
	s := db.NewSessionPerGoro()
	_, err := s.Put("a", []byte("1"), 0)
	wantOK(t, "Put", err)
	_, err = s.BeginSnapshot()
	wantOK(t, "BeginSnapshot", err)
	noHang(t, "View inside exclusive Update", func() {
		wantOK(t, "Update", s.Update(func(rw *WriteTx) error {
			if rw.shared {
				t.Skip("the Update ran shared: this test needs one that has the database to itself")
			}
			_, err := s.Put("b", []byte("2"), 0)
			wantOK(t, "Put", err)
			wantOK(t, "nested Views", s.View(func(ro *ReadOnlyTx) error {
				return s.View(func(ro2 *ReadOnlyTx) error {
					n := 0
					ro2.Ascend("", func(string, []byte, uint64, HLC) bool { n++; return true })
					if n != 2 {
						t.Fatalf("Ascend saw %d keys, want 2", n)
					}
					return nil
				})
			}))
			return nil
		}))
	})
	_, err = s.EndSnapshot()
	wantOK(t, "EndSnapshot", err)
}

// TestPutInsideViewFullMemtableSameSession: inside a View, a write that
// finds the memtable full writes anyway past the target and fails with
// ErrMemoryFull at the hard cap; it never waits for room, which would
// wait for its own View.
func TestPutInsideViewFullMemtableSameSession(t *testing.T) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	s := db.NewSessionPerGoro()
	noHang(t, "full memtable", func() {
		wantOK(t, "View", s.View(func(*ReadOnlyTx) error {
			db.mset.Load().mt.size.Store(memtableCap)
			_, err := s.Put("b", []byte("2"), 0)
			wantOK(t, "Put past the target", err)
			db.mset.Load().mt.size.Store(memtableCap)
			b := s.NewBatch()
			b.Set("c", []byte("3"), 0)
			_, err = b.Commit(false)
			wantOK(t, "Batch past the target", err)
			db.mset.Load().mt.size.Store(memtableHardCap)
			if _, err := s.Put("d", []byte("4"), 0); !errors.Is(err, ErrMemoryFull) {
				t.Fatalf("Put at the hard cap: %v, want ErrMemoryFull", err)
			}
			db.mset.Load().mt.size.Store(memtableHardCap)
			if err := s.Merge("e", func([]byte, bool, uint64) ([]byte, bool, bool, uint64) {
				return []byte("5"), true, false, 0
			}); !errors.Is(err, ErrMemoryFull) {
				t.Fatalf("Merge at the hard cap: %v, want ErrMemoryFull", err)
			}
			return nil
		}))
		db.mset.Load().mt.size.Store(0)
		_, err := s.Put("f", []byte("6"), 0)
		wantOK(t, "Put after the View", err)
	})
}
