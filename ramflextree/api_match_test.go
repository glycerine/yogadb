package ramflextree

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"
)

// The interfaces below pin ramflextree's public API to yogadb's: each
// one lists, with yogadb's signatures, the exported methods of a type,
// so that code written against ramflextree compiles unchanged against
// yogadb. If yogadb's API changes, change these to match it, then
// ramflextree. (Disk-only yogadb API, such as snapshots and MergeFrom,
// is left out: ramflextree does not have it.)

type yogaSessionAPI interface {
	BeginUpdate() (*WriteTx, error)
	BeginView() (*ReadOnlyTx, error)
	CheckIntegrity() ([]IntegrityError, error)
	Clear(includeLarge bool) (allGone bool, err error)
	Close() error
	CumulativeMetrics() (*Metrics, error)
	Delete(key string) error
	DeleteRange(includeLarge bool, begKey, endKey string, begInclusive, endInclusive bool) (n int64, allGone bool, err error)
	FetchLarge(kv *KV) (val []byte, vtyp uint64, hlc HLC, err error)
	Find(smod SearchModifier, key string) (kvc *KVcloser, exact bool, err error)
	Get(key string) (value []byte, found bool, vtyp uint64, hlc HLC, err error)
	GetKV(key string) (kv *KVcloser, err error)
	LenApprox() int64
	LenApproxBigSmall() (big int64, small int64)
	LenBigSmallExact() (big int64, small int64, err error)
	LenExact() (int64, error)
	Merge(key string, fn func(oldVal []byte, exists bool, oldVtyp uint64) (newVal []byte, write bool, doDelete bool, newVtyp uint64)) (err error)
	MetricsSinceOpen() (*Metrics, error)
	NewBatch() (b *Batch)
	Put(key string, value []byte, vtyp uint64) (hlc HLC, err error)
	Sync() (err error)
	Update(fn func(rw *WriteTx) error) (err error)
	VacuumKV() (*VacuumKVStats, error)
	VacuumVLOG() (*VacuumVLOGStats, error)
	View(fn func(ro *ReadOnlyTx) error) (err error)
}

type yogaReadOnlyTxAPI interface {
	Ascend(pivot string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool)
	AscendRange(greaterOrEqual, lessThan string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool)
	Close()
	Descend(pivot string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool)
	DescendRange(lessOrEqual, greaterThan string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool)
	FetchLarge(kv *KV) (val []byte, vtyp uint64, hlc HLC, err error)
	Find(smod SearchModifier, key string) (kvc *KVcloser, exact bool, err error)
	FindIt(smod SearchModifier, key string) (kvc *KVcloser, exact bool, err error, it *Iter)
	Get(key string) (value []byte, found bool, vtyp uint64, hlc HLC, err error)
	GetKV(key string) (kv *KVcloser, err error)
	LenApprox() int64
	LenApproxBigSmall() (big, small int64)
	LenBigSmallExact() (big, small int64)
	LenExact() int64
	NewIter() *Iter
}

type yogaWriteTxAPI interface {
	Ascend(pivot string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool)
	AscendRange(greaterOrEqual, lessThan string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool)
	Clear(includeLarge bool) (allGone bool, err error)
	Commit() (err error)
	Delete(key string) error
	DeleteRange(includeLarge bool, begKey, endKey string, begInclusive, endInclusive bool) (n int64, allGone bool, err error)
	Descend(pivot string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool)
	DescendRange(lessOrEqual, greaterThan string, callback func(key string, value []byte, vtyp uint64, hlc HLC) bool)
	FetchLarge(kv *KV) (val []byte, vtyp uint64, hlc HLC, err error)
	Find(smod SearchModifier, key string) (kvc *KVcloser, exact bool, err error)
	FindIt(smod SearchModifier, key string) (kvc *KVcloser, exact bool, err error, it *Iter)
	Get(key string) (value []byte, found bool, vtyp uint64, hlc HLC, err error)
	GetKV(key string) (kv *KVcloser, err error)
	LenApprox() int64
	LenApproxBigSmall() (big, small int64)
	LenBigSmallExact() (big, small int64)
	LenExact() int64
	Merge(key string, callback func(oldVal []byte, exists bool, oldVtyp uint64) (newVal []byte, write bool, doDelete bool, newVtype uint64)) error
	NewIter() *Iter
	Put(key string, value []byte, vtyp uint64) (HLC, error)
	Rollback() error
}

type yogaIterAPI interface {
	Close()
	FetchV() (val []byte, vtyp uint64, hlc HLC, err error)
	FetchVAppend(dst []byte) (val []byte, vtyp uint64, hlc HLC, err error)
	GetAnySize() (key string, val []byte, vtyp uint64, hlc HLC, found bool, err error)
	GetAnySizeAppend(dst []byte) (key string, val []byte, vtyp uint64, hlc HLC, found bool, err error)
	Hlc() HLC
	KV() *KV
	Key() string
	Large() bool
	Next()
	Prev()
	Seek(target string)
	SeekFirst()
	SeekLast()
	Valid() bool
	Vel() (val []byte, empty, large bool)
	Vin() (val []byte)
	Vtyp() uint64
}

type yogaBatchAPI interface {
	Close()
	Commit(doFsync bool) (interv HLCInterval, err error)
	CommitGetMetrics(doFsync bool) (HLCInterval, *Metrics, error)
	Delete(key string)
	Reset()
	Set(key string, value []byte, vtyp uint64) (err error)
	SetBytes(key []byte, value []byte, vtyp uint64) (err error)
	SetBytesView(key []byte, value []byte, vtyp uint64) (err error)
	SetOwned(key string, value []byte, vtyp uint64) (err error)
}

type yogaKVcloserAPI interface {
	Close()
	Fetch() error
}

type yogaFlexDBAPI interface {
	AllowReads()
	Close() *Metrics
	NewSessionPerGoro() *SessionPerGoro
}

var (
	_ yogaSessionAPI    = (*SessionPerGoro)(nil)
	_ yogaReadOnlyTxAPI = (*ReadOnlyTx)(nil)
	_ yogaWriteTxAPI    = (*WriteTx)(nil)
	_ yogaIterAPI       = (*Iter)(nil)
	_ yogaBatchAPI      = (*Batch)(nil)
	_ yogaKVcloserAPI   = (*KVcloser)(nil)
	_ yogaFlexDBAPI     = (*FlexDB)(nil)

	// yogadb's error for a WriteTx used after Commit or Rollback.
	_ error = ErrWriteTxClosed
	// yogadb's session errors and debug switch.
	_ error = ErrNestedTx
	_ error = ErrTxClosed
	_ error = ErrClosed
	_ bool  = SessionDebug
)

// ====================== helpers ======================

type apiVer struct {
	val  string
	vtyp uint64
	hlc  HLC
}

// apiState returns every live key's value, vtyp and HLC, read three
// ways that must agree: Get, an iterator, and Ascend.
func apiState(t *testing.T, db *FlexDB) map[string]apiVer {
	t.Helper()
	m := make(map[string]apiVer)
	err := db.sess().View(func(ro *ReadOnlyTx) error {
		ro.Ascend("", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
			m[key] = apiVer{val: string(value), vtyp: vtyp, hlc: hlc}
			return true
		})
		it := ro.NewIter()
		n := 0
		for it.SeekFirst(); it.Valid(); it.Next() {
			n++
			key, val, vtyp, hlc, found, err := it.GetAnySize()
			if err != nil || !found {
				t.Fatalf("GetAnySize: found=%v err=%v", found, err)
			}
			want := m[key]
			if string(val) != want.val || vtyp != want.vtyp || hlc != want.hlc {
				t.Fatalf("iter %q: got (%q,%d,%v) Ascend gave %+v", key, val, vtyp, hlc, want)
			}
		}
		if n != len(m) {
			t.Fatalf("iter saw %d keys, Ascend %d", n, len(m))
		}
		for key, want := range m {
			val, found, vtyp, hlc, err := ro.Get(key)
			if err != nil || !found {
				t.Fatalf("Get %q: found=%v err=%v", key, found, err)
			}
			if string(val) != want.val || vtyp != want.vtyp || hlc != want.hlc {
				t.Fatalf("Get %q: got (%q,%d,%v) want %+v", key, val, vtyp, hlc, want)
			}
		}
		if ro.LenExact() != int64(len(m)) || ro.LenApprox() != int64(len(m)) {
			t.Fatalf("LenExact=%d LenApprox=%d, but %d live keys", ro.LenExact(), ro.LenApprox(), len(m))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func apiSameState(t *testing.T, what string, got, want map[string]apiVer) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: %d keys, want %d", what, len(got), len(want))
	}
	for k, w := range want {
		g, ok := got[k]
		if !ok {
			t.Fatalf("%s: key %q missing", what, k)
		}
		if g != w {
			t.Fatalf("%s: key %q = %+v, want %+v", what, k, g, w)
		}
	}
}

// apiPopulate writes n keys k000.. with vtyp i; when synced, they are
// flushed to the FlexSpace, else left in the memtable.
func apiPopulate(t *testing.T, db *FlexDB, n int, synced bool) {
	t.Helper()
	s := db.sess()
	for i := 0; i < n; i++ {
		if _, err := s.Put(fmt.Sprintf("k%03d", i), []byte(fmt.Sprintf("v%03d", i)), uint64(i)); err != nil {
			t.Fatal(err)
		}
	}
	if synced {
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
	}
}

func apiCheckIntegrity(t *testing.T, db *FlexDB) {
	t.Helper()
	if errs := must(db.sess().CheckIntegrity()); len(errs) > 0 {
		t.Fatalf("CheckIntegrity: %v", errs)
	}
}

// ====================== Rollback ======================

// TestWriteTxRollbackRestores checks that Rollback undoes every kind of
// write, restoring each key's value, vtyp and original HLC, whether
// the key's prior version is in the memtable or the FlexSpace.
func TestWriteTxRollbackRestores(t *testing.T) {
	ops := []struct {
		name string
		fn   func(t *testing.T, tx *WriteTx)
	}{
		{"put new key", func(t *testing.T, tx *WriteTx) {
			if _, err := tx.Put("new", []byte("x"), 7); err != nil {
				t.Fatal(err)
			}
		}},
		{"overwrite", func(t *testing.T, tx *WriteTx) {
			if _, err := tx.Put("k003", []byte("changed"), 99); err != nil {
				t.Fatal(err)
			}
			// a second write to the same key
			if _, err := tx.Put("k003", []byte("changed again"), 100); err != nil {
				t.Fatal(err)
			}
		}},
		{"delete", func(t *testing.T, tx *WriteTx) {
			if err := tx.Delete("k004"); err != nil {
				t.Fatal(err)
			}
		}},
		{"delete then put", func(t *testing.T, tx *WriteTx) {
			if err := tx.Delete("k004"); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Put("k004", []byte("reborn"), 1); err != nil {
				t.Fatal(err)
			}
		}},
		{"merge update", func(t *testing.T, tx *WriteTx) {
			err := tx.Merge("k005", func(old []byte, exists bool, oldVtyp uint64) ([]byte, bool, bool, uint64) {
				return append(append([]byte{}, old...), "+m"...), true, false, oldVtyp + 1
			})
			if err != nil {
				t.Fatal(err)
			}
		}},
		{"merge create", func(t *testing.T, tx *WriteTx) {
			err := tx.Merge("mnew", func(old []byte, exists bool, oldVtyp uint64) ([]byte, bool, bool, uint64) {
				return []byte("created"), true, false, 3
			})
			if err != nil {
				t.Fatal(err)
			}
		}},
		{"merge delete", func(t *testing.T, tx *WriteTx) {
			err := tx.Merge("k006", func(old []byte, exists bool, oldVtyp uint64) ([]byte, bool, bool, uint64) {
				return nil, false, true, 0
			})
			if err != nil {
				t.Fatal(err)
			}
		}},
		{"delete range", func(t *testing.T, tx *WriteTx) {
			n, allGone, err := tx.DeleteRange(true, "k010", "k020", true, false)
			if err != nil || allGone || n != 10 {
				t.Fatalf("DeleteRange: n=%d allGone=%v err=%v", n, allGone, err)
			}
		}},
		{"delete range open end", func(t *testing.T, tx *WriteTx) {
			n, allGone, err := tx.DeleteRange(true, "k030", "", true, false)
			if err != nil || allGone || n != 10 {
				t.Fatalf("DeleteRange: n=%d allGone=%v err=%v", n, allGone, err)
			}
		}},
		{"clear small", func(t *testing.T, tx *WriteTx) {
			allGone, err := tx.Clear(false)
			if err != nil || allGone {
				t.Fatalf("Clear(false): allGone=%v err=%v", allGone, err)
			}
			if tx.LenExact() != 0 {
				t.Fatalf("LenExact after Clear(false) = %d", tx.LenExact())
			}
		}},
	}
	for _, synced := range []bool{false, true} {
		for _, op := range ops {
			t.Run(fmt.Sprintf("%s/synced=%v", op.name, synced), func(t *testing.T) {
				db := openTestDB(t, nil)
				apiPopulate(t, db, 40, synced)
				// Some versions in the memtable over the synced ones.
				if _, err := db.sess().Put("k005", []byte("v005b"), 55); err != nil {
					t.Fatal(err)
				}
				before := apiState(t, db)

				// Through BeginUpdate + Rollback.
				tx, err := db.sess().BeginUpdate()
				if err != nil {
					t.Fatal(err)
				}
				op.fn(t, tx)
				if err := tx.Rollback(); err != nil {
					t.Fatal(err)
				}
				apiSameState(t, "after Rollback", apiState(t, db), before)
				apiCheckIntegrity(t, db)

				// Through Update returning an error.
				myErr := errors.New("abort")
				err = db.sess().Update(func(tx *WriteTx) error {
					op.fn(t, tx)
					return myErr
				})
				if !errors.Is(err, myErr) {
					t.Fatalf("Update returned %v, want %v", err, myErr)
				}
				apiSameState(t, "after Update error", apiState(t, db), before)
				apiCheckIntegrity(t, db)

				// The state still takes writes, and syncs.
				if _, err := db.sess().Put("k001", []byte("later"), 1); err != nil {
					t.Fatal(err)
				}
				if err := db.sess().Sync(); err != nil {
					t.Fatal(err)
				}
				apiCheckIntegrity(t, db)
				after := apiState(t, db)
				if after["k001"].val != "later" {
					t.Fatalf("k001 = %+v after a later Put", after["k001"])
				}
			})
		}
	}
}

// TestWriteTxCommitKeeps checks that Commit keeps the writes.
func TestWriteTxCommitKeeps(t *testing.T) {
	db := openTestDB(t, nil)
	apiPopulate(t, db, 10, true)
	tx, err := db.sess().BeginUpdate()
	if err != nil {
		t.Fatal(err)
	}
	h, err := tx.Put("k001", []byte("new"), 11)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Delete("k002"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	m := apiState(t, db)
	if got := m["k001"]; got != (apiVer{"new", 11, h}) {
		t.Fatalf("k001 = %+v", got)
	}
	if _, ok := m["k002"]; ok || len(m) != 9 {
		t.Fatalf("k002 still there, or %d keys", len(m))
	}
}

// ====================== Commit/Rollback are terminal ======================

func TestWriteTxTerminalIdempotent(t *testing.T) {
	for _, first := range []string{"Commit", "Rollback"} {
		t.Run(first, func(t *testing.T) {
			db := openTestDB(t, nil)
			apiPopulate(t, db, 5, false)
			tx, err := db.sess().BeginUpdate()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Put("x", []byte("y"), 0); err != nil {
				t.Fatal(err)
			}
			if first == "Commit" {
				err = tx.Commit()
			} else {
				err = tx.Rollback()
			}
			if err != nil {
				t.Fatal(err)
			}
			// Both are now no-ops.
			for i := 0; i < 2; i++ {
				if err := tx.Commit(); err != nil {
					t.Fatalf("second Commit: %v", err)
				}
				if err := tx.Rollback(); err != nil {
					t.Fatalf("second Rollback: %v", err)
				}
			}
			_, found, _, _, _ := db.sess().Get("x")
			if found != (first == "Commit") {
				t.Fatalf("after %s, x found=%v", first, found)
			}

			// Methods with an error result return ErrWriteTxClosed.
			if _, _, _, _, err := tx.Get("k001"); !errors.Is(err, ErrWriteTxClosed) {
				t.Fatalf("Get: %v", err)
			}
			if _, err := tx.GetKV("k001"); !errors.Is(err, ErrWriteTxClosed) {
				t.Fatalf("GetKV: %v", err)
			}
			if _, err := tx.Put("a", nil, 0); !errors.Is(err, ErrWriteTxClosed) {
				t.Fatalf("Put: %v", err)
			}
			if err := tx.Delete("a"); !errors.Is(err, ErrWriteTxClosed) {
				t.Fatalf("Delete: %v", err)
			}
			if _, _, err := tx.DeleteRange(true, "a", "b", true, true); !errors.Is(err, ErrWriteTxClosed) {
				t.Fatalf("DeleteRange: %v", err)
			}
			if _, err := tx.Clear(true); !errors.Is(err, ErrWriteTxClosed) {
				t.Fatalf("Clear: %v", err)
			}
			if err := tx.Merge("a", nil); !errors.Is(err, ErrWriteTxClosed) {
				t.Fatalf("Merge: %v", err)
			}
			if _, _, err := tx.Find(GTE, "a"); !errors.Is(err, ErrWriteTxClosed) {
				t.Fatalf("Find: %v", err)
			}
			if _, _, err, _ := tx.FindIt(GTE, "a"); !errors.Is(err, ErrWriteTxClosed) {
				t.Fatalf("FindIt: %v", err)
			}
			if _, _, _, err := tx.FetchLarge(&KV{}); !errors.Is(err, ErrWriteTxClosed) {
				t.Fatalf("FetchLarge: %v", err)
			}
			// Methods without one panic with it.
			cb := func(string, []byte, uint64, HLC) bool { return true }
			for name, f := range map[string]func(){
				"NewIter":           func() { tx.NewIter() },
				"LenApprox":         func() { tx.LenApprox() },
				"LenExact":          func() { tx.LenExact() },
				"LenApproxBigSmall": func() { tx.LenApproxBigSmall() },
				"LenBigSmallExact":  func() { tx.LenBigSmallExact() },
				"Ascend":            func() { tx.Ascend("", cb) },
				"Descend":           func() { tx.Descend("", cb) },
				"AscendRange":       func() { tx.AscendRange("", "", cb) },
				"DescendRange":      func() { tx.DescendRange("", "", cb) },
			} {
				func() {
					defer func() {
						r := recover()
						if e, ok := r.(error); !ok || !errors.Is(e, ErrWriteTxClosed) {
							t.Fatalf("%s: recovered %v, want ErrWriteTxClosed", name, r)
						}
					}()
					f()
				}()
			}
			// The lock was released: other writers proceed.
			if _, err := db.sess().Put("z", []byte("z"), 0); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestUpdateCommitOrRollbackInside: fn may end the transaction itself;
// Update then leaves the outcome alone, and returns fn's error.
func TestUpdateCommitOrRollbackInside(t *testing.T) {
	db := openTestDB(t, nil)
	myErr := errors.New("mine")
	err := db.sess().Update(func(tx *WriteTx) error {
		if _, err := tx.Put("a", []byte("1"), 0); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		return myErr // the commit stands
	})
	if err != myErr {
		t.Fatalf("Update: %v", err)
	}
	if _, found, _, _, _ := db.sess().Get("a"); !found {
		t.Fatal("committed a was rolled back")
	}
	err = db.sess().Update(func(tx *WriteTx) error {
		if _, err := tx.Put("b", []byte("1"), 0); err != nil {
			return err
		}
		return tx.Rollback() // nil: Update does not commit
	})
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if _, found, _, _, _ := db.sess().Get("b"); found {
		t.Fatal("rolled back b was committed")
	}
}

// ====================== Update rolls back on panics ======================

func TestUpdateRollbackOnIterIOErrPanic(t *testing.T) {
	db := openTestDB(t, nil)
	apiPopulate(t, db, 20, true)
	before := apiState(t, db)
	ioErr := errors.New("simulated I/O error")
	err := db.sess().Update(func(tx *WriteTx) error {
		if _, err := tx.Put("k001", []byte("doomed"), 1); err != nil {
			return err
		}
		if _, _, err := tx.DeleteRange(true, "k005", "k010", true, true); err != nil {
			return err
		}
		iterIOPanic(ioErr)
		return nil
	})
	if !errors.Is(err, ioErr) {
		t.Fatalf("Update returned %v, want %v", err, ioErr)
	}
	apiSameState(t, "after iterIOErr panic", apiState(t, db), before)
}

func TestUpdateRollbackOnOtherPanic(t *testing.T) {
	db := openTestDB(t, nil)
	apiPopulate(t, db, 20, false)
	before := apiState(t, db)
	func() {
		defer func() {
			if r := recover(); r != "boom" {
				t.Fatalf("recovered %v, want boom", r)
			}
		}()
		db.sess().Update(func(tx *WriteTx) error {
			if _, err := tx.Put("k001", []byte("doomed"), 1); err != nil {
				return err
			}
			panic("boom")
		})
	}()
	// Rolled back, and the lock released.
	apiSameState(t, "after panic", apiState(t, db), before)
	if _, err := db.sess().Put("k002", []byte("ok"), 0); err != nil {
		t.Fatal(err)
	}
}

// ====================== HLCs ======================

// TestHLCsReturned checks that every read returns the HLC that Put
// returned for the key's version, from the memtable and the FlexSpace.
func TestHLCsReturned(t *testing.T) {
	for _, synced := range []bool{false, true} {
		t.Run(fmt.Sprintf("synced=%v", synced), func(t *testing.T) {
			db := openTestDB(t, nil)
			s := db.sess()
			want := make(map[string]apiVer)
			var last HLC
			for i := 0; i < 30; i++ {
				k := fmt.Sprintf("h%02d", i)
				h, err := s.Put(k, []byte("v"+k), uint64(100+i))
				if err != nil {
					t.Fatal(err)
				}
				if h <= last {
					t.Fatalf("Put HLC %v not above the previous %v", h, last)
				}
				last = h
				want[k] = apiVer{"v" + k, uint64(100 + i), h}
			}
			// Inside a WriteTx, too.
			err := s.Update(func(tx *WriteTx) error {
				h, err := tx.Put("h05", []byte("tx"), 5)
				if err != nil {
					return err
				}
				if h <= last {
					t.Fatalf("WriteTx.Put HLC %v not above %v", h, last)
				}
				want["h05"] = apiVer{"tx", 5, h}
				_, _, vtyp, gh, err := tx.Get("h05")
				if err != nil || gh != h || vtyp != 5 {
					t.Fatalf("WriteTx.Get: hlc %v vtyp %d err %v, want %v", gh, vtyp, err, h)
				}
				kvc, err := tx.GetKV("h05")
				if err != nil || kvc == nil {
					t.Fatalf("GetKV: %v", err)
				}
				defer kvc.Close()
				_, fvtyp, fh, err := tx.FetchLarge(&kvc.KV)
				if err != nil || fh != h || fvtyp != 5 {
					t.Fatalf("WriteTx.FetchLarge: hlc %v vtyp %d err %v", fh, fvtyp, err)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if synced {
				if err := s.Sync(); err != nil {
					t.Fatal(err)
				}
			}
			apiSameState(t, "HLCs", apiState(t, db), want)

			for k, w := range want {
				val, found, vtyp, h, err := s.Get(k)
				if err != nil || !found || string(val) != w.val || vtyp != w.vtyp || h != w.hlc {
					t.Fatalf("Get %q: (%q,%v,%d,%v,%v) want %+v", k, val, found, vtyp, h, err, w)
				}
				kvc, err := s.GetKV(k)
				if err != nil || kvc == nil {
					t.Fatalf("GetKV %q: %v", k, err)
				}
				fv, fvtyp, fh, err := s.FetchLarge(&kvc.KV)
				if err != nil || string(fv) != w.val || fvtyp != w.vtyp || fh != w.hlc {
					t.Fatalf("FetchLarge %q: (%q,%d,%v,%v) want %+v", k, fv, fvtyp, fh, err, w)
				}
				kvc.Close()
			}
			if _, found, _, h, _ := s.Get("absent"); found || h != 0 {
				t.Fatalf("Get absent: found=%v hlc=%v", found, h)
			}

			err = s.View(func(ro *ReadOnlyTx) error {
				check := func(how string, key string, value []byte, vtyp uint64, hlc HLC) {
					w := want[key]
					if string(value) != w.val || vtyp != w.vtyp || hlc != w.hlc {
						t.Fatalf("%s %q: (%q,%d,%v) want %+v", how, key, value, vtyp, hlc, w)
					}
				}
				n := 0
				ro.Descend("", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
					check("Descend", key, value, vtyp, hlc)
					n++
					return true
				})
				ro.AscendRange("h10", "h20", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
					check("AscendRange", key, value, vtyp, hlc)
					n++
					return true
				})
				ro.DescendRange("h20", "h10", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
					check("DescendRange", key, value, vtyp, hlc)
					n++
					return true
				})
				if n != 30+10+10 {
					t.Fatalf("callbacks saw %d keys", n)
				}
				it := ro.NewIter()
				var buf []byte
				for it.SeekFirst(); it.Valid(); it.Next() {
					v, vtyp, h, err := it.FetchV()
					if err != nil {
						return err
					}
					check("FetchV", it.Key(), v, vtyp, h)
					if h != it.Hlc() {
						t.Fatalf("FetchV hlc %v != Hlc() %v", h, it.Hlc())
					}
					buf, vtyp, h, err = it.FetchVAppend(buf[:0])
					if err != nil {
						return err
					}
					check("FetchVAppend", it.Key(), buf, vtyp, h)
					pre := []byte("pre:")
					key, v2, vtyp, h, found, err := it.GetAnySizeAppend(pre)
					if err != nil || !found || !bytes.HasPrefix(v2, []byte("pre:")) {
						t.Fatalf("GetAnySizeAppend: %q %v %v", v2, found, err)
					}
					check("GetAnySizeAppend", key, v2[len("pre:"):], vtyp, h)
				}
				// At the end, nothing is returned and dst is unchanged.
				dst := []byte("keep")
				if v, _, h, err := it.FetchVAppend(dst); string(v) != "keep" || h != 0 || err != nil {
					t.Fatalf("FetchVAppend on invalid iter: %q %v %v", v, h, err)
				}
				if _, v, _, _, found, _ := it.GetAnySizeAppend(dst); found || string(v) != "keep" {
					t.Fatalf("GetAnySizeAppend on invalid iter: %q %v", v, found)
				}
				kvc, err := ro.GetKV("h07")
				if err != nil || kvc == nil {
					t.Fatalf("ro.GetKV: %v", err)
				}
				defer kvc.Close()
				_, _, fh, err := ro.FetchLarge(&kvc.KV)
				if err != nil || fh != want["h07"].hlc {
					t.Fatalf("ro.FetchLarge hlc %v err %v", fh, err)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

// ====================== Len ======================

func TestLenExactEqualsApprox(t *testing.T) {
	db := openTestDB(t, nil)
	s := db.sess()
	check := func(want int64) {
		t.Helper()
		if must(s.LenExact()) != want || s.LenApprox() != want {
			t.Fatalf("LenExact=%d LenApprox=%d want %d", must(s.LenExact()), s.LenApprox(), want)
		}
		b1, s1 := must2(s.LenBigSmallExact())
		b2, s2 := s.LenApproxBigSmall()
		if b1 != 0 || b2 != 0 || s1 != want || s2 != want {
			t.Fatalf("BigSmall exact (%d,%d) approx (%d,%d) want (0,%d)", b1, s1, b2, s2, want)
		}
	}
	check(0)
	apiPopulate(t, db, 25, false)
	check(25)
	if err := s.Delete("k003"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put("k004", []byte("over"), 0); err != nil {
		t.Fatal(err)
	}
	check(24)
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	check(24)
	err := s.Update(func(tx *WriteTx) error {
		if tx.LenExact() != 24 || tx.LenApprox() != 24 {
			t.Fatalf("tx Len %d %d", tx.LenExact(), tx.LenApprox())
		}
		if err := tx.Delete("k005"); err != nil {
			return err
		}
		b1, s1 := tx.LenBigSmallExact()
		b2, s2 := tx.LenApproxBigSmall()
		if tx.LenExact() != 23 || tx.LenApprox() != 23 || b1 != 0 || b2 != 0 || s1 != 23 || s2 != 23 {
			t.Fatalf("tx Len after delete %d %d (%d,%d) (%d,%d)", tx.LenExact(), tx.LenApprox(), b1, s1, b2, s2)
		}
		return errors.New("roll back")
	})
	if err == nil {
		t.Fatal("want the error")
	}
	check(24) // the rollback restored the count
	err = s.View(func(ro *ReadOnlyTx) error {
		b1, s1 := ro.LenBigSmallExact()
		b2, s2 := ro.LenApproxBigSmall()
		if ro.LenExact() != 24 || ro.LenApprox() != 24 || b1 != 0 || b2 != 0 || s1 != 24 || s2 != 24 {
			t.Fatalf("ro Len %d %d (%d,%d) (%d,%d)", ro.LenExact(), ro.LenApprox(), b1, s1, b2, s2)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// ====================== Batch ======================

func TestBatchSetBytesViewOwned(t *testing.T) {
	db := openTestDB(t, nil)
	s := db.sess()
	b := s.NewBatch()
	key := []byte("bytes-key")
	val := []byte("bytes-val")
	if err := b.SetBytes(key, val, 1); err != nil {
		t.Fatal(err)
	}
	vkey := []byte("view-key")
	vval := []byte(strings.Repeat("V", 200)) // large in yogadb terms
	if err := b.SetBytesView(vkey, vval, 2); err != nil {
		t.Fatal(err)
	}
	owned := []byte("owned-val")
	if err := b.SetOwned("owned-key", owned, 3); err != nil {
		t.Fatal(err)
	}
	if err := b.Set("plain-key", []byte("plain"), 4); err != nil {
		t.Fatal(err)
	}
	// SetBytes copies key and value at once: the caller may reuse them.
	copy(key, "XXXXXXXXX")
	copy(val, "YYYYYYYYY")
	if _, err := b.Commit(false); err != nil {
		t.Fatal(err)
	}
	// SetBytesView's value may be reused once Commit has returned.
	copy(vkey, "ZZZZZZZZ")
	for i := range vval {
		vval[i] = 'Q'
	}
	want := map[string]struct {
		val  string
		vtyp uint64
	}{
		"bytes-key": {"bytes-val", 1},
		"view-key":  {strings.Repeat("V", 200), 2},
		"owned-key": {"owned-val", 3},
		"plain-key": {"plain", 4},
	}
	for k, w := range want {
		v, found, vtyp, h, err := s.Get(k)
		if err != nil || !found || string(v) != w.val || vtyp != w.vtyp || h == 0 {
			t.Fatalf("Get %q: (%q,%v,%d,%v,%v) want %+v", k, v, found, vtyp, h, err, w)
		}
	}
	if must(s.LenExact()) != 4 {
		t.Fatalf("LenExact %d", must(s.LenExact()))
	}

	// Errors: empty and oversize keys are reported, and the batch's
	// Commit fails with the first.
	b2 := s.NewBatch()
	if err := b2.SetBytes(nil, []byte("x"), 0); !errors.Is(err, ErrKeyEmpty) {
		t.Fatalf("SetBytes empty key: %v", err)
	}
	if err := b2.SetBytesView(make([]byte, MaxKeySize+1), []byte("x"), 0); err == nil {
		t.Fatal("SetBytesView oversize key: no error")
	}
	if err := b2.SetOwned("", []byte("x"), 0); !errors.Is(err, ErrKeyEmpty) {
		t.Fatalf("SetOwned empty key: %v", err)
	}
	if _, err := b2.Commit(false); !errors.Is(err, ErrKeyEmpty) {
		t.Fatalf("Commit: %v", err)
	}
}

// ====================== BeginUpdate, AllowReads, DeleteRange bounds ======================

func TestBeginUpdateReturnsNilError(t *testing.T) {
	db := openTestDB(t, nil)
	tx, err := db.sess().BeginUpdate()
	if err != nil || tx == nil {
		t.Fatalf("BeginUpdate: %v %v", tx, err)
	}
	defer tx.Rollback() // a no-op after Commit
	if _, err := tx.Put("a", []byte("b"), 0); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestAllowReadsRequired(t *testing.T) {
	db, err := OpenFlexDB("", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s := db.sess()
	// Batches load before AllowReads.
	b := s.NewBatch()
	if err := b.Set("a", []byte("1"), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Commit(false); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	for name, f := range map[string]func(){
		"Get":    func() { s.Get("a") },
		"Put":    func() { s.Put("a", nil, 0) },
		"Update": func() { s.Update(func(*WriteTx) error { return nil }) },
		"View":   func() { s.View(func(*ReadOnlyTx) error { return nil }) },
	} {
		func() {
			defer func() {
				if r := recover(); r == nil {
					t.Fatalf("%s before AllowReads did not panic", name)
				}
			}()
			f()
		}()
	}
	db.AllowReads()
	db.AllowReads() // idempotent
	if v, found, _, _, err := s.Get("a"); err != nil || !found || string(v) != "1" {
		t.Fatalf("Get after AllowReads: %q %v %v", v, found, err)
	}
}

// TestDeleteRangeOpenBounds: as in yogadb, an empty begKey or endKey
// is an open bound.
func TestDeleteRangeOpenBounds(t *testing.T) {
	for _, synced := range []bool{false, true} {
		db := openTestDB(t, nil)
		apiPopulate(t, db, 20, synced)
		s := db.sess()
		n, allGone, err := s.DeleteRange(true, "", "k005", false, false)
		if err != nil || allGone || n != 5 {
			t.Fatalf("open beg: n=%d allGone=%v err=%v", n, allGone, err)
		}
		n, allGone, err = s.DeleteRange(true, "k015", "", false, true)
		if err != nil || allGone || n != 4 {
			t.Fatalf("open end: n=%d allGone=%v err=%v", n, allGone, err)
		}
		m := apiState(t, db)
		if len(m) != 11 {
			t.Fatalf("%d keys left, want k005..k015", len(m))
		}
		for i := 5; i <= 15; i++ {
			if _, ok := m[fmt.Sprintf("k%03d", i)]; !ok {
				t.Fatalf("k%03d gone", i)
			}
		}
		if _, _, err := s.DeleteRange(true, "z", "a", true, true); err == nil {
			t.Fatal("begKey > endKey: no error")
		}
		_, allGone, err = s.DeleteRange(true, "", "", true, true)
		if err != nil || !allGone || must(s.LenExact()) != 0 {
			t.Fatalf("all: allGone=%v err=%v len=%d", allGone, err, must(s.LenExact()))
		}
	}
}

// TestWriteTxDeleteAllIsBaseline: as in yogadb, a delete-all inside a
// WriteTx (Clear(true), or a DeleteRange covering every key) is not rolled
// back. It becomes the rollback baseline: writes before it are gone with
// it, and Rollback discards only the writes after it, which Commit keeps.
func TestWriteTxDeleteAllIsBaseline(t *testing.T) {
	wipes := map[string]func(t *testing.T, tx *WriteTx){
		"Clear(true)": func(t *testing.T, tx *WriteTx) {
			allGone, err := tx.Clear(true)
			if err != nil || !allGone {
				t.Fatalf("Clear(true): allGone=%v err=%v", allGone, err)
			}
		},
		"DeleteRange all": func(t *testing.T, tx *WriteTx) {
			_, allGone, err := tx.DeleteRange(true, "", "", false, false)
			if err != nil || !allGone {
				t.Fatalf("DeleteRange: allGone=%v err=%v", allGone, err)
			}
		},
	}
	for name, wipe := range wipes {
		for _, commit := range []bool{false, true} {
			for _, synced := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/commit=%v/synced=%v", name, commit, synced), func(t *testing.T) {
					db := openTestDB(t, nil)
					apiPopulate(t, db, 40, synced)
					tx, err := db.sess().BeginUpdate()
					if err != nil {
						t.Fatal(err)
					}
					if _, err := tx.Put("before", []byte("x"), 1); err != nil {
						t.Fatal(err)
					}
					wipe(t, tx)
					if _, err := tx.Put("after", []byte("y"), 2); err != nil {
						t.Fatal(err)
					}
					if commit {
						err = tx.Commit()
					} else {
						err = tx.Rollback()
					}
					if err != nil {
						t.Fatal(err)
					}
					n := must(db.sess().LenExact())
					_, after, _, _, _ := db.sess().Get("after")
					_, before, _, _, _ := db.sess().Get("before")
					_, k001, _, _, _ := db.sess().Get("k001")
					if before || k001 {
						t.Fatalf("the wipe was rolled back: before=%v k001=%v", before, k001)
					}
					if commit && (!after || n != 1) {
						t.Fatalf("after Commit: after=%v LenExact=%d, want true, 1", after, n)
					}
					if !commit && (after || n != 0) {
						t.Fatalf("after Rollback: after=%v LenExact=%d, want false, 0", after, n)
					}
					apiCheckIntegrity(t, db)
					// The state still takes writes, and syncs.
					if _, err := db.sess().Put("k001", []byte("later"), 1); err != nil {
						t.Fatal(err)
					}
					if err := db.sess().Sync(); err != nil {
						t.Fatal(err)
					}
				})
			}
		}
	}
}
