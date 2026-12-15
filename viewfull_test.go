package yogadb

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

// TestPutInsideViewFullMemtable: a Put or Batch commit inside a View that
// finds the active
// memtable full returns: past the target it writes anyway, and at the
// hard cap it fails with ErrMemoryFull. It used to wait for room, which
// waited for the View (MVCC.md, section 9). With no View open, room is
// made as before, and the writes after the View go through.
func TestPutInsideViewFullMemtable(t *testing.T) {
	for _, bg := range []bool{false, true} {
		t.Run(fmt.Sprintf("background flush %v", bg), func(t *testing.T) {
			db, _ := openTestDB(t, &Config{DisableBackgroundFlush: !bg})
			_, err := db.sess().Put("a", []byte("1"), 0)
			panicOn(err)
			put := func(k, v string) error {
				done := make(chan error, 1)
				go func() {
					_, err := db.sess().Put(k, []byte(v), 0)
					done <- err
				}()
				select {
				case err := <-done:
					return err
				case <-time.After(10 * time.Second):
					t.Fatalf("Put %s did not return in 10s", k)
					return nil
				}
			}
			commit := func(k, v string) error {
				done := make(chan error, 1)
				go func() {
					b := db.sess().NewBatch()
					defer b.Close()
					panicOn(b.Set(k, []byte(v), 0))
					_, err := b.Commit(false)
					done <- err
				}()
				select {
				case err := <-done:
					return err
				case <-time.After(10 * time.Second):
					t.Fatalf("Batch commit of %s did not return in 10s", k)
					return nil
				}
			}
			panicOn(db.sess().View(func(ro *ReadOnlyTx) error {
				db.mset.Load().mt.size.Store(memtableCap) // the active memtable, read with no lock
				if err := put("b", "2"); err != nil {
					t.Errorf("Put past the target in a View: %v, want nil", err)
				}
				db.mset.Load().mt.size.Store(memtableCap) // the active memtable, read with no lock
				if err := commit("f", "6"); err != nil {
					t.Errorf("Batch past the target in a View: %v, want nil", err)
				}
				// The background flusher, asked for room, may have rotated
				// to an empty memtable by now: then a write fits.
				hard := func(what string, err error) {
					if !errors.Is(err, ErrMemoryFull) && (!bg || err != nil) {
						t.Errorf("%s at the hard cap in a View: %v, want ErrMemoryFull", what, err)
					}
				}
				db.mset.Load().mt.size.Store(memtableHardCap) // the active memtable, read with no lock
				hard("Put", put("c", "3"))
				db.mset.Load().mt.size.Store(memtableHardCap) // the active memtable, read with no lock
				hard("Batch", commit("g", "7"))
				if v, ok, _, _, _ := ro.Get("b"); ok {
					t.Errorf("the View sees b=%q, Put after it began", v)
				}
				return nil
			}))
			// No View: room is made, and the Put goes through.
			if err := put("d", "4"); err != nil {
				t.Fatalf("Put after the View: %v", err)
			}
			for k, want := range map[string]string{"a": "1", "b": "2", "d": "4", "f": "6"} {
				v, ok, _, _, err := db.sess().Get(k)
				if err != nil || !ok || string(v) != want {
					t.Errorf("Get %s = %q %v %v, want %s", k, v, ok, err, want)
				}
			}
			for _, k := range []string{"c", "g"} {
				if _, ok, _, _, _ := db.sess().Get(k); ok && !bg {
					t.Errorf("%s, refused with ErrMemoryFull, is there", k)
				}
			}
		})
	}
}
