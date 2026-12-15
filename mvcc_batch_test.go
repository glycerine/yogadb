package yogadb

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestBatchCommitDoesNotStopReaders: while a Batch commit is applying
// (held there by a test hook, after its keys are in the memtable), a Get
// returns, and returns the old values; a View opens and sees none of the
// batch; a Put waits for the batch. After the commit returns, every reader
// sees the whole batch (MVCC.md, section 4.2).
func TestBatchCommitDoesNotStopReaders(t *testing.T) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	const n = 100
	for i := 0; i < n; i++ {
		_, err := db.sess().Put(fmt.Sprintf("k%03d", i), []byte("old"), 0)
		panicOn(err)
	}
	applied, release := make(chan struct{}), make(chan struct{})
	testHookBatchApplied = func() {
		close(applied)
		<-release
	}
	defer func() { testHookBatchApplied = nil }()

	committed := make(chan error, 1)
	go func() {
		b := db.sess().NewBatch()
		for i := 0; i < n; i++ {
			panicOn(b.Set(fmt.Sprintf("k%03d", i), []byte("new"), 0))
		}
		panicOn(b.Set("zz", []byte("new"), 0))
		_, err := b.Commit(false)
		committed <- err
	}()
	select {
	case <-applied:
	case <-time.After(10 * time.Second):
		t.Fatal("the batch never reached its hook")
	}

	got := make(chan string, 1)
	go func() {
		v, _, _, _, err := db.sess().Get("k050")
		panicOn(err)
		got <- string(v)
	}()
	select {
	case v := <-got:
		if v != "old" {
			t.Errorf("a Get during the commit read %q, want old", v)
		}
	case <-time.After(2 * time.Second):
		close(release)
		<-committed
		t.Fatal("a Get waited for a Batch commit")
	}

	viewed := make(chan error, 1)
	go func() {
		viewed <- db.sess().View(func(ro *ReadOnlyTx) error {
			cnt := 0
			var bad error
			ro.Ascend("", func(k string, v []byte, _ uint64, _ HLC) bool {
				cnt++
				if string(v) != "old" {
					bad = fmt.Errorf("a View during the commit saw %s=%q", k, v)
				}
				return true
			})
			if bad == nil && cnt != n {
				bad = fmt.Errorf("a View during the commit saw %d keys, want %d", cnt, n)
			}
			return bad
		})
	}()
	select {
	case err := <-viewed:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(2 * time.Second):
		close(release)
		<-committed
		t.Fatal("a View waited for a Batch commit")
	}

	var put atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, err := db.sess().Put("p", []byte("x"), 0)
		panicOn(err)
		put.Store(true)
	}()
	time.Sleep(50 * time.Millisecond)
	if put.Load() {
		t.Error("a Put returned while a Batch commit held the writers")
	}
	close(release)
	panicOn(<-committed)
	wg.Wait()

	for _, k := range []string{"k000", "k050", "k099", "zz"} {
		v, ok, _, _, err := db.sess().Get(k)
		if err != nil || !ok || string(v) != "new" {
			t.Fatalf("after the commit, %s=%q %v %v, want new", k, v, ok, err)
		}
	}
}
