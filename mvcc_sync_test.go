package yogadb

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// TestSyncDoesNotStopReaders: Sync flushes the memtable as the flusher
// does, with readers going on between its install chunks. Held there by a
// test hook, a Get and a View run; Sync then finishes, and every key is
// durable in FlexSpace (the memtable it started with is empty).
func TestSyncDoesNotStopReaders(t *testing.T) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	const n = 20_000
	b := db.NewBatch()
	for i := 0; i < n; i++ {
		panicOn(b.Set(fmt.Sprintf("k%06d", i), []byte("v"), 0))
	}
	_, err := b.Commit(false)
	panicOn(err)

	between, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	testHookBetweenChunks = func() {
		once.Do(func() {
			close(between)
			<-release
		})
	}
	defer func() { testHookBetweenChunks = nil }()

	synced := make(chan error, 1)
	go func() { synced <- db.Sync() }()
	select {
	case <-between:
	case err := <-synced:
		t.Fatalf("Sync (err %v) ended without pausing between install chunks: it did not flush as the flusher does", err)
	case <-time.After(10 * time.Second):
		t.Fatal("Sync never reached the hook")
	}

	read := make(chan error, 1)
	go func() {
		v, ok, _, _, err := db.Get("k012345")
		if err == nil && (!ok || string(v) != "v") {
			err = fmt.Errorf("a Get during Sync read %q %v", v, ok)
		}
		if err == nil {
			err = db.View(func(ro *ReadOnlyTx) error {
				cnt := 0
				ro.Ascend("", func(string, []byte, uint64, HLC) bool { cnt++; return true })
				if cnt != n {
					return fmt.Errorf("a View during Sync saw %d keys, want %d", cnt, n)
				}
				return nil
			})
		}
		read <- err
	}()
	select {
	case err := <-read:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(5 * time.Second):
		close(release)
		<-synced
		t.Fatal("a reader waited for Sync")
	}
	close(release)
	panicOn(<-synced)
	if db.frozen != nil {
		t.Fatal("Sync returned with a frozen memtable left")
	}
	mustGet(t, db, "k000000", "v")
	mustGet(t, db, "k019999", "v")
}
