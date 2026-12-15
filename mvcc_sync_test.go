package yogadb

import (
	"bytes"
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
	b := db.sess().NewBatch()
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
	go func() { synced <- db.sess().Sync() }()
	select {
	case <-between:
	case err := <-synced:
		t.Fatalf("Sync (err %v) ended without pausing between install chunks: it did not flush as the flusher does", err)
	case <-time.After(10 * time.Second):
		t.Fatal("Sync never reached the hook")
	}

	read := make(chan error, 1)
	go func() {
		v, ok, _, _, err := db.sess().Get("k012345")
		if err == nil && (!ok || string(v) != "v") {
			err = fmt.Errorf("a Get during Sync read %q %v", v, ok)
		}
		if err == nil {
			err = db.sess().View(func(ro *ReadOnlyTx) error {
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

// TestFlushPageWritesDoNotStopReaders: the flusher writes the dirty
// interval pages with the readers going on (writeDirtyPagesInPlace). Held
// there by a test hook, a Get and a View run.
func TestFlushPageWritesDoNotStopReaders(t *testing.T) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	const n = 5_000
	put := func(v string) {
		b := db.sess().NewBatch()
		for i := 0; i < n; i++ {
			panicOn(b.Set(fmt.Sprintf("k%06d", i), []byte(v), 0))
		}
		_, err := b.Commit(false)
		panicOn(err)
	}
	put("v1")
	panicOn(db.sess().Sync())
	put("v2") // same size: the pages are written in place
	held, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	testHookPageWritten = func() {
		once.Do(func() {
			close(held)
			<-release
		})
	}
	defer func() { testHookPageWritten = nil }()
	synced := make(chan error, 1)
	go func() { synced <- db.sess().Sync() }()
	select {
	case <-held:
	case err := <-synced:
		t.Fatalf("Sync (err %v) wrote no page in place", err)
	}
	read := make(chan error, 1)
	go func() {
		v, ok, _, _, err := db.sess().Get("k000123")
		if err == nil && (!ok || string(v) != "v2") {
			err = fmt.Errorf("a Get during the page writes read %q %v", v, ok)
		}
		if err == nil {
			err = db.sess().View(func(ro *ReadOnlyTx) error {
				cnt := 0
				ro.Ascend("", func(_ string, v []byte, _ uint64, _ HLC) bool {
					if string(v) == "v2" {
						cnt++
					}
					return true
				})
				if cnt != n {
					return fmt.Errorf("a View during the page writes saw %d keys at v2, want %d", cnt, n)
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
		t.Error("a reader waited for the flusher's page writes")
	}
	close(release)
	panicOn(<-synced)
	mustGet(t, db, "k004999", "v2")
}

// TestFlushBlockWriteDoesNotStopReaders: a FlexSpace block that fills up
// during an install is written after the flusher lets the readers go
// (blockManager.pend). Held in that write by a test hook, Gets and a View
// run, and read intervals the flush has moved into the block being
// written: keys flushed before, whose intervals the new keys grow.
func TestFlushBlockWriteDoesNotStopReaders(t *testing.T) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	const n = 40_000 // twice over 4 MB of pages
	val := bytes.Repeat([]byte("v"), 60)
	key := func(i int) string { return fmt.Sprintf("k%06d", i) }
	put := func(odd int) {
		b := db.sess().NewBatch()
		for i := odd; i < 2*n; i += 2 {
			panicOn(b.Set(key(i), val, 0))
		}
		_, err := b.Commit(false)
		panicOn(err)
	}
	put(0)
	panicOn(db.sess().Sync())
	put(1)
	held, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	testHookPendingWrite = func() {
		once.Do(func() {
			close(held)
			<-release
		})
	}
	defer func() { testHookPendingWrite = nil }()
	synced := make(chan error, 1)
	go func() { synced <- db.sess().Sync() }()
	select {
	case <-held:
	case err := <-synced:
		t.Fatalf("Sync (err %v) left no block for the flusher to write", err)
	}
	// Drop the clean intervals from the cache, so the readers read them
	// from FlexSpace, some from the block still to be written.
	evictCleanIntervals(db)
	read := make(chan error, 1)
	go func() {
		var err error
		for i := 0; i < 2*n && err == nil; i += 2 {
			v, ok, _, _, gerr := db.sess().Get(key(i))
			if gerr == nil && (!ok || !bytes.Equal(v, val)) {
				gerr = fmt.Errorf("a Get of %q during the block write read %q %v", key(i), v, ok)
			}
			err = gerr
		}
		if err == nil {
			evictCleanIntervals(db)
			err = db.sess().View(func(ro *ReadOnlyTx) error {
				cnt := 0
				ro.Ascend("", func(_ string, v []byte, _ uint64, _ HLC) bool {
					if bytes.Equal(v, val) {
						cnt++
					}
					return true
				})
				if cnt != 2*n {
					return fmt.Errorf("a View during the block write saw %d keys, want %d", cnt, 2*n)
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
	case <-time.After(10 * time.Second):
		t.Error("a reader waited for the flusher's block write")
	}
	close(release)
	panicOn(<-synced)
	// The block is on disk: read it back from there.
	path, cfgFS := db.Path, db.cfg.FS
	db.Close()
	db2, err := OpenFlexDB(path, &Config{FS: cfgFS})
	panicOn(err)
	defer db2.Close()
	db2.AllowReads()
	for _, i := range []int{0, 1, n, n + 1, 2*n - 1} {
		mustGet(t, db2, key(i), string(val))
	}
}

// evictCleanIntervals drops every clean interval no one holds from the
// interval cache, as a reader that needs the room would.
func evictCleanIntervals(db *FlexDB) {
	for i := range db.cache.partitions {
		p := &db.cache.partitions[i]
		p.mu.Lock()
		keep := p.cap
		p.cap = 0
		for range intervalCacheEntryChance + 2 {
			p.calibrate()
		}
		p.cap = keep
		p.mu.Unlock()
	}
}

// TestFlushLogSyncDoesNotStopReaders: when an install fills FlexSpace's
// in-memory redo log, its sync (fsyncs, maybe a checkpoint) is put off
// until the flusher lets the readers go (FlexSpace.syncLogFull). Held at
// that sync by a test hook, Gets and a View run.
func TestFlushLogSyncDoesNotStopReaders(t *testing.T) {
	defer func(c uint32) { logMemCap = c }(logMemCap)
	logMemCap = 4 << 10 // fills in any chunk
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	const n = 20_000
	val := bytes.Repeat([]byte("w"), 40)
	key := func(i int) string { return fmt.Sprintf("k%06d", i) }
	put := func(odd int) {
		b := db.sess().NewBatch()
		for i := odd; i < 2*n; i += 2 {
			panicOn(b.Set(key(i), val, 0))
		}
		_, err := b.Commit(false)
		panicOn(err)
	}
	put(0)
	panicOn(db.sess().Sync())
	put(1)
	held, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	testHookDeferredSync = func() {
		once.Do(func() {
			close(held)
			<-release
		})
	}
	defer func() { testHookDeferredSync = nil }()
	synced := make(chan error, 1)
	go func() { synced <- db.sess().Sync() }()
	select {
	case <-held:
	case err := <-synced:
		t.Fatalf("Sync (err %v) put off no log sync", err)
	}
	read := make(chan error, 1)
	go func() {
		var err error
		for i := 0; i < 2*n && err == nil; i += 7 {
			v, ok, _, _, gerr := db.sess().Get(key(i))
			if gerr == nil && (!ok || !bytes.Equal(v, val)) {
				gerr = fmt.Errorf("a Get of %q during the log sync read %q %v", key(i), v, ok)
			}
			err = gerr
		}
		if err == nil {
			err = db.sess().View(func(ro *ReadOnlyTx) error {
				cnt := 0
				ro.Ascend("", func(string, []byte, uint64, HLC) bool {
					cnt++
					return true
				})
				if cnt != 2*n {
					return fmt.Errorf("a View during the log sync saw %d keys, want %d", cnt, 2*n)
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
	case <-time.After(10 * time.Second):
		t.Error("a reader waited for the flusher's log sync")
	}
	close(release)
	panicOn(<-synced)
	// Recover from the redo log: every key is there.
	path, cfgFS := db.Path, db.cfg.FS
	db.Close()
	db2, err := OpenFlexDB(path, &Config{FS: cfgFS})
	panicOn(err)
	defer db2.Close()
	db2.AllowReads()
	for i := 0; i < 2*n; i += 101 {
		mustGet(t, db2, key(i), string(val))
	}
}
