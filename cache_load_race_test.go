package yogadb

import (
	"fmt"
	"sync"
	"testing"
)

// Readers that reach the same not-yet-cached interval at once each see
// all of its keys: an entry being loaded is never taken for a loaded,
// empty one (the lock-free path in flexCursorNextInterval must not see
// an entry before getEntry has marked it loading). Run with -race.
func TestIntervalCache_ConcurrentColdReadersSeeAllKeys(t *testing.T) {
	fs, dir := newTestFS(t)
	db := openTestDBAt(fs, t, dir, nil)
	const n = 20000
	for i := 0; i < n; i++ {
		mustPut(t, db, fmt.Sprintf("k%06d", i), "value")
	}
	if err := db.sess().Sync(); err != nil {
		t.Fatal(err)
	}
	db.Close()
	for round := 0; round < 12; round++ {
		db = openTestDBAt(fs, t, dir, &Config{CacheMB: 1}) // cold, and small: entries reload
		stop := make(chan struct{})
		var wwg sync.WaitGroup
		wwg.Add(1)
		go func() { // a writer elsewhere keeps the memtable busy
			defer wwg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				db.sess().Put(fmt.Sprintf("w%06d", i), []byte("x"), 0)
			}
		}()
		var wg sync.WaitGroup
		errs := make(chan string, 64)
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				for j := 0; j < 300; j++ {
					lo := (g*7919 + j*104729) % (n - 50)
					c := 0
					db.sess().View(func(tx *ReadOnlyTx) error {
						tx.AscendRange(fmt.Sprintf("k%06d", lo), fmt.Sprintf("k%06d", lo+50), func(string, []byte, uint64, HLC) bool {
							c++
							return true
						})
						return nil
					})
					if c != 50 {
						select {
						case errs <- fmt.Sprintf("round %d reader %d saw %d keys from k%06d, want 50", round, g, c, lo):
						default:
						}
						return
					}
				}
			}(g)
		}
		wg.Wait()
		close(stop)
		wwg.Wait()
		db.Close()
		select {
		case e := <-errs:
			t.Fatal(e)
		default:
		}
	}
}
