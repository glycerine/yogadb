package yogadb

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
)

// TestVacuumVLOGDuringLargePuts: Puts and Merges of large values, whose
// VLOG fsync holds no lock (putValueAhead), run while VacuumVLOG rewrites
// the VLOG. Every key ends with the last value written to it.
func TestVacuumVLOGDuringLargePuts(t *testing.T) {
	db, _ := openTestDB(t, nil)
	big := func(k, i int) []byte {
		return bytes.Repeat([]byte(fmt.Sprintf("%03d.%05d|", k, i)), 20)
	}
	const writers, keys, rounds = 6, 40, 150
	var mu sync.Mutex
	last := map[string][]byte{}
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < rounds; i++ {
				k := (w*keys/writers + i) % keys
				key := fmt.Sprintf("k%03d", k)
				v := big(k, w*rounds+i)
				mu.Lock() // one writer of a key at a time, so last is the answer
				if i%3 == 0 {
					panicOn(db.sess().Merge(key, func([]byte, bool, uint64) ([]byte, bool, bool, uint64) {
						return v, true, false, 0
					}))
				} else {
					_, err := db.sess().Put(key, v, 0)
					panicOn(err)
				}
				last[key] = v
				mu.Unlock()
				// Overwritten values are garbage for the vacuum to drop.
			}
		}(w)
	}
	stop := make(chan struct{})
	vacDone := make(chan int)
	go func() {
		n := 0
		for {
			select {
			case <-stop:
				vacDone <- n
				return
			default:
			}
			_, err := db.sess().VacuumVLOG()
			panicOn(err)
			n++
		}
	}()
	wg.Wait()
	close(stop)
	n := <-vacDone
	if n < 2 {
		t.Logf("only %d vacuums ran during the writes", n)
	}
	for key, want := range last {
		got, ok, _, _, err := db.sess().Get(key)
		if err != nil || !ok || !bytes.Equal(got, want) {
			t.Fatalf("%s: got %q ok=%v err=%v, want %q", key, got, ok, err, want)
		}
	}
	db.Close()
}

// TestVacuumVLOGBetweenValueAheadAndPut: a VLOG vacuum runs after a Put's
// value is in the VLOG and before the Put takes its write stripe. The
// vacuum cannot know the value is live, so the Put must append it again.
func TestVacuumVLOGBetweenValueAheadAndPut(t *testing.T) {
	db, _ := openTestDB(t, nil)
	v1 := bytes.Repeat([]byte("one|"), 50)
	v2 := bytes.Repeat([]byte("two|"), 50)
	_, err := db.sess().Put("k", v1, 0)
	panicOn(err)
	_, err = db.sess().Put("k", v2, 0) // v1 is now garbage
	panicOn(err)
	v3 := bytes.Repeat([]byte("three|"), 40)
	var once sync.Once
	testHookValueAhead = func() {
		once.Do(func() {
			_, err := db.sess().VacuumVLOG()
			panicOn(err)
		})
	}
	defer func() { testHookValueAhead = nil }()
	_, err = db.sess().Put("k", v3, 0)
	panicOn(err)
	got, ok, _, _, err := db.sess().Get("k")
	if err != nil || !ok || !bytes.Equal(got, v3) {
		t.Fatalf("after a vacuum between the value's append and the Put: got %q ok=%v err=%v, want %q", got, ok, err, v3)
	}
}
