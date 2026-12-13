package yogadb

import (
	"fmt"
	"math/rand"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestGetFastReadAfterReturn: Gets, most of them with no read stripe
// (getFast), while a writer overwrites keys, syncs (rotations, flushes
// that split intervals, drops of the frozen memtable) and maintenance
// takes the database to itself. A Get returns at least the value of the
// last Put of its key that returned before the Get began.
func TestGetFastReadAfterReturn(t *testing.T) {
	db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true})
	panicOn(err)
	defer db.Close()
	db.AllowReads()
	const n = 2000
	key := func(i int) string { return fmt.Sprintf("key%05d", i) }
	var ret [n]atomic.Int64
	for i := 0; i < n; i++ {
		_, err := db.Put(key(i), []byte("1"), 0)
		panicOn(err)
		ret[i].Store(1)
	}
	panicOn(db.Sync())

	var stop atomic.Bool
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	var gets, fast atomic.Int64
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func(r int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(r)))
			for !stop.Load() {
				i := rng.Intn(n)
				lo := ret[i].Load()
				v, ok, _, _, err, done := db.getFast(key(i))
				if done {
					fast.Add(1)
				} else {
					v, ok, _, _, err = db.Get(key(i))
				}
				if err != nil || !ok {
					errs <- fmt.Errorf("Get(%s): ok %v err %v", key(i), ok, err)
					return
				}
				got, _ := strconv.ParseInt(string(v[:len(v)-len(pad(v))]), 10, 64)
				if got < lo {
					errs <- fmt.Errorf("Get(%s) = %d after a Put of %d returned", key(i), got, lo)
					return
				}
				gets.Add(1)
			}
		}(r)
	}
	wg.Add(1)
	go func() { // maintenance now and then
		defer wg.Done()
		for !stop.Load() {
			time.Sleep(2 * time.Millisecond)
			db.lockMaint()
			db.topMutRW.Unlock()
		}
	}()
	rng := rand.New(rand.NewSource(77))
	big := string(make([]byte, 100))
	for round := 0; round < 200; round++ {
		for j := 0; j < 2000; j++ {
			i := rng.Intn(n)
			v := ret[i].Load() + 1
			val := strconv.FormatInt(v, 10)
			if j%3 == 0 {
				val += big // longer rows: intervals split
			}
			_, err := db.Put(key(i), []byte(val), 0)
			panicOn(err)
			ret[i].Store(v)
		}
		if round%4 == 3 {
			panicOn(db.Sync())
		}
	}
	stop.Store(true)
	wg.Wait()
	select {
	case err := <-errs:
		t.Fatal(err)
	default:
	}
	t.Logf("%d Gets, %d with no stripe", gets.Load(), fast.Load())
	if fast.Load() < gets.Load()/2 {
		t.Fatalf("%d Gets, only %d with no stripe", gets.Load(), fast.Load())
	}
}

// pad returns the zero bytes that end v.
func pad(v []byte) []byte {
	i := len(v)
	for i > 0 && v[i-1] == 0 {
		i--
	}
	return v[i:]
}
