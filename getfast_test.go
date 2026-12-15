package yogadb

import (
	"fmt"
	"math/rand"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cespare/xxhash/v2"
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
		_, err := db.sess().Put(key(i), []byte("1"), 0)
		panicOn(err)
		ret[i].Store(1)
	}
	panicOn(db.sess().Sync())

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
					v, ok, _, _, err = db.sess().Get(key(i))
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
			_, err := db.sess().Put(key(i), []byte(val), 0)
			panicOn(err)
			ret[i].Store(v)
		}
		if round%4 == 3 {
			panicOn(db.sess().Sync())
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

// TestViewGetNotBlockedByWriters: a View's Get of a key in a memtable, and
// of one in a cached interval, returns while a writer holds the key's
// memtable shard and the flusher holds every read stripe.
func TestViewGetNotBlockedByWriters(t *testing.T) {
	db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true, DisableBackgroundFlush: true})
	panicOn(err)
	defer db.Close()
	db.AllowReads()
	for i := 0; i < 2000; i++ {
		_, err := db.sess().Put(fmt.Sprintf("k%05d", i), []byte("v"), 0)
		panicOn(err)
	}
	panicOn(db.sess().Sync())
	_, err = db.sess().Put("m", []byte("mem"), 0)
	panicOn(err)
	L := &db.topMutRW
	// ro is read by another goroutine while this one holds the locks.
	panicOn(db.crossSess().View(func(ro *ReadOnlyTx) error {
		L.lockFlush()
		L.sweepR()
		ks := &db.mt.shards[memShardOf(xxhash.Sum64String("m"))].ks
		spinLock(&ks.mu)
		done := make(chan string, 2)
		go func() {
			for _, k := range []string{"m", "k00100"} {
				v, ok, _, _, err := ro.Get(k)
				panicOn(err)
				if !ok {
					v = []byte("missing")
				}
				done <- string(v)
			}
		}()
		var got []string
		for len(got) < 2 {
			select {
			case v := <-done:
				got = append(got, v)
			case <-time.After(3 * time.Second):
				ks.mu.Unlock()
				L.unsweepR()
				L.unlockFlush()
				t.Fatalf("a View's Get waited for a writer: got %q so far", got)
			}
		}
		ks.mu.Unlock()
		L.unsweepR()
		L.unlockFlush()
		if got[0] != "mem" || got[1] != "v" {
			t.Fatalf("got %q", got)
		}
		return nil
	}))
}

// TestFetchLargeNotBlockedByFlusher: FetchLarge of a value in the VLOG
// returns while the flusher holds every read stripe.
func TestFetchLargeNotBlockedByFlusher(t *testing.T) {
	db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true, DisableBackgroundFlush: true})
	panicOn(err)
	defer db.Close()
	db.AllowReads()
	big := make([]byte, 1000)
	for i := range big {
		big[i] = byte('a' + i%26)
	}
	_, err = db.sess().Put("big", big, 0)
	panicOn(err)
	panicOn(db.sess().Sync())
	kvc, _, err := db.sess().Find(Exact, "big")
	panicOn(err)
	if kvc == nil || !kvc.Large() {
		t.Fatalf("no large value")
	}
	defer kvc.Close()
	L := &db.topMutRW
	L.lockFlush()
	L.sweepR()
	done := make(chan []byte, 1)
	go func() {
		v, _, _, err := db.sess().FetchLarge(&kvc.KV)
		panicOn(err)
		done <- v
	}()
	var v []byte
	select {
	case v = <-done:
	case <-time.After(3 * time.Second):
	}
	L.unsweepR()
	L.unlockFlush()
	if v == nil {
		v = <-done
		t.Fatalf("FetchLarge waited for the flusher's sweep")
	}
	if string(v) != string(big) {
		t.Fatalf("FetchLarge: %d bytes, not the value", len(v))
	}
}

// TestOrderedFindNotBlockedByFlusher: an ordered Find (GTE, LT) returns
// while the flusher holds every read stripe, reading both the memtable
// and the lower layer.
func TestOrderedFindNotBlockedByFlusher(t *testing.T) {
	db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true, DisableBackgroundFlush: true})
	panicOn(err)
	defer db.Close()
	db.AllowReads()
	for i := 0; i < 2000; i++ {
		_, err := db.sess().Put(fmt.Sprintf("k%05d", i), []byte("v"), 0)
		panicOn(err)
	}
	panicOn(db.sess().Sync())
	_, err = db.sess().Put("k00100x", []byte("mem"), 0)
	panicOn(err)
	L := &db.topMutRW
	L.lockFlush()
	L.sweepR()
	type res struct{ k, v string }
	done := make(chan res, 3)
	go func() {
		for _, q := range []struct {
			smod SearchModifier
			key  string
		}{{GTE, "k00100w"}, {GT, "k00100x"}, {LT, "k00100y"}} {
			kvc, _, err := db.sess().Find(q.smod, q.key)
			panicOn(err)
			if kvc == nil {
				done <- res{"missing", ""}
				continue
			}
			done <- res{kvc.Key, string(kvc.Value)}
			kvc.Close()
		}
	}()
	var got []res
	for len(got) < 3 {
		select {
		case r := <-done:
			got = append(got, r)
		case <-time.After(3 * time.Second):
			L.unsweepR()
			L.unlockFlush()
			t.Fatalf("an ordered Find waited for the flusher: got %v so far", got)
		}
	}
	L.unsweepR()
	L.unlockFlush()
	want := []res{{"k00100x", "mem"}, {"k00101", "v"}, {"k00100x", "mem"}}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("Find %d: got %v, want %v", i, got[i], want[i])
		}
	}
}

// TestExactFindNotBlockedByFlusher: Find(Exact) and GetKV, of a key in
// the memtable, in the lower layer, missing, or with its value in the
// VLOG, return while the flusher holds every read stripe.
func TestExactFindNotBlockedByFlusher(t *testing.T) {
	db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true, DisableBackgroundFlush: true})
	panicOn(err)
	defer db.Close()
	db.AllowReads()
	for i := 0; i < 2000; i++ {
		_, err := db.sess().Put(fmt.Sprintf("k%05d", i), []byte("v"), 0)
		panicOn(err)
	}
	big := make([]byte, 1000)
	for i := range big {
		big[i] = byte('a' + i%26)
	}
	_, err = db.sess().Put("big", big, 0)
	panicOn(err)
	panicOn(db.sess().Sync())
	_, err = db.sess().Put("k00100x", []byte("mem"), 0)
	panicOn(err)
	// Warm: the lower-layer reads are cache hits.
	for _, k := range []string{"k00101", "big", "k00100y"} {
		kvc, _, err := db.sess().Find(Exact, k)
		panicOn(err)
		kvc.Close()
	}
	L := &db.topMutRW
	L.lockFlush()
	L.sweepR()
	keys := []string{"k00100x", "k00101", "k00100y", "big"}
	done := make(chan string, len(keys))
	go func() {
		for _, k := range keys {
			kvc, err := db.sess().GetKV(k)
			panicOn(err)
			if kvc == nil {
				done <- "missing"
				continue
			}
			done <- string(kvc.Value)
			kvc.Close()
		}
	}()
	var got []string
	for len(got) < len(keys) {
		select {
		case v := <-done:
			got = append(got, v)
		case <-time.After(3 * time.Second):
			L.unsweepR()
			L.unlockFlush()
			t.Fatalf("an exact Find waited for the flusher: got %d so far", len(got))
		}
	}
	L.unsweepR()
	L.unlockFlush()
	want := []string{"mem", "v", "missing", string(big)}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("Find(Exact, %q): got %d bytes %.10q, want %.10q", keys[i], len(got[i]), got[i], want[i])
		}
	}
}

// TestReadsTakeNoStripe: Gets, exact and ordered Finds, and a View's scan
// of cached intervals count no read falling back to a stripe.
func TestReadsTakeNoStripe(t *testing.T) {
	db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true, DisableBackgroundFlush: true})
	panicOn(err)
	defer db.Close()
	db.AllowReads()
	for i := 0; i < 2000; i++ {
		_, err := db.sess().Put(fmt.Sprintf("k%05d", i), []byte("v"), 0)
		panicOn(err)
	}
	panicOn(db.sess().Sync())
	_, err = db.sess().Put("k00100x", []byte("mem"), 0)
	panicOn(err)
	read := func() {
		for i := 0; i < 2000; i += 7 {
			_, _, _, _, err := db.sess().Get(fmt.Sprintf("k%05d", i))
			panicOn(err)
			kvc, _, err := db.sess().Find(Exact, fmt.Sprintf("k%05d", i))
			panicOn(err)
			kvc.Close()
			kvc, _, err = db.sess().Find(GT, fmt.Sprintf("k%05d", i))
			panicOn(err)
			kvc.Close()
		}
		panicOn(db.sess().View(func(ro *ReadOnlyTx) error {
			it := ro.NewIter()
			defer it.Close()
			n := 0
			for it.SeekFirst(); it.Valid(); it.Next() {
				n++
			}
			if n != 2001 {
				t.Fatalf("scan: %d rows", n)
			}
			return nil
		}))
	}
	read() // warm
	s0 := db.stripeReads.Load()
	read()
	if d := db.stripeReads.Load() - s0; d != 0 {
		t.Fatalf("%d reads took a stripe", d)
	}
}

// TestLargePutNotBlockedByFlusher: a Put of a value that goes to the
// VLOG returns while the flusher holds every read stripe.
func TestLargePutNotBlockedByFlusher(t *testing.T) {
	db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true, DisableBackgroundFlush: true})
	panicOn(err)
	defer db.Close()
	db.AllowReads()
	big := make([]byte, 1000)
	for i := range big {
		big[i] = byte('a' + i%26)
	}
	_, err = db.sess().Put("warm", big, 0)
	panicOn(err)
	L := &db.topMutRW
	L.lockFlush()
	L.sweepR()
	done := make(chan error, 1)
	go func() {
		_, err := db.sess().Put("big", big, 0)
		done <- err
	}()
	var ok bool
	select {
	case err := <-done:
		panicOn(err)
		ok = true
	case <-time.After(3 * time.Second):
	}
	L.unsweepR()
	L.unlockFlush()
	if !ok {
		panicOn(<-done)
		t.Fatalf("a large Put waited for the flusher's sweep")
	}
	v, found, _, _, err := db.sess().Get("big")
	panicOn(err)
	if !found || string(v) != string(big) {
		t.Fatalf("big: %d bytes, found %v", len(v), found)
	}
}

// TestMergeNotBlockedByFlusher: a Merge of a key in the lower layer, in
// the frozen memtable, and in none, returns while the flusher holds every
// read stripe, and sees the old value.
func TestMergeNotBlockedByFlusher(t *testing.T) {
	db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true, DisableBackgroundFlush: true})
	panicOn(err)
	defer db.Close()
	db.AllowReads()
	for i := 0; i < 2000; i++ {
		_, err := db.sess().Put(fmt.Sprintf("k%05d", i), []byte("1"), 0)
		panicOn(err)
	}
	panicOn(db.sess().Sync())
	for _, k := range []string{"k00100", "k00200"} { // warm their intervals
		_, _, _, _, err := db.sess().Get(k)
		panicOn(err)
	}
	L := &db.topMutRW
	L.lockFlush()
	L.sweepR()
	incr := func(old []byte, exists bool, _ uint64) ([]byte, bool, bool, uint64) {
		if !exists {
			return []byte("new"), true, false, 0
		}
		return append(append([]byte{}, old...), '+'), true, false, 0
	}
	done := make(chan error, 1)
	go func() {
		for _, k := range []string{"k00100", "k00200", "absent"} {
			if err := db.sess().Merge(k, incr); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	var ok bool
	select {
	case err := <-done:
		panicOn(err)
		ok = true
	case <-time.After(3 * time.Second):
	}
	L.unsweepR()
	L.unlockFlush()
	if !ok {
		panicOn(<-done)
		t.Fatalf("a Merge waited for the flusher's sweep")
	}
	for k, want := range map[string]string{"k00100": "1+", "k00200": "1+", "absent": "new"} {
		v, _, _, _, err := db.sess().Get(k)
		panicOn(err)
		if string(v) != want {
			t.Fatalf("%s: %q, want %q", k, v, want)
		}
	}
}
