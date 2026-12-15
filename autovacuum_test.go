package yogadb

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestManualVacuumWithAutoVacuumOffDropsAllDeletedData(t *testing.T) {
	db, _ := openTestDB(t, &Config{
		AutoVacuumPct:          0,
		DisableBackgroundFlush: true,
	})

	const n = 300
	for i := 0; i < n; i++ {
		mustPut(t, db, fmt.Sprintf("drop-tomb-%04d", i), "small-inline-value")
	}
	if err := db.sess().Sync(); err != nil {
		t.Fatalf("initial Sync: %v", err)
	}
	for i := 0; i < n; i++ {
		mustDelete(t, db, fmt.Sprintf("drop-tomb-%04d", i))
	}
	if err := db.sess().Sync(); err != nil {
		t.Fatalf("delete Sync: %v", err)
	}

	before := must(db.sess().MetricsSinceOpen())
	stats, err := db.sess().VacuumKV()
	if err != nil {
		t.Fatalf("VacuumKV: %v", err)
	}
	after := must(db.sess().MetricsSinceOpen())
	t.Logf("before VacuumKV: liveKeys=%d kvLiveBytes=%d kvFootprint=%d", before.LiveKeyCount, before.KVBlocksTotalLiveBytes, before.KVBlocksOnDiskFootprintBytes)
	t.Logf("VacuumKV stats: %v", stats)
	t.Logf("after VacuumKV: liveKeys=%d kvLiveBytes=%d kvFootprint=%d", after.LiveKeyCount, after.KVBlocksTotalLiveBytes, after.KVBlocksOnDiskFootprintBytes)

	if after.LiveKeyCount != 0 {
		t.Fatalf("LiveKeyCount after deleting all keys = %d, want 0", after.LiveKeyCount)
	}
	if after.KVBlocksOnDiskFootprintBytes != 0 {
		t.Fatalf("VacuumKV preserved tombstone-only storage: KV footprint=%d, want 0", after.KVBlocksOnDiskFootprintBytes)
	}
	if stats.BytesReclaimed <= 0 {
		t.Fatalf("VacuumKV reclaimed %d bytes, want > 0", stats.BytesReclaimed)
	}
}

func TestAutoVacuumRunsAfterDeleteThreshold(t *testing.T) {
	db, _ := openTestDB(t, &Config{
		AutoVacuumPct:            0.05,
		AutoVacuumDeletedAboveKB: 1,
		DisableBackgroundFlush:   true,
	})

	const n = 400
	for i := 0; i < n; i++ {
		mustPut(t, db, fmt.Sprintf("auto-vac-%04d", i), "small-inline-value")
	}
	if err := db.sess().Sync(); err != nil {
		t.Fatalf("initial Sync: %v", err)
	}
	if err := db.sess().Update(func(tx *WriteTx) error {
		for i := 0; i < n; i++ {
			if err := tx.Delete(fmt.Sprintf("auto-vac-%04d", i)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("delete Update: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		m := must(db.sess().MetricsSinceOpen())
		if m.AutoVacuumRuns > 0 {
			if m.AutoVacuumLastErr != "" {
				t.Fatalf("AutoVacuumLastErr = %q", m.AutoVacuumLastErr)
			}
			if m.KVBlocksOnDiskFootprintBytes != 0 {
				t.Fatalf("AutoVacuum ran but KV footprint=%d, want 0", m.KVBlocksOnDiskFootprintBytes)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for AutoVacuum; metrics=%v", m)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestAutoVacuumDefaultDeletedThresholdSuppressesSmallDeletes(t *testing.T) {
	db, _ := openTestDB(t, &Config{
		AutoVacuumPct:          0.01,
		DisableBackgroundFlush: true,
	})

	const n = 200
	for i := 0; i < n; i++ {
		mustPut(t, db, fmt.Sprintf("auto-vac-small-%04d", i), "small-inline-value")
	}
	if err := db.sess().Sync(); err != nil {
		t.Fatalf("initial Sync: %v", err)
	}
	if err := db.sess().Update(func(tx *WriteTx) error {
		for i := 0; i < n; i++ {
			if err := tx.Delete(fmt.Sprintf("auto-vac-small-%04d", i)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("delete Update: %v", err)
	}

	time.Sleep(50 * time.Millisecond)
	m := must(db.sess().MetricsSinceOpen())
	if m.AutoVacuumRuns != 0 {
		t.Fatalf("AutoVacuumRuns=%d, want 0 for deletes below default 100MB threshold", m.AutoVacuumRuns)
	}
	if m.AutoVacuumDeletedBytes == 0 {
		t.Fatalf("AutoVacuumDeletedBytes=0, want tracked deleted bytes below threshold")
	}
}

func TestAutoVacuumReclaimsDeletedLargeValuesAndTombstones(t *testing.T) {
	db, _ := openTestDB(t, &Config{
		AutoVacuumPct:            0.05,
		AutoVacuumDeletedAboveKB: 1,
		DisableBackgroundFlush:   true,
	})

	const n = 80
	large := makeTestValue(bigLen(512))
	for i := 0; i < n; i++ {
		mustPut(t, db, fmt.Sprintf("auto-vlog-%04d", i), large)
	}
	if err := db.sess().Sync(); err != nil {
		t.Fatalf("initial Sync: %v", err)
	}
	beforeDelete := must(db.sess().MetricsSinceOpen())
	if beforeDelete.VlogOnDiskFootprintBytes == 0 {
		t.Fatal("expected non-empty VLOG before delete")
	}

	if err := db.sess().Update(func(tx *WriteTx) error {
		for i := 0; i < n; i++ {
			if err := tx.Delete(fmt.Sprintf("auto-vlog-%04d", i)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("delete Update: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		m := must(db.sess().MetricsSinceOpen())
		if m.AutoVacuumRuns > 0 {
			if m.AutoVacuumLastErr != "" {
				t.Fatalf("AutoVacuumLastErr = %q", m.AutoVacuumLastErr)
			}
			if m.KVBlocksOnDiskFootprintBytes != 0 {
				t.Fatalf("AutoVacuum preserved tombstone KV storage: KV footprint=%d, want 0", m.KVBlocksOnDiskFootprintBytes)
			}
			if m.VlogOnDiskFootprintBytes != 0 {
				t.Fatalf("AutoVacuum preserved deleted VLOG storage: VLOG footprint=%d, want 0", m.VlogOnDiskFootprintBytes)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for AutoVacuum; metrics=%v", m)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestAutoVacuumRunsAfterMergeDeleteThreshold(t *testing.T) {
	db, _ := openTestDB(t, &Config{
		AutoVacuumPct:            0.05,
		AutoVacuumDeletedAboveKB: 1,
		DisableBackgroundFlush:   true,
	})

	const n = 400
	for i := 0; i < n; i++ {
		mustPut(t, db, fmt.Sprintf("auto-merge-vac-%04d", i), "small-inline-value")
	}
	if err := db.sess().Sync(); err != nil {
		t.Fatalf("initial Sync: %v", err)
	}
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("auto-merge-vac-%04d", i)
		err := db.sess().Merge(key, func(old []byte, exists bool, oldVtyp uint64) (newValue []byte, doWrite bool, doDelete bool, newVtyp uint64) {
			if !exists {
				t.Fatalf("Merge(%q) saw exists=false", key)
			}
			return nil, false, true, 0
		})
		if err != nil {
			t.Fatalf("Merge delete %q: %v", key, err)
		}
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		m := must(db.sess().MetricsSinceOpen())
		if m.AutoVacuumRuns > 0 {
			if m.AutoVacuumLastErr != "" {
				t.Fatalf("AutoVacuumLastErr = %q", m.AutoVacuumLastErr)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for AutoVacuum after Merge deletes; metrics=%v", m)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestAutoVacuumHandoffBeatsQueuedWriters(t *testing.T) {
	db, _ := openTestDB(t, &Config{
		AutoVacuumPct:            0.05,
		AutoVacuumDeletedAboveKB: 1,
		DisableBackgroundFlush:   true,
	})

	const n = 500
	for i := 0; i < n; i++ {
		mustPut(t, db, fmt.Sprintf("handoff-victim-%04d", i), "small-inline-value")
	}
	if err := db.sess().Sync(); err != nil {
		t.Fatalf("initial Sync: %v", err)
	}

	var started int64
	var returnedBeforeVacuum int64
	const writers = 32
	release := make(chan struct{})
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(writers)
	for i := 0; i < writers; i++ {
		i := i
		go func() {
			defer wg.Done()
			<-release
			atomic.AddInt64(&started, 1)
			_, err := db.sess().Put(fmt.Sprintf("queued-writer-%04d", i), []byte("after-vacuum"), 0)
			if err != nil {
				t.Errorf("queued Put: %v", err)
				return
			}
			if atomic.LoadInt64(&db.autoVacuumRuns) == 0 {
				atomic.StoreInt64(&returnedBeforeVacuum, 1)
			}
		}()
	}

	tx, err := db.sess().BeginUpdate()
	if err != nil {
		t.Fatalf("BeginUpdate: %v", err)
	}
	close(release)
	deadline := time.Now().Add(2 * time.Second)
	for atomic.LoadInt64(&started) != writers {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for queued writers to block")
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(10 * time.Millisecond)
	for i := 0; i < n; i++ {
		if err := tx.Delete(fmt.Sprintf("handoff-victim-%04d", i)); err != nil {
			t.Fatalf("Delete: %v", err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for queued writers")
	}

	if atomic.LoadInt64(&returnedBeforeVacuum) != 0 {
		t.Fatal("queued writer returned before autovacuum ran; threshold crossing writer did not hand off topMutRW")
	}
	if atomic.LoadInt64(&db.autoVacuumRuns) == 0 {
		t.Fatal("autovacuum did not run")
	}
}

// TestAutoVacuumWritesDoNotStopReaders: with auto-vacuum on, a Put runs
// beside an open View and does not wait for it: the writes take the
// shared path, and only the vacuum itself, when the trigger fires, takes
// the database to itself.
func TestAutoVacuumWritesDoNotStopReaders(t *testing.T) {
	db, _ := openTestDB(t, &Config{AutoVacuumPct: 0.5})
	mustPut(t, db, "a", "1")
	ro := must(db.sess().BeginView())
	done := make(chan error, 1)
	go func() {
		_, err := db.sess().Put("b", []byte("2"), 0)
		if err == nil {
			err = db.sess().Delete("a")
		}
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		ro.Close()
		t.Fatal("a Put with auto-vacuum on waited for an open View")
	}
	if v, ok, _, _, _ := ro.Get("a"); !ok || string(v) != "1" {
		t.Fatalf("the View, older than the Delete, read a=%q %v", v, ok)
	}
	ro.Close()
	mustGet(t, db, "b", "2")
}

// The goroutine that checks the auto-vacuum trigger looks at db.closed
// with the writers stopped, lets them go, and then takes the exclusive
// lock. A Close that got the lock in between left it starting a vacuum on
// a closed database: "panic: stat .../FLEXSPACE.KV.SLOT_BLOCKS: file
// already closed" (seen once in a race run of
// TestAutoVacuumRunsAfterMergeDeleteThreshold, whose cleanup is the Close).
func TestAutoVacuumKickLosesToClose(t *testing.T) {
	reached := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	testHookAutoVacuumKicked = func() {
		first := false
		once.Do(func() { first = true })
		if first {
			close(reached)
			<-release
		}
	}
	defer func() { testHookAutoVacuumKicked = nil }()

	db, _ := openTestDB(t, &Config{
		AutoVacuumPct:            0.05,
		AutoVacuumDeletedAboveKB: 1,
		DisableBackgroundFlush:   true,
	})
	const n = 400
	for i := 0; i < n; i++ {
		mustPut(t, db, fmt.Sprintf("auto-kick-close-%04d", i), "small-inline-value")
	}
	if err := db.sess().Sync(); err != nil {
		t.Fatalf("initial Sync: %v", err)
	}
	hit := false
	for i := 0; i < n && !hit; i++ {
		key := fmt.Sprintf("auto-kick-close-%04d", i)
		err := db.sess().Merge(key, func(old []byte, exists bool, oldVtyp uint64) ([]byte, bool, bool, uint64) {
			return nil, false, true, 0
		})
		if err != nil {
			t.Fatalf("Merge delete %q: %v", key, err)
		}
		select {
		case <-reached:
			hit = true
		default:
		}
	}
	if !hit {
		select {
		case <-reached:
		case <-time.After(5 * time.Second):
			t.Fatalf("the trigger's check never found a vacuum due")
		}
	}
	if must(db.sess().MetricsSinceOpen()).AutoVacuumRuns != 0 {
		t.Fatalf("a vacuum ran already: the test does not have its Close ahead of one")
	}
	db.Close()
	close(release)
	deadline := time.Now().Add(5 * time.Second)
	for db.autoVacuumKick.Load() {
		if time.Now().After(deadline) {
			t.Fatalf("the trigger's goroutine did not finish")
		}
		time.Sleep(time.Millisecond)
	}
}
