package yogadb

import (
	"testing"
	"time"
)

func graceTestOpen(t *testing.T) *FlexDB {
	t.Helper()
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	return db
}

// The flusher's grace period (MVCC.md 4.7, G2): a reader registered before
// a rotation may have a snapshot below the frozen memtable's versions, so
// the install waits for it to finish. Writers go on meanwhile.
func TestFlushWaitsForReaderFromBeforeRotation(t *testing.T) {
	db := graceTestOpen(t)
	_, err := db.sess().Put("a", []byte("1"), 0)
	panicOn(err)
	S, i, e := db.beginSnapshot()
	_, err = db.sess().Put("a", []byte("2"), 0)
	panicOn(err)

	flushed := make(chan error, 1)
	go func() { flushed <- db.doFlush() }()
	select {
	case err := <-flushed:
		t.Fatalf("the flush (err %v) did not wait for a reader registered before its rotation", err)
	case <-time.After(200 * time.Millisecond):
	}
	// The install has not begun: the lower layer still has nothing of "a"
	// above S. A Put returns meanwhile.
	putDone := make(chan struct{})
	go func() {
		_, err := db.sess().Put("b", []byte("1"), 0)
		panicOn(err)
		close(putDone)
	}()
	select {
	case <-putDone:
	case <-time.After(5 * time.Second):
		t.Fatal("a Put did not return while the flusher waited for a reader")
	}
	v, ok, _, h, err := db.getAtSnapshot(db.curMem(), "a", S)
	if err != nil || !ok || string(v) != "1" || h > S {
		t.Fatalf("reader at %v reads a=%q (hlc %v, found %v, err %v), want 1", S, v, h, ok, err)
	}
	db.endSnapshot(i, e)
	select {
	case err := <-flushed:
		panicOn(err)
	case <-time.After(5 * time.Second):
		t.Fatal("the flush did not finish after the reader left")
	}
	if db.frozen != nil {
		t.Fatal("frozen memtable not dropped")
	}
}

// A dropped memtable is reused for a later active one only once a grace
// period begun after its drop has ended (reuse_safe): a View that loaded
// it may still be reading it.
func TestDroppedMemtableNotReusedUnderReader(t *testing.T) {
	db := graceTestOpen(t)
	_, err := db.sess().Put("a", []byte("1"), 0)
	panicOn(err)
	panicOn(db.doFlush())
	fz := db.spare
	if fz == nil {
		t.Fatal("no spare after a flush")
	}

	// A reader from before the drop: register, then mark the drop.
	_, i, e := db.beginSnapshot()
	db.spare, db.spareDropE = fz, db.mvcc.epoch.Load()
	db.topMutRW.lockFlush()
	got := db.takeSpare()
	db.topMutRW.unlockFlush()
	if got != nil {
		t.Fatal("reused a dropped memtable while a reader from before its drop is registered")
	}
	db.endSnapshot(i, e)

	// Without one it is reused.
	db.spare, db.spareDropE = fz, db.mvcc.epoch.Load()
	db.topMutRW.lockFlush()
	got = db.takeSpare()
	db.topMutRW.unlockFlush()
	if got != fz {
		t.Fatal("a dropped memtable no reader can have was not reused")
	}
}

// Rotations reuse the dropped memtable when there are no readers.
func TestRotationReusesSpare(t *testing.T) {
	db := graceTestOpen(t)
	_, err := db.sess().Put("a", []byte("1"), 0)
	panicOn(err)
	panicOn(db.doFlush())
	fz := db.spare
	_, err = db.sess().Put("a", []byte("2"), 0)
	panicOn(err)
	panicOn(db.doFlush())
	if fz == nil || db.mt != fz {
		t.Fatal("the rotation did not reuse the spare memtable")
	}
	v, ok, _, _, err := db.sess().Get("a")
	if err != nil || !ok || string(v) != "2" {
		t.Fatalf("a=%q %v %v", v, ok, err)
	}
}
