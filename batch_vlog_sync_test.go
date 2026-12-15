package yogadb

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/glycerine/vfs"
)

// vlogDurabilityFileForTest tracks how far the VLOG has been written and
// how far an fsync has made it durable. Its Sync is slow, as a real fsync
// of a batch's values is (1-2ms), so that anything that does not wait for
// it shows.
type vlogDurabilityFileForTest struct {
	vfs.File
	mu       sync.Mutex
	written  int64 // end of the bytes written
	durable  int64 // end of the bytes an fsync has completed for
	syncs    int
	syncWait time.Duration
}

func (f *vlogDurabilityFileForTest) WriteAt(p []byte, off int64) (int, error) {
	n, err := f.File.WriteAt(p, off)
	f.mu.Lock()
	f.written = max(f.written, off+int64(n))
	f.mu.Unlock()
	return n, err
}

func (f *vlogDurabilityFileForTest) sync(do func() error) error {
	f.mu.Lock()
	end := f.written
	f.mu.Unlock()
	time.Sleep(f.syncWait)
	err := do()
	f.mu.Lock()
	f.durable = max(f.durable, end)
	f.syncs++
	f.mu.Unlock()
	return err
}

func (f *vlogDurabilityFileForTest) Sync() error     { return f.sync(f.File.Sync) }
func (f *vlogDurabilityFileForTest) SyncData() error { return f.sync(f.File.SyncData) }

// walOrderFileForTest fails the test if WAL bytes are written while VLOG
// bytes written before them are not yet durable: a crash could then leave
// a WAL record whose values were never on disk.
type walOrderFileForTest struct {
	vfs.File
	t      *testing.T
	vlog   *vlogDurabilityFileForTest
	writes int
	bad    int
}

func (f *walOrderFileForTest) WriteAt(p []byte, off int64) (int, error) {
	f.vlog.mu.Lock()
	written, durable := f.vlog.written, f.vlog.durable
	f.vlog.mu.Unlock()
	f.writes++
	if durable < written {
		f.bad++
		f.t.Errorf("WAL write at %d while the VLOG is durable only to %d of %d bytes written", off, durable, written)
	}
	return f.File.WriteAt(p, off)
}

// TestBatchCommit_VLOGDurableBeforeWAL: a durable batch commit writes its
// large values to the VLOG and its records, which point at them, to the
// MEMWAL. Whatever else the commit does while the VLOG's fsync runs, no
// WAL bytes may reach the file before that fsync has finished, and the
// commit returns only after both.
func TestBatchCommit_VLOGDurableBeforeWAL(t *testing.T) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	vf := &vlogDurabilityFileForTest{File: db.vlog.fd, syncWait: 5 * time.Millisecond}
	db.vlog.fd = vf
	wf := &walOrderFileForTest{File: db.mt.memWalFD, t: t, vlog: vf}
	db.mt.memWalFD = wf
	defer func() { db.vlog.fd, db.mt.memWalFD = vf.File, wf.File }()

	rng := rand.New(rand.NewSource(3))
	k := 0
	for round := 0; round < 8; round++ {
		b := db.sess().NewBatch()
		for i := 0; i < 2000; i++ {
			panicOn(b.Set(fmt.Sprintf("k%08d", k), repeatTail64(rng, bigLen(256)), 0))
			k++
		}
		_, err := b.Commit(true)
		panicOn(err)
		vf.mu.Lock()
		written, durable := vf.written, vf.durable
		vf.mu.Unlock()
		if durable < written {
			t.Fatalf("round %d: Commit(true) returned with the VLOG durable only to %d of %d bytes", round, durable, written)
		}
	}
	if wf.writes == 0 || vf.syncs == 0 {
		t.Fatalf("test did not exercise the ordering: %d WAL writes, %d VLOG syncs", wf.writes, vf.syncs)
	}
	t.Logf("%d WAL writes, %d VLOG syncs, %d out of order", wf.writes, vf.syncs, wf.bad)
}
