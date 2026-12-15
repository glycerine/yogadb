package yogadb

import (
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/glycerine/vfs"
)

type countingVLOGFileForTest struct {
	vfs.File
	reads, writes atomic.Int64
}

func (f *countingVLOGFileForTest) ReadAt(p []byte, off int64) (int, error) {
	f.reads.Add(1)
	return f.File.ReadAt(p, off)
}

func (f *countingVLOGFileForTest) WriteAt(p []byte, off int64) (int, error) {
	f.writes.Add(1)
	return f.File.WriteAt(p, off)
}

func openPutVLOGIOTestDB(t *testing.T) (*FlexDB, *countingVLOGFileForTest, vfs.FS, string) {
	fs, dir := newTestFS(t)
	db, err := OpenFlexDB(dir, &Config{FS: fs, OmitMemWalFsync: true, DisableBackgroundFlush: true})
	panicOn(err)
	db.AllowReads()
	cf := &countingVLOGFileForTest{File: db.vlog.fd}
	db.vlog.fd = cf
	return db, cf, fs, dir
}

func bigVal(key string, gen int) []byte {
	return []byte(fmt.Sprintf("%s|gen=%d|%0*d", key, gen, bigLen(200), gen))
}

// Audit finding: an online Put of a 256B value took 10-12us. Overwriting a
// key whose old version was flushed probed FlexSpace for the old VPtr, then
// read that VLOG entry's header (a random pread) for value dedup, then did
// a pwrite for the new entry, and finally probed FlexSpace a second time
// for the key counters. An overwrite with a new value must not read the
// VLOG at all, and Puts must not each cost a VLOG write syscall.
func TestPutLargeOverwriteOfFlushedKeyDoesNoVLOGReads(t *testing.T) {
	db, cf, _, _ := openPutVLOGIOTestDB(t)
	defer db.Close()
	const n = 2000
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("key%06d", i)
		mustPut(t, db, k, string(bigVal(k, 0)))
	}
	panicOn(db.sess().Sync()) // old versions now live in FlexSpace, not the memtable

	cf.reads.Store(0)
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("key%06d", i)
		mustPut(t, db, k, string(bigVal(k, 1)))
	}
	if r := cf.reads.Load(); r != 0 {
		t.Fatalf("%d overwrites of flushed keys did %d VLOG reads; want 0", n, r)
	}
	if got := must(db.sess().LenExact()); got != n {
		t.Fatalf("Len() = %d, want %d (key counters must still see the old versions)", got, n)
	}
	for i := 0; i < n; i += 37 {
		k := fmt.Sprintf("key%06d", i)
		mustGet(t, db, k, string(bigVal(k, 1)))
	}
}

func TestPutLargeValuesAreWriteBuffered(t *testing.T) {
	db, cf, _, _ := openPutVLOGIOTestDB(t)
	defer db.Close()
	const n = 1000
	cf.writes.Store(0)
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("key%06d", i)
		mustPut(t, db, k, string(bigVal(k, 0)))
		// Read-your-writes from the append buffer.
		if i%97 == 0 {
			mustGet(t, db, k, string(bigVal(k, 0)))
		}
	}
	if w := cf.writes.Load(); w > n/20 {
		t.Fatalf("%d large-value Puts did %d VLOG writes; want buffered (<= %d)", n, w, n/20)
	}
}

// The append buffer must reach the file before the memtable WAL (or a
// FlexSpace sync) persists anything referencing it.
func TestVLOGBufferFlushedBeforeWALAndSync(t *testing.T) {
	db, _, fs, dir := openPutVLOGIOTestDB(t)
	defer db.Close()
	vlogFileSize := func() int64 {
		fi, err := fs.Stat(dir + "/LARGE.VLOG")
		panicOn(err)
		return fi.Size()
	}
	for i := 0; i < 50; i++ {
		k := fmt.Sprintf("key%06d", i)
		mustPut(t, db, k, string(bigVal(k, 0)))
	}
	if vlogFileSize() == db.vlog.size() {
		t.Fatalf("expected buffered VLOG entries before WAL write-out")
	}
	panicOn(db.flushMemWal())
	if got, want := vlogFileSize(), db.vlog.size(); got != want {
		t.Fatalf("after WAL write-out VLOG file is %d bytes, want %d (buffer not flushed first)", got, want)
	}
	for i := 50; i < 100; i++ {
		k := fmt.Sprintf("key%06d", i)
		mustPut(t, db, k, string(bigVal(k, 0)))
	}
	db.ff.Sync()
	if got, want := vlogFileSize(), db.vlog.size(); got != want {
		t.Fatalf("after FlexSpace sync VLOG file is %d bytes, want %d (buffer not flushed first)", got, want)
	}
}
