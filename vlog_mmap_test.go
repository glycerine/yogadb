package yogadb

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/glycerine/vfs"
)

// vlogMapTestValue is a large (VLOG) value for key i.
func vlogMapTestValue(i, round int) []byte {
	return bytes.Repeat([]byte(fmt.Sprintf("value-%06d-round-%d|", i, round)), 20)
}

func vlogMapTestOpen(t *testing.T, dir string) *FlexDB {
	t.Helper()
	db, err := OpenFlexDB(dir, &Config{FS: vfs.Default, DisableBackgroundFlush: true})
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	db.AllowReads()
	return db
}

func vlogMapTestPut(t *testing.T, db *FlexDB, n, round int) {
	t.Helper()
	b := db.sess().NewBatch()
	for i := range n {
		panicOn(b.Set(fmt.Sprintf("k%06d", i), vlogMapTestValue(i, round), 0))
	}
	if _, err := b.Commit(true); err != nil {
		t.Fatal(err)
	}
}

// vlogMapTestCheck reads every value back, by Get and by a scan.
func vlogMapTestCheck(t *testing.T, db *FlexDB, n, round int) {
	t.Helper()
	for i := range n {
		v, found, _, _, err := db.sess().Get(fmt.Sprintf("k%06d", i))
		if err != nil || !found || !bytes.Equal(v, vlogMapTestValue(i, round)) {
			t.Fatalf("Get k%06d: found=%v err=%v, wrong value=%v", i, found, err, !bytes.Equal(v, vlogMapTestValue(i, round)))
		}
	}
	tx := must(db.sess().BeginView())
	defer tx.Close()
	it := tx.NewIter()
	defer it.Close()
	i := 0
	for it.SeekFirst(); it.Valid(); it.Next() {
		_, v, _, _, _, err := it.GetAnySize()
		if err != nil || !bytes.Equal(v, vlogMapTestValue(i, round)) {
			t.Fatalf("scan row %d (%s): err=%v, wrong value=%v", i, it.Key(), err, !bytes.Equal(v, vlogMapTestValue(i, round)))
		}
		i++
	}
	if i != n {
		t.Fatalf("scan saw %d rows, want %d", i, n)
	}
}

// On a real file (Linux, 64-bit), VLOG reads come from a memory mapping of
// the file, which grows with the file and follows it when VacuumVLOG
// replaces it. Every read still returns the value written.
func TestVLOG_ReadsServedFromMapping(t *testing.T) {
	if runtime.GOOS != "linux" || bitsPerWord != 64 {
		t.Skip("VLOG mapping is for 64-bit Linux")
	}
	defer func(old int64) { vlogMapMinReserve = old }(vlogMapMinReserve)
	vlogMapMinReserve = 64 << 10 // so that the writes below outgrow it

	dir := t.TempDir()
	db := vlogMapTestOpen(t, dir)
	defer db.Close()
	const n = 2000

	vlogMapTestPut(t, db, n, 1)
	panicOn(db.sess().Sync())
	vlogMapTestCheck(t, db, n, 1)
	if db.vlog.mapping.Load() == nil {
		t.Fatal("no VLOG read was served from a mapping")
	}
	first := db.vlog.mapping.Load()

	// Past the first mapping's end: it is replaced by a larger one.
	vlogMapTestPut(t, db, n, 2)
	panicOn(db.sess().Sync())
	vlogMapTestCheck(t, db, n, 2)
	if m := db.vlog.mapping.Load(); m == nil || m == first {
		t.Fatal("the mapping was not remapped to cover the grown file")
	}
	if first.refs.Load() != 0 {
		t.Fatalf("the replaced mapping still has %d references", first.refs.Load())
	}

	// VacuumVLOG replaces the file: reads must come from the new one.
	if _, err := db.sess().VacuumVLOG(); err != nil {
		t.Fatal(err)
	}
	if db.vlog.mapping.Load() != nil {
		t.Fatal("VacuumVLOG kept the old file's mapping")
	}
	vlogMapTestCheck(t, db, n, 2)
	if db.vlog.mapping.Load() == nil {
		t.Fatal("no VLOG read after VacuumVLOG was served from a mapping")
	}
}

// A read of mapped bytes that are no longer in the file (here truncated
// behind the database's back) is an error, not a crash.
func TestVLOG_MappedReadFaultIsError(t *testing.T) {
	if runtime.GOOS != "linux" || bitsPerWord != 64 {
		t.Skip("VLOG mapping is for 64-bit Linux")
	}
	dir := t.TempDir()
	db := vlogMapTestOpen(t, dir)
	defer db.Close()
	const n = 200
	vlogMapTestPut(t, db, n, 1)
	panicOn(db.sess().Sync())
	vlogMapTestCheck(t, db, n, 1)
	if db.vlog.mapping.Load() == nil {
		t.Fatal("no mapping after reads")
	}
	if err := os.Truncate(filepath.Join(dir, "LARGE.VLOG"), 0); err != nil {
		t.Fatal(err)
	}
	_, _, _, _, err := db.sess().Get(fmt.Sprintf("k%06d", n-1))
	if err == nil {
		t.Fatal("Get of a value truncated out of the VLOG: no error")
	}
}
