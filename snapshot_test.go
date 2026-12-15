package yogadb

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/glycerine/vfs"
)

func snapRequire(t *testing.T, e error) {
	t.Helper()
	if e != nil {
		t.Fatal(e)
	}
}
func snapOpen(t *testing.T, fs vfs.FS, path string) *FlexDB {
	t.Helper()
	db, e := OpenFlexDB(path, &Config{FS: fs, DisableBackgroundFlush: true, CacheMB: 1})
	snapRequire(t, e)
	db.AllowReads()
	t.Cleanup(func() { db.Close() })
	return db
}
func snapPutTest(t *testing.T, db *FlexDB, k string, v []byte, typ uint64) HLC {
	t.Helper()
	h, e := db.sess().Put(k, v, typ)
	snapRequire(t, e)
	return h
}
func snapAssert(t *testing.T, db *FlexDB, k string, v []byte, typ uint64, h HLC) {
	t.Helper()
	a, ok, at, ah, e := db.sess().Get(k)
	snapRequire(t, e)
	if ok != (v != nil) || !bytes.Equal(a, v) || at != typ || ok && h != 0 && ah != h {
		t.Fatalf("Get(%q) = %q,%t,%d,%v; expected %q,%d,%v", k, a, ok, at, ah, v, typ, h)
	}
}
func snapCopyTest(t *testing.T, fs vfs.FS, s Snapshot, path string) {
	t.Helper()
	snapRequire(t, fs.MkdirAll(path, 0755))
	for _, f := range s.Files {
		if !filepath.IsAbs(f.AbsPath) {
			t.Fatal(f)
		}
		dst := fs.PathJoin(path, filepath.Base(f.AbsPath))
		snapRequire(t, copySnapshotFile(fs, f.AbsPath, dst))
		fi, e := fs.Stat(dst)
		snapRequire(t, e)
		if fi.Size() != f.Size {
			t.Fatal(f)
		}
	}
}
func TestSnapshotBackupHandoff(t *testing.T) {
	for _, mem := range []bool{false, true} {
		t.Run(fmt.Sprint("mem=", mem), func(t *testing.T) {
			var fs vfs.FS = vfs.Default
			dir := t.TempDir()
			if mem {
				fs = vfs.NewMem()
				dir = "/dbs"
			}
			src := snapOpen(t, fs, fs.PathJoin(dir, "source"))
			large := bytes.Repeat([]byte("xyz"), 500)
			base := snapPutTest(t, src, "base", large, 18)
			snapPutTest(t, src, "delete", []byte("old"), 0)
			src.snapshotSegmentSize = 233
			s, e := src.sess().BeginSnapshot()
			snapRequire(t, e)
			if len(s.Files) != 6 {
				t.Fatal(s)
			}
			if _, e = src.sess().BeginSnapshot(); !errors.Is(e, ErrSnapshotActive) {
				t.Fatal(e)
			}
			remotePath := fs.PathJoin(dir, "remote")
			snapCopyTest(t, fs, s, remotePath)
			remote := snapOpen(t, fs, remotePath)
			snapAssert(t, remote, "base", large, 18, base)
			remote.Close()
			remote = snapOpen(t, fs, remotePath)
			b := src.sess().NewBatch()
			snapRequire(t, b.Set("base", large, 19))
			snapRequire(t, b.Set("delta", large, 11))
			b.Delete("delete")
			inter, e := b.Commit(true)
			snapRequire(t, e)
			snapAssert(t, src, "base", large, 19, inter.Begin)
			snapAssert(t, src, "delta", large, 11, inter.Begin)
			snapAssert(t, src, "delete", nil, 0, 0)
			tx, e := src.sess().BeginUpdate()
			snapRequire(t, e)
			_, e = tx.Put("abort", large, 0)
			snapRequire(t, e)
			snapRequire(t, tx.Rollback())
			for _, f := range s.Files {
				h, e := fileDigest(fs, f.AbsPath)
				snapRequire(t, e)
				other, e := fileDigest(fs, fs.PathJoin(remotePath, filepath.Base(f.AbsPath)))
				snapRequire(t, e)
				if other != h {
					t.Fatal("modified frozen file", f.AbsPath)
				}
			}
			src.Close()
			src = snapOpen(t, fs, fs.PathJoin(dir, "source"))
			res, e := src.sess().BeginSnapshot()
			snapRequire(t, e)
			if res.ID != s.ID {
				t.Fatal("lost generation")
			}
			paths, e := src.sess().EndSnapshot()
			snapRequire(t, e)
			if len(paths) < 2 {
				t.Fatal(paths)
			}
			for _, p := range paths {
				if !filepath.IsAbs(p) {
					t.Fatal(p)
				}
			}
			again, e := src.sess().EndSnapshot()
			snapRequire(t, e)
			if len(again) != len(paths) {
				t.Fatal(again)
			}
			snapPutTest(t, src, "after", []byte("local"), 2)
			snapAssert(t, src, "delta", large, 11, inter.Begin)
			snapAssert(t, src, "abort", nil, 0, 0)
			transfer := make([]string, len(paths))
			for i, p := range paths {
				transfer[i] = fs.PathJoin(dir, fmt.Sprintf("received-%03d", len(paths)-i))
				snapRequire(t, fs.Rename(p, transfer[i]))
			}
			if e = remote.sess().InjestSnapshotWAL(transfer[:len(transfer)-1]); e == nil {
				t.Fatal("accepted missing segment")
			}
			snapAssert(t, remote, "delta", nil, 0, 0)
			bad := append([]string(nil), transfer...)
			bad[0], bad[1] = bad[1], bad[0]
			if e = remote.sess().InjestSnapshotWAL(bad); e == nil {
				t.Fatal("accepted wrong order")
			}
			snapRequire(t, remote.sess().InjestSnapshotWAL(transfer))
			snapAssert(t, remote, "delta", large, 11, inter.Begin)
			snapAssert(t, remote, "base", large, 19, inter.Begin)
			snapAssert(t, remote, "delete", nil, 0, 0)
			snapAssert(t, remote, "after", nil, 0, 0)
			snapAssert(t, remote, "abort", nil, 0, 0)
			snapPutTest(t, remote, "delta", []byte("later"), 3)
			snapRequire(t, remote.sess().InjestSnapshotWAL(transfer))
			for _, p := range transfer {
				snapRequire(t, fs.Remove(p))
			}
			remote.Close()
			remote = snapOpen(t, fs, remotePath)
			snapAssert(t, remote, "delta", []byte("later"), 3, 0)
			snapAssert(t, remote, "base", large, 19, inter.Begin)
			src.Close()
			src = snapOpen(t, fs, fs.PathJoin(dir, "source"))
			snapAssert(t, src, "after", []byte("local"), 2, 0)
			if _, e = src.sess().EndSnapshot(); !errors.Is(e, os.ErrNotExist) {
				t.Fatal(e)
			}
		})
	}
}

func TestSnapshotResetRangeAndMerge(t *testing.T) {
	fs := vfs.NewMem()
	src := snapOpen(t, fs, "src")
	dst := snapOpen(t, fs, "merged")
	large := bytes.Repeat([]byte("l"), bigLen(77))
	for _, k := range []string{"a", "b", "d", "e"} {
		snapPutTest(t, src, k, []byte(k), 1)
	}
	snapPutTest(t, src, "c", large, 3)
	snapPutTest(t, dst, "b", []byte("old"), 1)
	s, e := src.sess().BeginSnapshot()
	snapRequire(t, e)
	snapCopyTest(t, fs, s, "/recv")
	snapPutTest(t, src, "d", large, 7)
	n, all, e := src.sess().DeleteRange(false, "a", "e", false, false)
	snapRequire(t, e)
	if all || n != 1 {
		t.Fatalf("range %d %v", n, all)
	}
	ds, e := dst.sess().BeginSnapshot()
	snapRequire(t, e)
	snapCopyTest(t, fs, ds, "/merged-copy")
	_, e = dst.sess().MergeFrom(src)
	snapRequire(t, e)
	snapAssert(t, dst, "d", large, 7, 0)
	snapAssert(t, dst, "b", nil, 0, 0)
	pp, e := dst.sess().EndSnapshot()
	snapRequire(t, e)
	md := snapOpen(t, fs, "merged-copy")
	snapRequire(t, md.sess().InjestSnapshotWAL(pp))
	snapAssert(t, md, "d", large, 7, 0)
	if _, e = src.sess().VacuumKV(); !errors.Is(e, ErrSnapshotActive) {
		t.Fatal(e)
	}
	if _, e = src.sess().VacuumVLOG(); !errors.Is(e, ErrSnapshotActive) {
		t.Fatal(e)
	}
	if issues := must(src.sess().CheckIntegrity()); len(issues) > 0 {
		t.Fatal(issues)
	}
	lazy, _, e := src.sess().Find(Exact|LAZY_LARGE, "d")
	snapRequire(t, e)
	if lazy == nil {
		t.Fatal("missing lazy result")
	}
	tx, e := src.sess().BeginUpdate()
	snapRequire(t, e)
	_, e = tx.Put("private", []byte("hidden"), 4)
	snapRequire(t, e)
	all, e = tx.Clear(true)
	snapRequire(t, e)
	if !all {
		t.Fatal("clear")
	}
	_, e = tx.Put("abort", large, 7)
	snapRequire(t, e)
	snapRequire(t, tx.Rollback())
	snapAssert(t, src, "a", nil, 0, 0)
	snapAssert(t, src, "abort", nil, 0, 0)
	if issues := must(src.sess().CheckIntegrity()); len(issues) > 0 {
		t.Fatal(issues)
	}
	final := snapPutTest(t, src, "z", large, 12)
	p, e := src.sess().EndSnapshot()
	snapRequire(t, e)
	snapRequire(t, lazy.Fetch())
	if !bytes.Equal(lazy.Value, large) || lazy.Vtyp != 7 {
		t.Fatal("lost lazy reference across reset and End")
	}
	lazy.Close()
	recv := snapOpen(t, fs, "recv")
	snapRequire(t, recv.sess().InjestSnapshotWAL(p))
	snapAssert(t, recv, "z", large, 12, final)
	snapAssert(t, recv, "a", nil, 0, 0)
	if must(recv.sess().LenExact()) != 1 {
		t.Fatal(must(recv.sess().LenExact()))
	}
}

func TestSnapshotCrashAndBaseIdentity(t *testing.T) {
	fs := vfs.NewCrashableMem()
	db := snapOpen(t, fs, "live")
	s, e := db.sess().BeginSnapshot()
	snapRequire(t, e)
	snapCopyTest(t, fs, s, "/copy")
	snapCopyTest(t, fs, s, "/diverged")
	b := db.sess().NewBatch()
	snapRequire(t, b.Set("forced", []byte("ok"), 9))
	_, e = b.Commit(true)
	snapRequire(t, e)
	snapPutTest(t, db, "volatile", []byte("v"), 1)
	crash := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})
	resumed := snapOpen(t, crash, "live")
	res, e := resumed.sess().BeginSnapshot()
	snapRequire(t, e)
	if res.ID != s.ID {
		t.Fatal(res)
	}
	snapAssert(t, resumed, "forced", []byte("ok"), 9, 0)
	snapAssert(t, resumed, "volatile", nil, 0, 0)
	paths, e := db.sess().EndSnapshot()
	snapRequire(t, e)
	div := snapOpen(t, fs, "diverged")
	snapPutTest(t, div, "other", []byte("v"), 1)
	if e = div.sess().InjestSnapshotWAL(paths); !errors.Is(e, ErrSnapshotBaseMismatch) {
		t.Fatal(e)
	}
	copyDB := snapOpen(t, fs, "copy")
	for _, sp := range [][]string{nil, {"relative"}} {
		if e = copyDB.sess().InjestSnapshotWAL(sp); e == nil {
			t.Fatal(sp)
		}
	}
	fd, e := fs.OpenReadWrite(paths[0], vfs.WriteCategoryUnspecified)
	snapRequire(t, e)
	var one [1]byte
	snapRequire(t, readAtFull(fd, one[:], snapHeaderSize+4, "test"))
	one[0] ^= 1
	snapRequire(t, writeAtFull(fd, one[:], snapHeaderSize+4, "test"))
	snapRequire(t, fd.Close())
	if e = copyDB.sess().InjestSnapshotWAL(paths); e == nil {
		t.Fatal("accepted damaged WAL")
	}
	snapAssert(t, copyDB, "forced", nil, 0, 0)
}

func TestSnapshotEmptyHandoff(t *testing.T) {
	fs := vfs.NewMem()
	db := snapOpen(t, fs, "source")
	if _, e := db.sess().EndSnapshot(); !errors.Is(e, ErrNoSnapshot) {
		t.Fatal(e)
	}
	s, e := db.sess().BeginSnapshot()
	snapRequire(t, e)
	snapCopyTest(t, fs, s, "/empty")
	p, e := db.sess().EndSnapshot()
	snapRequire(t, e)
	if len(p) != 1 {
		t.Fatal(p)
	}
	remote := snapOpen(t, fs, "empty")
	snapRequire(t, remote.sess().InjestSnapshotWAL(p))
	snapRequire(t, fs.Remove(p[0]))
	remote.Close()
	fresh := snapOpen(t, fs, "empty")
	snapPutTest(t, fresh, "normal", []byte("yes"), 3)
}

// Enable on a real filesystem with several GiB free. Overwrites keep the
// logical database small while the live WAL and portable export cross 1 GiB.
func TestSnapshotBeyondOneGiB(t *testing.T) {
	if os.Getenv("YOGADB_SNAPSHOT_LARGE_TEST") == "" {
		t.Skip("set YOGADB_SNAPSHOT_LARGE_TEST=1 for the multi-GiB disk test")
	}
	dir := t.TempDir()
	db := snapOpen(t, vfs.Default, filepath.Join(dir, "source"))
	snapPutTest(t, db, "base", []byte("original"), 2)
	s, e := db.sess().BeginSnapshot()
	snapRequire(t, e)
	snapCopyTest(t, vfs.Default, s, filepath.Join(dir, "copy"))
	buf := make([]byte, 4<<20)
	for i := 0; i < 257; i++ {
		buf[0] = byte(i)
		buf[1] = byte(i >> 8)
		snapPutTest(t, db, "hot", buf, 99)
		if i == 128 {
			snapPutTest(t, db, "middle", []byte("between segments"), 3)
		}
	}
	snapRequire(t, db.sess().Sync())
	if db.snap.values.length() <= 1<<30 {
		t.Fatal("active WAL did not pass 1 GiB")
	}
	paths, e := db.sess().EndSnapshot()
	snapRequire(t, e)
	var exported int64
	for _, p := range paths {
		fi, e := os.Stat(p)
		snapRequire(t, e)
		exported += fi.Size()
	}
	if exported <= 1<<30 || len(paths) < 5 {
		t.Fatal(exported, paths)
	}
	remote := snapOpen(t, vfs.Default, filepath.Join(dir, "copy"))
	snapRequire(t, remote.sess().InjestSnapshotWAL(paths))
	for _, p := range paths {
		snapRequire(t, os.Remove(p))
	}
	db.Close()
	remote.Close()
	for _, name := range []string{"source", "copy"} {
		reopened := snapOpen(t, vfs.Default, filepath.Join(dir, name))
		snapAssert(t, reopened, "hot", buf, 99, 0)
		snapAssert(t, reopened, "middle", []byte("between segments"), 3, 0)
		snapAssert(t, reopened, "base", []byte("original"), 2, 0)
	}
}

// Inject faults and stop the build at actual filesystem boundaries, so the
// concurrency and crash tests do not depend on sleeps.
type snapshotProbeFS struct {
	vfs.FS
	mu    sync.RWMutex
	probe func(string, string) error
}

func (f *snapshotProbeFS) set(p func(string, string) error) { f.mu.Lock(); f.probe = p; f.mu.Unlock() }
func (f *snapshotProbeFS) check(op, path string) error {
	f.mu.RLock()
	p := f.probe
	f.mu.RUnlock()
	if p != nil {
		return p(op, path)
	}
	return nil
}
func (f *snapshotProbeFS) Create(path string, cat vfs.DiskWriteCategory) (vfs.File, error) {
	if e := f.check("create", path); e != nil {
		return nil, e
	}
	return f.FS.Create(path, cat)
}
func (f *snapshotProbeFS) Rename(old, new string) error {
	if e := f.check("rename", old); e != nil {
		return e
	}
	return f.FS.Rename(old, new)
}
func (f *snapshotProbeFS) OpenReadWrite(p string, cat vfs.DiskWriteCategory, opts ...vfs.OpenOption) (vfs.File, error) {
	fd, e := f.FS.OpenReadWrite(p, cat, opts...)
	if e != nil {
		return nil, e
	}
	return &snapshotProbeFile{fd, f, p}, nil
}

type snapshotProbeFile struct {
	vfs.File
	fs   *snapshotProbeFS
	path string
}

func (f *snapshotProbeFile) WriteAt(p []byte, off int64) (int, error) {
	if e := f.fs.check("write", f.path); e != nil {
		return 0, e
	}
	return f.File.WriteAt(p, off)
}
func TestSnapshotConcurrentEnd(t *testing.T) {
	fs := &snapshotProbeFS{FS: vfs.NewMem()}
	src := snapOpen(t, fs, "src")
	snapPutTest(t, src, "base", []byte("B"), 1)
	s, e := src.sess().BeginSnapshot()
	snapRequire(t, e)
	snapCopyTest(t, fs, s, "/dst")
	first := snapPutTest(t, src, "early", []byte("also copied"), 1)
	building := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	fs.set(func(op, p string) error {
		if op == "create" && strings.HasSuffix(p, "/stage/"+snapshotFiles[0]) {
			once.Do(func() { close(building); <-release })
		}
		return nil
	})
	type result struct {
		paths []string
		err   error
	}
	done := make(chan result, 1)
	go func() { p, e := src.sess().EndSnapshot(); done <- result{p, e} }()
	<-building
	if _, e := src.sess().EndSnapshot(); !errors.Is(e, ErrSnapshotEnding) {
		close(release)
		t.Fatal(e)
	}
	val := bytes.Repeat([]byte("during"), 500)
	var h HLC
	e = src.sess().Update(func(tx *WriteTx) error { var e error; h, e = tx.Put("during", val, 83); return e })
	close(release)
	snapRequire(t, e)
	out := <-done
	snapRequire(t, out.err)
	snapPutTest(t, src, "later", []byte("excluded"), 1)
	remote := snapOpen(t, fs, "dst")
	snapRequire(t, remote.sess().InjestSnapshotWAL(out.paths))
	for _, db := range []*FlexDB{src, remote} {
		snapAssert(t, db, "early", []byte("also copied"), 1, first)
		snapAssert(t, db, "during", val, 83, h)
	}
	snapAssert(t, remote, "later", nil, 0, 0)
}
func TestSnapshotFailuresAndInstallRecovery(t *testing.T) {
	mem := vfs.NewCrashableMem()
	fs := &snapshotProbeFS{FS: mem}
	src := snapOpen(t, fs, "src")
	snapPutTest(t, src, "base", []byte("B"), 1)
	s, e := src.sess().BeginSnapshot()
	snapRequire(t, e)
	snapCopyTest(t, fs, s, "/dst")
	snapRequire(t, syncDir(fs, "/dst"))
	snapPutTest(t, src, "ok", []byte("kept"), 3)
	snapRequire(t, src.sess().Sync())
	fs.set(func(op, p string) error {
		if op == "write" && strings.Contains(p, "/index-") {
			return syscall.ENOSPC
		}
		return nil
	})
	_, e = src.sess().Put("failed", []byte("discard"), 3)
	if !errors.Is(e, syscall.ENOSPC) {
		t.Fatal(e)
	}
	fs.set(nil)
	snapAssert(t, src, "failed", nil, 0, 0)
	snapAssert(t, src, "ok", []byte("kept"), 3, 0)
	fs.set(func(op, p string) error {
		if op == "create" && strings.Contains(p, "/export/") {
			return syscall.ENOSPC
		}
		return nil
	})
	if paths, e := src.sess().EndSnapshot(); !errors.Is(e, syscall.ENOSPC) || paths != nil {
		t.Fatal(paths, e)
	}
	fs.set(nil)
	snapPutTest(t, src, "tail", []byte("kept too"), 3)
	fs.set(func(op, p string) error {
		if op == "rename" && strings.HasSuffix(p, "/stage/FLEXTREE.COMMIT") {
			return syscall.EIO
		}
		return nil
	})
	if paths, e := src.sess().EndSnapshot(); !errors.Is(e, syscall.EIO) || paths != nil {
		t.Fatal(paths, e)
	}
	if _, e := src.sess().Put("late", nil, 0); !errors.Is(e, syscall.EIO) {
		t.Fatal(e)
	}
	// Simulate losing all unsynced data after the source made its install decision.
	recoveredFS := mem.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})
	f2 := &snapshotProbeFS{FS: recoveredFS}
	src2 := snapOpen(t, f2, "src")
	paths, e := src2.sess().EndSnapshot()
	snapRequire(t, e)
	snapAssert(t, src2, "tail", []byte("kept too"), 3, 0)
	remote := snapOpen(t, f2, "dst")
	f2.set(func(op, p string) error {
		if op == "write" && p == "/dst/FLEXTREE.COMMIT" {
			return syscall.EIO
		}
		return nil
	})
	if e = remote.sess().InjestSnapshotWAL(paths); !errors.Is(e, syscall.EIO) {
		t.Fatal(e)
	}
	if _, _, _, _, e = remote.sess().Get("ok"); !errors.Is(e, syscall.EIO) {
		t.Fatal("reads after partial install", e)
	}
	f2.set(nil)
	for _, p := range paths {
		snapRequire(t, f2.Remove(p))
	}
	snapRequire(t, syncDir(f2, filepath.Dir(paths[0])))
	f3 := recoveredFS.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})
	remote2 := snapOpen(t, f3, "dst")
	snapAssert(t, remote2, "ok", []byte("kept"), 3, 0)
	snapAssert(t, remote2, "tail", []byte("kept too"), 3, 0)
	snapAssert(t, remote2, "failed", nil, 0, 0)
}

func TestSnapshotOrderedOverlay(t *testing.T) {
	fs := vfs.NewCrashableMem()
	cfg := &Config{FS: fs, CacheMB: 1, BackgroundFlushInterval: time.Millisecond, OmitMemWalFsync: true, OmitFlexSpaceOpsRedoLog: true}
	src, e := OpenFlexDB("source", cfg)
	snapRequire(t, e)
	defer src.Close()
	if _, e = src.sess().BeginSnapshot(); e == nil {
		t.Fatal("accepted Begin before AllowReads")
	}
	src.AllowReads()
	key := func(i int) string { return fmt.Sprintf("k%04d", i) }
	for i := 0; i < 150; i += 2 {
		snapPutTest(t, src, key(i), []byte("old"), 1)
	}
	s, e := src.sess().BeginSnapshot()
	snapRequire(t, e)
	snapCopyTest(t, fs, s, "/remote")
	b := src.sess().NewBatch()
	for i := 0; i < 150; i++ {
		j := (i * 47) % 150
		snapRequire(t, b.Set(key(j), []byte("new"), uint64(j)))
	}
	if _, e = b.Commit(true); e == nil {
		t.Fatal("accepted forced batch with OmitMemWalFsync")
	}
	_, e = b.Commit(false)
	snapRequire(t, e)
	for i := 0; i < 150; i += 7 {
		snapRequire(t, src.sess().Delete(key(i)))
	}
	snapRequire(t, src.sess().Sync())
	check := func(db *FlexDB) {
		snapRequire(t, db.sess().View(func(tx *ReadOnlyTx) error {
			it := tx.NewIter()
			defer it.Close()
			for _, rev := range []bool{false, true} {
				step, idx := 1, 0
				if rev {
					step, idx = -1, 149
					it.SeekLast()
				} else {
					it.SeekFirst()
				}
				for ; idx >= 0 && idx < 150; idx += step {
					if idx%7 == 0 {
						continue
					}
					if !it.Valid() || it.Key() != key(idx) {
						return fmt.Errorf("reverse=%t expected %s, got %s", rev, key(idx), it.Key())
					}
					if rev {
						it.Prev()
					} else {
						it.Next()
					}
				}
				if it.Valid() {
					return errors.New("extra iterator result")
				}
			}
			return nil
		}))
		for i := 0; i < 150; i++ {
			if i%7 == 0 {
				snapAssert(t, db, key(i), nil, 0, 0)
			} else {
				snapAssert(t, db, key(i), []byte("new"), uint64(i), 0)
			}
		}
	}
	check(src)
	for _, f := range s.Files {
		a, e := fileDigest(fs, f.AbsPath)
		snapRequire(t, e)
		b, e := fileDigest(fs, fs.PathJoin("/remote", filepath.Base(f.AbsPath)))
		snapRequire(t, e)
		if a != b {
			t.Fatal("background writes changed", f.AbsPath)
		}
	}
	p, e := src.sess().EndSnapshot()
	snapRequire(t, e)
	recv := snapOpen(t, fs, "remote")
	snapRequire(t, recv.sess().InjestSnapshotWAL(p))
	check(src)
	check(recv)
}

func TestSnapshotAbsolutePathsAfterChdir(t *testing.T) {
	root := t.TempDir()
	t.Chdir(root)
	db := snapOpen(t, vfs.Default, "relative")
	other := t.TempDir()
	t.Chdir(other)
	s, e := db.sess().BeginSnapshot()
	snapRequire(t, e)
	for _, f := range s.Files {
		if filepath.Dir(f.AbsPath) != filepath.Join(root, "relative") {
			t.Fatal(f)
		}
	}
	p, e := db.sess().EndSnapshot()
	snapRequire(t, e)
	if !strings.HasPrefix(p[0], filepath.Join(root, "relative")+string(os.PathSeparator)) {
		t.Fatal(p)
	}
}
func TestSnapshotAmbiguousRootPublication(t *testing.T) {
	mem := vfs.NewCrashableMem()
	fs := &snapshotProbeFS{FS: mem}
	db := snapOpen(t, fs, "live")
	_, e := db.sess().BeginSnapshot()
	snapRequire(t, e)
	snapPutTest(t, db, "prior", []byte("good"), 7)
	snapRequire(t, db.sess().Sync())
	fs.set(func(op, p string) error {
		if op == "rename" && strings.HasSuffix(p, "/ROOT.tmp") {
			return syscall.EIO
		}
		return nil
	})
	b := db.sess().NewBatch()
	snapRequire(t, b.Set("uncertain", []byte("pending"), 9))
	_, e = b.Commit(true)
	if !errors.Is(e, syscall.EIO) {
		t.Fatal(e)
	}
	if _, e = db.sess().Put("after", nil, 0); !errors.Is(e, syscall.EIO) {
		t.Fatal("failed to fence")
	}
	reopened := snapOpen(t, mem.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0}), "live")
	snapAssert(t, reopened, "prior", []byte("good"), 7, 0)
	snapAssert(t, reopened, "uncertain", nil, 0, 0)
}

func TestSnapshotPrivateSegmentIdentity(t *testing.T) {
	fs := vfs.NewMem()
	db := snapOpen(t, fs, "live")
	db.snapshotSegmentSize = 128
	_, e := db.sess().BeginSnapshot()
	snapRequire(t, e)
	for i := 0; i < 25; i++ {
		snapPutTest(t, db, fmt.Sprintf("key%03d", i), []byte("value"), 0)
	}
	snapRequire(t, db.sess().Sync())
	p0, p1 := db.snap.changes.path(0), db.snap.changes.path(1)
	db.Close()
	snapRequire(t, fs.Rename(p1, p0))
	if bad, e := OpenFlexDB("live", &Config{FS: fs}); e == nil {
		bad.Close()
		t.Fatal("accepted swapped or missing private segment")
	}
}

func TestSnapshotFailedResetPreservesTransaction(t *testing.T) {
	fs := &snapshotProbeFS{FS: vfs.NewMem()}
	db := snapOpen(t, fs, "live")
	s, e := db.sess().BeginSnapshot()
	snapRequire(t, e)
	snapCopyTest(t, fs, s, "/copy")
	tx, e := db.sess().BeginUpdate()
	snapRequire(t, e)
	secret := bytes.Repeat([]byte("tentative-bytes-"), 10)
	_, e = tx.Put("tentative", secret, 3)
	snapRequire(t, e)
	fs.set(func(op, p string) error {
		if op == "create" && strings.HasSuffix(p, "/ROOT.tmp") {
			return syscall.ENOSPC
		}
		return nil
	})
	_, e = tx.Clear(true)
	fs.set(nil)
	if !errors.Is(e, syscall.ENOSPC) {
		t.Fatal(e)
	}
	v, ok, _, _, e := tx.Get("tentative")
	snapRequire(t, e)
	if !ok || !bytes.Equal(v, secret) {
		t.Fatal("failed reset lost earlier transaction data")
	}
	_, e = tx.Clear(true)
	snapRequire(t, e)
	snapRequire(t, tx.Rollback())
	p, e := db.sess().EndSnapshot()
	snapRequire(t, e)
	for _, path := range p {
		fd, e := fs.Open(path)
		snapRequire(t, e)
		b, e := io.ReadAll(fd)
		snapRequire(t, e)
		snapRequire(t, fd.Close())
		if bytes.Contains(b, secret) || bytes.Contains(b, []byte("tentative")) {
			t.Fatal("superseded transaction data escaped into export")
		}
	}
	remote := snapOpen(t, fs, "copy")
	snapRequire(t, remote.sess().InjestSnapshotWAL(p))
	snapAssert(t, remote, "tentative", nil, 0, 0)
}

func TestSnapshotNormalWALRecoveryBeforeBegin(t *testing.T) {
	for _, inline := range []bool{false, true} {
		t.Run(fmt.Sprint(inline), func(t *testing.T) {
			fs := vfs.NewCrashableMem()
			cfg := &Config{FS: fs, DisableBackgroundFlush: true, OmitFlexSpaceOpsRedoLog: true, CacheMB: 1}
			db, e := OpenFlexDB("live", cfg)
			snapRequire(t, e)
			defer db.Close()
			db.AllowReads()
			snapPutTest(t, db, "prior", []byte("one"), 1)
			if inline {
				db.mt.size.Store(memtableCap)
			}
			b := db.sess().NewBatch()
			snapRequire(t, b.Set("suffix", []byte("durable"), 2))
			_, e = b.Commit(true)
			snapRequire(t, e)
			cfg.FS = fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})
			db2, e := OpenFlexDB("live", cfg)
			snapRequire(t, e)
			defer db2.Close()
			db2.AllowReads()
			s, e := db2.sess().BeginSnapshot()
			snapRequire(t, e)
			snapCopyTest(t, cfg.FS, s, "/base")
			copy := snapOpen(t, cfg.FS, "base")
			snapAssert(t, copy, "prior", []byte("one"), 1, 0)
			snapAssert(t, copy, "suffix", []byte("durable"), 2, 0)
		})
	}
}
func TestSnapshotStreamHighOffsets(t *testing.T) {
	// Position exactly at an ordinal boundary so the test creates only two
	// small segments while exercising real 64-bit logical addresses.
	fs := vfs.NewMem()
	snapRequire(t, fs.MkdirAll("/stream", 0700))
	for _, off := range []int64{2 << 30, 4 << 30} {
		stream := snapshotStream{fs: fs, dir: "/stream", name: "changes", id: strings.Repeat("1", 32), segmentSize: 64, end: off, metrics: &snapshotIOCounters{}}
		payload := bytes.Repeat([]byte("abc"), 31)
		start, e := stream.write(payload)
		snapRequire(t, e)
		if start != off {
			t.Fatal(start)
		}
		snapRequire(t, stream.sync())
		snapRequire(t, stream.close())
		buf := make([]byte, len(payload))
		_, e = stream.ReadAt(buf, off)
		snapRequire(t, e)
		if !bytes.Equal(payload, buf) {
			t.Fatal("offset wrapped")
		}
	}
}
