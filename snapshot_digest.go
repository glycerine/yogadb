package yogadb

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"

	"github.com/glycerine/vfs"
)

// The install fingerprint is SHA-256 over the ordered SHA-256 hashes of
// 1-MiB chunks (including the final short chunk). Keep the hashes on disk.
// Rechecking a caught-up stage reads changed chunks and 32 bytes per chunk.
const snapshotHashChunk int64 = 1 << 20

func snapshotInstallDigest(fs vfs.FS, path string) (string, error) {
	fd, err := fs.Open(path)
	if err != nil {
		return "", err
	}
	defer fd.Close()
	root := sha256.New()
	buf := make([]byte, snapshotHashChunk)
	for {
		n, err := io.ReadFull(fd, buf)
		if n > 0 {
			sum := sha256.Sum256(buf[:n])
			root.Write(sum[:])
		}
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return "", err
		}
	}
	return hex.EncodeToString(root.Sum(nil)), nil
}

type snapshotDigestFS struct {
	vfs.FS
	files map[string]*snapshotDigestFile
	buf   []byte
}
type snapshotDigestFile struct {
	base                vfs.FS
	path                string
	hashes, dirty       vfs.File
	size, valid, marked int64
	last                string
	changed             bool
}

func newSnapshotDigestFS(fs vfs.FS, work string) (*snapshotDigestFS, error) {
	f := &snapshotDigestFS{FS: fs, files: make(map[string]*snapshotDigestFile), buf: make([]byte, snapshotHashChunk)}
	for _, name := range snapshotFiles {
		path := fs.PathJoin(work, name)
		fi, e := fs.Stat(path)
		if e != nil {
			f.close()
			return nil, e
		}
		d := &snapshotDigestFile{base: fs, path: path, size: fi.Size(), changed: true}
		f.files[path] = d
		d.hashes, e = fs.Create(path+".sha", vfs.WriteCategoryUnspecified)
		if e == nil {
			d.dirty, e = fs.Create(path+".dirty", vfs.WriteCategoryUnspecified)
		}
		if e != nil {
			f.close()
			return nil, e
		}
	}
	return f, nil
}
func (f *snapshotDigestFS) close() (err error) {
	for _, d := range f.files {
		if d.hashes != nil {
			err = errors.Join(err, d.hashes.Close())
		}
		if d.dirty != nil {
			err = errors.Join(err, d.dirty.Close())
		}
	}
	return
}
func (f *snapshotDigestFS) digests(work string) ([]string, error) {
	out := make([]string, 0, len(snapshotFiles))
	for _, name := range snapshotFiles {
		d := f.files[f.PathJoin(work, name)]
		if d.changed {
			if err := d.refresh(f.buf); err != nil {
				return nil, err
			}
		}
		out = append(out, d.last)
	}
	return out, nil
}
func (d *snapshotDigestFile) refresh(buf []byte) error {
	fd, err := d.base.Open(d.path)
	if err != nil {
		return err
	}
	defer fd.Close()
	n := (d.size + snapshotHashChunk - 1) / snapshotHashChunk
	// Scan flags in blocks, including the initial all-unhashed build.
	var flags [4096]byte
	for begin := int64(0); begin < n; {
		count := min(int64(len(flags)), n-begin)
		clear(flags[:count])
		if m := min(count, d.marked-begin); m > 0 {
			if err = readAtFull(d.dirty, flags[:m], begin, "snapshot dirty chunks"); err != nil {
				return err
			}
		}
		for j := int64(0); j < count; j++ {
			i := begin + j
			if i < d.valid && flags[j] == 0 {
				continue
			}
			off := i * snapshotHashChunk
			k := min(snapshotHashChunk, d.size-off)
			if err = readAtFull(fd, buf[:k], off, "snapshot hash chunk"); err != nil {
				return err
			}
			sum := sha256.Sum256(buf[:k])
			if err = writeAtFull(d.hashes, sum[:], i*sha256.Size, "snapshot chunk digest"); err != nil {
				return err
			}
		}
		begin += count
	}
	h := sha256.New()
	if _, err = io.CopyBuffer(h, io.NewSectionReader(d.hashes, 0, n*sha256.Size), buf); err != nil {
		return err
	}
	d.last = hex.EncodeToString(h.Sum(nil))
	d.valid = n
	d.marked = 0
	d.changed = false
	return d.dirty.Truncate(0)
}

var snapshotDirtyFlags = func() (flags [4096]byte) {
	for i := range flags {
		flags[i] = 1
	}
	return
}()

func (d *snapshotDigestFile) mark(start, end int64) error {
	if start >= end {
		return nil
	}
	d.changed = true
	// Newly grown chunks have no cached hash.
	first := start / snapshotHashChunk
	last := min(d.valid, (end-1)/snapshotHashChunk+1)
	for first < last {
		k := min(int64(len(snapshotDirtyFlags)), last-first)
		if err := writeAtFull(d.dirty, snapshotDirtyFlags[:k], first, "snapshot hash invalidation"); err != nil {
			return err
		}
		first += k
		d.marked = max(d.marked, first)
	}
	return nil
}
func (d *snapshotDigestFile) resize(n int64) error {
	old := d.size
	d.size = n
	if n < old {
		// Drop hashes beyond the new EOF permanently, even if the file grows
		// again before the next round. Rehash a shortened partial final chunk.
		d.valid = min(d.valid, n/snapshotHashChunk)
		d.changed = true
		return nil
	}
	return d.mark(old, n)
}
func (f *snapshotDigestFS) Create(p string, cat vfs.DiskWriteCategory) (vfs.File, error) {
	fd, err := f.FS.Create(p, cat)
	if err != nil {
		return nil, err
	}
	if d := f.files[p]; d != nil {
		d.valid = 0
		d.size = 0
		d.changed = true
		return &snapshotDigestHandle{File: fd, d: d}, nil
	}
	return fd, nil
}
func (f *snapshotDigestFS) OpenReadWrite(p string, cat vfs.DiskWriteCategory, opts ...vfs.OpenOption) (vfs.File, error) {
	fd, err := f.FS.OpenReadWrite(p, cat, opts...)
	if err != nil {
		return nil, err
	}
	if d := f.files[p]; d != nil {
		return &snapshotDigestHandle{File: fd, d: d}, nil
	}
	return fd, nil
}
func (f *snapshotDigestFS) Remove(p string) error {
	err := f.FS.Remove(p)
	if err == nil || errors.Is(err, os.ErrNotExist) {
		if d := f.files[p]; d != nil {
			d.size = 0
			d.valid = 0
			d.changed = true
		}
	}
	return err
}

type snapshotDigestHandle struct {
	vfs.File
	d   *snapshotDigestFile
	pos int64
}

func (f *snapshotDigestHandle) WriteAt(p []byte, off int64) (int, error) {
	n, err := f.File.WriteAt(p, off)
	if err != nil {
		return n, err
	}
	end := off + int64(n)
	err = f.d.mark(min(off, f.d.size), end)
	f.d.size = max(f.d.size, end)
	return n, err
}
func (f *snapshotDigestHandle) Write(p []byte) (int, error) {
	n, e := f.WriteAt(p, f.pos)
	f.pos += int64(n)
	return n, e
}
func (f *snapshotDigestHandle) Truncate(n int64) error {
	if err := f.File.Truncate(n); err != nil {
		return err
	}
	return f.d.resize(n)
}
func (f *snapshotDigestHandle) Preallocate(off, n int64) error {
	if err := f.File.Preallocate(off, n); err != nil {
		return err
	}
	fi, err := f.File.Stat()
	if err != nil {
		return err
	}
	return f.d.resize(fi.Size())
}
