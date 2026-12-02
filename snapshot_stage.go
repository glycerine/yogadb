package yogadb

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"

	"github.com/glycerine/vfs"
)

// Recipient staging reads unchanged blocks from the Begin image. Changed blocks
// live in dense private storage. A disk offset table keeps memory bounded even
// for a long import. The apply journal contains only final changed ranges.
const snapshotBlock = 4096

type snapshotStageFS struct {
	vfs.FS
	work  string
	files [6]*snapshotBlocks
}
type snapshotBlocks struct {
	original, index, data, touched             vfs.File
	info                                       vfs.FileInfo
	name                                       string
	size, base, indexSize, dataSize, touchSize int64
	removed                                    bool
}

func (o *snapshotStageFS) close() (err error) {
	for _, b := range o.files {
		if b == nil {
			continue
		}
		for _, f := range []vfs.File{b.original, b.index, b.data, b.touched} {
			if f != nil {
				err = errors.Join(err, f.Close())
			}
		}
	}
	return
}
func newSnapshotStageFS(fs vfs.FS, base, work string) (*snapshotStageFS, error) {
	o := &snapshotStageFS{FS: fs, work: work}
	for i, name := range snapshotFiles {
		b := &snapshotBlocks{name: fs.PathJoin(work, name)}
		o.files[i] = b
		var err error
		b.original, err = fs.Open(fs.PathJoin(base, name))
		if err == nil {
			b.info, err = b.original.Stat()
		}
		if err != nil {
			o.close()
			return nil, err
		}
		b.base = b.info.Size()
		b.size = b.base
		for j, dst := range []*vfs.File{&b.index, &b.data, &b.touched} {
			*dst, err = fs.Create(fs.PathJoin(work, fmt.Sprintf("shadow-%d-%d", i, j)), vfs.WriteCategoryUnspecified)
			if err != nil {
				o.close()
				return nil, err
			}
		}
	}
	return o, nil
}
func (o *snapshotStageFS) blocks(path string) *snapshotBlocks {
	if filepath.Dir(path) != o.work {
		return nil
	}
	for _, b := range o.files {
		if b.name == path {
			return b
		}
	}
	return nil
}

type snapshotStageInfo struct {
	vfs.FileInfo
	size int64
}

func (i snapshotStageInfo) Size() int64 { return i.size }
func (o *snapshotStageFS) Stat(p string) (vfs.FileInfo, error) {
	if b := o.blocks(p); b != nil {
		if b.removed {
			return nil, os.ErrNotExist
		}
		return snapshotStageInfo{b.info, b.size}, nil
	}
	return o.FS.Stat(p)
}
func (o *snapshotStageFS) Remove(p string) error {
	if b := o.blocks(p); b != nil {
		if b.removed {
			return os.ErrNotExist
		}
		if err := b.truncate(0); err != nil {
			return err
		}
		b.removed = true
		return nil
	}
	return o.FS.Remove(p)
}
func (o *snapshotStageFS) OpenReadWrite(p string, cat vfs.DiskWriteCategory, opts ...vfs.OpenOption) (vfs.File, error) {
	if b := o.blocks(p); b != nil {
		b.removed = false
		return &snapshotStageHandle{File: b.original, b: b}, nil
	}
	return o.FS.OpenReadWrite(p, cat, opts...)
}
func (o *snapshotStageFS) Open(p string, opts ...vfs.OpenOption) (vfs.File, error) {
	if b := o.blocks(p); b != nil {
		if b.removed {
			return nil, os.ErrNotExist
		}
		return &snapshotStageHandle{File: b.original, b: b}, nil
	}
	return o.FS.Open(p, opts...)
}
func (o *snapshotStageFS) Create(p string, cat vfs.DiskWriteCategory) (vfs.File, error) {
	if b := o.blocks(p); b != nil {
		if err := b.truncate(0); err != nil {
			return nil, err
		}
		return o.OpenReadWrite(p, cat)
	}
	return o.FS.Create(p, cat)
}

type snapshotStageHandle struct {
	vfs.File
	b   *snapshotBlocks
	pos int64
}

func (f *snapshotStageHandle) Stat() (vfs.FileInfo, error) {
	return snapshotStageInfo{f.b.info, f.b.size}, nil
}
func (f *snapshotStageHandle) Close() error                   { return nil }
func (f *snapshotStageHandle) Sync() error                    { return nil }
func (f *snapshotStageHandle) SyncData() error                { return nil }
func (f *snapshotStageHandle) SyncTo(int64) (bool, error)     { return false, nil }
func (f *snapshotStageHandle) Preallocate(int64, int64) error { return nil }
func (f *snapshotStageHandle) Prefetch(int64, int64) error    { return nil }
func (f *snapshotStageHandle) Fd() uintptr                    { return vfs.InvalidFd }
func (f *snapshotStageHandle) Name() string                   { return f.b.name }
func (f *snapshotStageHandle) Truncate(n int64) error         { return f.b.truncate(n) }
func (f *snapshotStageHandle) Read(p []byte) (int, error) {
	n, e := f.ReadAt(p, f.pos)
	f.pos += int64(n)
	return n, e
}
func (f *snapshotStageHandle) Write(p []byte) (int, error) {
	n, e := f.WriteAt(p, f.pos)
	f.pos += int64(n)
	return n, e
}

func (b *snapshotBlocks) lookup(page int64) (int64, error) {
	if page*8 >= b.indexSize {
		return 0, nil
	}
	var word [8]byte
	err := readAtFull(b.index, word[:], page*8, "snapshot stage index")
	return int64(binary.LittleEndian.Uint64(word[:])), err
}
func (b *snapshotBlocks) load(page int64, buf []byte) error {
	addr, err := b.lookup(page)
	if err != nil {
		return err
	}
	if addr != 0 {
		return readAtFull(b.data, buf, addr-1, "snapshot stage block")
	}
	clear(buf)
	off := page * snapshotBlock
	if off < b.base {
		return readAtFull(b.original, buf[:min(int64(len(buf)), b.base-off)], off, "snapshot base block")
	}
	return nil
}
func (b *snapshotBlocks) store(page int64, buf []byte) error {
	addr, err := b.lookup(page)
	if err != nil {
		return err
	}
	if addr == 0 {
		addr = b.dataSize + 1
		b.dataSize += snapshotBlock
		var word [8]byte
		binary.LittleEndian.PutUint64(word[:], uint64(page))
		if err = writeAtFull(b.touched, word[:], b.touchSize, "snapshot changed block"); err != nil {
			return err
		}
		b.touchSize += 8
		binary.LittleEndian.PutUint64(word[:], uint64(addr))
		if err = writeAtFull(b.index, word[:], page*8, "snapshot stage index"); err != nil {
			return err
		}
		b.indexSize = max(b.indexSize, (page+1)*8)
	}
	return writeAtFull(b.data, buf, addr-1, "snapshot stage block")
}
func (b *snapshotBlocks) truncate(n int64) error {
	if n < 0 {
		return errors.New("invalid stage truncate")
	}
	if n < b.size {
		if rem := n % snapshotBlock; rem != 0 {
			var buf [snapshotBlock]byte
			page := n / snapshotBlock
			if err := b.load(page, buf[:]); err != nil {
				return err
			}
			clear(buf[rem:])
			if err := b.store(page, buf[:]); err != nil {
				return err
			}
		}
		b.base = min(b.base, n)
		size := min(b.indexSize, ((n+snapshotBlock-1)/snapshotBlock)*8)
		if err := b.index.Truncate(size); err != nil {
			return err
		}
		b.indexSize = size
	}
	b.size = n
	return nil
}
func (f *snapshotStageHandle) ReadAt(p []byte, off int64) (n int, err error) {
	if off < 0 {
		return 0, errors.New("negative stage offset")
	}
	var buf [snapshotBlock]byte
	for len(p) > 0 && off < f.b.size {
		pos := off % snapshotBlock
		k := min(int64(len(p)), snapshotBlock-pos, f.b.size-off)
		if err = f.b.load(off/snapshotBlock, buf[:]); err != nil {
			return
		}
		copy(p[:k], buf[pos:pos+k])
		p = p[k:]
		off += k
		n += int(k)
	}
	if len(p) > 0 {
		err = io.EOF
	}
	return
}
func (f *snapshotStageHandle) WriteAt(p []byte, off int64) (n int, err error) {
	if off < 0 || int64(len(p)) > math.MaxInt64-off {
		return 0, errors.New("stage write outside address space")
	}
	var buf [snapshotBlock]byte
	for len(p) > 0 {
		pos := off % snapshotBlock
		k := min(int64(len(p)), snapshotBlock-pos)
		page := off / snapshotBlock
		if k != snapshotBlock {
			if err = f.b.load(page, buf[:]); err != nil {
				return
			}
		}
		copy(buf[pos:pos+k], p[:k])
		if err = f.b.store(page, buf[:]); err != nil {
			return
		}
		n += int(k)
		off += k
		p = p[k:]
		f.b.size = max(f.b.size, off)
	}
	return
}
func (o *snapshotStageFS) prepare(st *snapshotState) (err error) {
	fd, err := o.FS.Create(o.PathJoin(o.PathDir(o.work), "INSTALL.REDO"), vfs.WriteCategoryUnspecified)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, fd.Close()) }()
	h := sha256.New()
	w := io.MultiWriter(h, io.NewOffsetWriter(fd, 0))
	var buf [snapshotBlock]byte
	for i, b := range o.files {
		st.Sizes[i] = b.size
		// Truncating to the surviving base prefix first also reconstructs holes
		// after any earlier reset or truncate, on every replay attempt.
		var hdr [13]byte
		hdr[0] = byte(i)
		binary.LittleEndian.PutUint64(hdr[1:], uint64(b.base))
		if _, err = w.Write(hdr[:]); err != nil {
			return err
		}
		st.RedoSize += 13
		var word [8]byte
		for j := int64(0); j < b.touchSize; j += 8 {
			if err = readAtFull(b.touched, word[:], j, "snapshot changed list"); err != nil {
				return err
			}
			page := int64(binary.LittleEndian.Uint64(word[:]))
			off := page * snapshotBlock
			if off >= b.size {
				continue
			}
			addr, e := b.lookup(page)
			if e != nil {
				return e
			}
			if addr == 0 {
				continue
			}
			size := min(int64(snapshotBlock), b.size-off)
			if err = readAtFull(b.data, buf[:size], addr-1, "snapshot final range"); err != nil {
				return err
			}
			binary.LittleEndian.PutUint64(hdr[1:], uint64(off))
			binary.LittleEndian.PutUint32(hdr[9:], uint32(size))
			if _, err = w.Write(hdr[:]); err != nil {
				return err
			}
			if _, err = w.Write(buf[:size]); err != nil {
				return err
			}
			st.RedoSize += 13 + size
		}
	}
	st.RedoDigest = hex.EncodeToString(h.Sum(nil))
	if err = fd.Sync(); err != nil {
		return err
	}
	return syncDir(o.FS, o.PathDir(o.work))
}
func installSnapshotRedo(fs vfs.FS, path, dir string, st *snapshotState) (err error) {
	p := fs.PathJoin(dir, "INSTALL.REDO")
	h, err := fileDigest(fs, p)
	if err != nil {
		return err
	}
	if h != st.RedoDigest {
		return errors.New("invalid staged snapshot redo digest")
	}
	fd, err := fs.Open(p)
	if err != nil {
		return err
	}
	defer fd.Close()
	var out vfs.File
	defer func() {
		if out != nil {
			err = errors.Join(err, out.Close())
		}
	}()
	cur := -1
	var pos int64
	var data [snapshotBlock]byte
	for pos < st.RedoSize {
		var hdr [13]byte
		if _, err = io.ReadFull(fd, hdr[:]); err != nil {
			return err
		}
		i := int(hdr[0])
		off := int64(binary.LittleEndian.Uint64(hdr[1:]))
		size := int64(binary.LittleEndian.Uint32(hdr[9:]))
		if i >= len(snapshotFiles) || off < 0 || off > st.Sizes[i] || size > snapshotBlock || size > st.Sizes[i]-off {
			return errors.New("invalid snapshot redo address")
		}
		pos += 13 + size
		if size == 0 {
			if i != cur+1 {
				return errors.New("invalid snapshot redo file order")
			}
			if out != nil {
				if err = errors.Join(out.Truncate(st.Sizes[cur]), out.Sync(), out.Close()); err != nil {
					return err
				}
				out = nil
			}
			out, err = fs.OpenReadWrite(fs.PathJoin(path, snapshotFiles[i]), vfs.WriteCategoryUnspecified)
			if err != nil {
				return err
			}
			if err = out.Truncate(off); err != nil {
				return err
			}
			cur = i
			continue
		}
		if i != cur {
			return errors.New("invalid snapshot redo range order")
		}
		if _, err = io.ReadFull(fd, data[:size]); err != nil {
			return err
		}
		if err = writeAtFull(out, data[:size], off, "snapshot redo range"); err != nil {
			return err
		}
	}
	if pos != st.RedoSize || cur != len(snapshotFiles)-1 {
		return errors.New("incomplete snapshot redo")
	}
	return errors.Join(out.Truncate(st.Sizes[cur]), out.Sync())
}
