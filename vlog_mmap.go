package yogadb

import (
	"fmt"
	"math/bits"
	"runtime/debug"
	"sync/atomic"
	"unsafe"

	"github.com/glycerine/vfs"
)

// VLOG reads from a memory mapping.
//
// A scan whose values are scattered over the VLOG reads each one on its
// own, and a pread of a few hundred bytes costs about 2µs, most of it the
// syscall. Where it can (vlogMmapSupported), the value log maps its file
// read-only and copies entries out of the mapping instead.
//
// The mapping reserves more than the file holds (vlogMapMinReserve, or
// twice what is read), so that the file grows into it: on Linux bytes the
// file gains are readable through an existing mapping. Only bytes below
// wbufOff are read through it, as with pread; one beyond the file's end
// (a fault) is an error, as a short pread would be (vlogMap.copyAt).
//
// A mapping is replaced when a read goes past its end, and dropped when
// the file is closed or replaced (VacuumVLOG). Readers hold a reference
// while they copy, and the last reference unmaps it.
//
// Only the file the value log opened is mapped: tests and snapshot mode
// put their own vfs.File in vl.fd, and reads then go to its ReadAt.

// bitsPerWord is the platform's word size; mappings are only for 64-bit.
const bitsPerWord = bits.UintSize

// vlogMapMinReserve is the least address space a mapping reserves.
var vlogMapMinReserve int64 = 1 << 30

// vlogMap is one mapping of the VLOG file.
type vlogMap struct {
	data  []byte
	ident fileIdent
	// refs is 1 for the value log while the mapping is current, plus one
	// per reader copying from it. Once 0 it is unmapped and stays so.
	refs atomic.Int64
}

// fileIdent identifies a vfs.File value: the two words of the interface.
type fileIdent [2]uintptr

func identOf(f vfs.File) fileIdent {
	if f == nil {
		return fileIdent{}
	}
	return *(*fileIdent)(unsafe.Pointer(&f))
}

func (m *vlogMap) acquire() bool {
	for {
		r := m.refs.Load()
		if r == 0 {
			return false
		}
		if m.refs.CompareAndSwap(r, r+1) {
			return true
		}
	}
}

func (m *vlogMap) release() {
	if m.refs.Add(-1) == 0 {
		_ = munmapFile(m.data)
		m.data = nil
	}
}

// copyAt copies the mapped bytes at off into dst. A fault (the bytes are
// not in the file) is returned as an error.
func (m *vlogMap) copyAt(dst []byte, off int64, what string) (err error) {
	old := debug.SetPanicOnFault(true)
	defer func() {
		debug.SetPanicOnFault(old)
		if r := recover(); r != nil {
			err = fmt.Errorf("%s: fault reading mapped VLOG at %d len %d: %v", what, off, len(dst), r)
		}
	}()
	copy(dst, m.data[off:off+int64(len(dst))])
	return nil
}

// startMapping lets reads of fd, just opened, use a mapping. Caller holds
// mu, or has the value log to itself.
func (vl *valueLog) startMapping(fd vfs.File) {
	vl.dropMapping()
	vl.mapIdent = fileIdent{}
	if vlogMmapSupported && bitsPerWord == 64 && fd.Fd() != vfs.InvalidFd {
		vl.mapIdent = identOf(fd)
	}
}

// dropMapping retires the current mapping; it is unmapped once no reader
// uses it.
func (vl *valueLog) dropMapping() {
	if old := vl.mapping.Swap(nil); old != nil {
		old.release()
	}
}

// mapFor returns, with a reference held, a mapping that covers [0, end)
// of vl.fd, or nil if reads must use pread.
func (vl *valueLog) mapFor(end int64) *vlogMap {
	if vl.mapIdent == (fileIdent{}) {
		return nil
	}
	fd := vl.fd
	ident := identOf(fd)
	if ident != vl.mapIdent {
		return nil
	}
	if m := vl.mapping.Load(); m != nil && m.ident == ident && end <= int64(len(m.data)) && m.acquire() {
		return m
	}
	// Map (again). Another reader doing so reads with pread meanwhile.
	if !vl.mapMu.TryLock() {
		return nil
	}
	defer vl.mapMu.Unlock()
	if m := vl.mapping.Load(); m != nil && m.ident == ident && end <= int64(len(m.data)) && m.acquire() {
		return m
	}
	size := max(vlogMapMinReserve, 2*end)
	data, err := mmapFile(fd.Fd(), size)
	if err != nil {
		return nil
	}
	m := &vlogMap{data: data, ident: ident}
	m.refs.Store(2) // the value log's, and this reader's
	if old := vl.mapping.Swap(m); old != nil {
		old.release()
	}
	return m
}

// readFile fills buf from the file at off, through the mapping when
// there is one. The bytes must be in the file (below wbufOff).
func (vl *valueLog) readFile(buf []byte, off int64, what string) error {
	m := vl.mapFor(off + int64(len(buf)))
	err := vl.readFileFrom(m, buf, off, what)
	if m != nil {
		m.release()
	}
	return err
}

// readFileFrom is readFile with the mapping m (from mapFor, nil for
// pread) already held, so that a reader of many entries takes it once.
func (vl *valueLog) readFileFrom(m *vlogMap, buf []byte, off int64, what string) error {
	if m != nil && off+int64(len(buf)) <= int64(len(m.data)) {
		return m.copyAt(buf, off, what)
	}
	return readAtFull(vl.fd, buf, off, what)
}
