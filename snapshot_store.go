package yogadb

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/glycerine/vfs"
)

// A stream is logically contiguous. Only the active segment stays open.
// Rotating forces the completed segment, so forcing the entire stream is O(1).
type snapshotIOCounters struct{ bytes, forces atomic.Int64 }

type snapshotStream struct {
	metrics       *snapshotIOCounters
	fs            vfs.FS
	dir, name, id string
	segmentSize   int64
	mu            sync.Mutex
	end           int64
	file          vfs.File
	ordinal       int64
}

func (s *snapshotStream) path(n int64) string {
	return s.fs.PathJoin(s.dir, fmt.Sprintf("%s-%016x", s.name, n))
}

const privateSegmentHeaderSize = 56

func (s *snapshotStream) header(n int64) (b [privateSegmentHeaderSize]byte) {
	copy(b[:8], "YOGASEG1")
	copy(b[8:40], s.id)
	copy(b[40:48], s.name)
	binary.LittleEndian.PutUint64(b[48:], uint64(n))
	return
}
func (s *snapshotStream) checkHeader(fd vfs.File, n int64) error {
	var actual [privateSegmentHeaderSize]byte
	if err := readAtFull(fd, actual[:], 0, "private snapshot segment header"); err != nil {
		return err
	}
	if actual != s.header(n) {
		return errors.New("private snapshot segment identity mismatch")
	}
	return nil
}
func (s *snapshotStream) verify() error {
	for off := int64(0); off < s.end; {
		n := off / s.segmentSize
		k := min(s.segmentSize, s.end-off)
		fd, err := s.fs.Open(s.path(n))
		if err != nil {
			return err
		}
		err = s.checkHeader(fd, n)
		if err == nil {
			fi, e := fd.Stat()
			err = e
			if err == nil && fi.Size() < privateSegmentHeaderSize+k {
				err = io.ErrUnexpectedEOF
			}
		}
		if err = errors.Join(err, fd.Close()); err != nil {
			return err
		}
		off += k
	}
	return nil
}
func (s *snapshotStream) length() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.end
}

func (s *snapshotStream) write(p []byte) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	start := s.end
	if int64(len(p)) > math.MaxInt64-start {
		return 0, errors.New("snapshot stream exceeds file address space")
	}
	for len(p) > 0 {
		n := s.end / s.segmentSize
		if s.file == nil || s.ordinal != n {
			if err := s.closeLocked(true); err != nil {
				return start, err
			}
			fd, err := s.fs.OpenReadWrite(s.path(n), vfs.WriteCategoryUnspecified)
			if err != nil {
				return start, err
			}
			if s.end%s.segmentSize == 0 {
				h := s.header(n)
				err = writeAtFull(fd, h[:], 0, "private snapshot segment header")
				if err == nil {
					s.metrics.bytes.Add(int64(len(h)))
				}
			} else {
				err = s.checkHeader(fd, n)
			}
			if err != nil {
				fd.Close()
				return start, err
			}
			s.file, s.ordinal = fd, n
		}
		off := s.end % s.segmentSize
		size := min(int64(len(p)), s.segmentSize-off)
		if err := writeAtFull(s.file, p[:size], privateSegmentHeaderSize+off, "snapshot "+s.name); err != nil {
			return start, err
		}
		s.metrics.bytes.Add(size)
		s.end += size
		p = p[size:]
	}
	return start, nil
}

func (s *snapshotStream) ReadAt(p []byte, off int64) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if off < 0 {
		return 0, errors.New("negative snapshot offset")
	}
	total := 0
	for len(p) > 0 && off < s.end {
		n := off / s.segmentSize
		fd := s.file
		own := fd == nil || s.ordinal != n
		if own {
			var err error
			fd, err = s.fs.Open(s.path(n))
			if err != nil {
				return total, err
			}
			if err = s.checkHeader(fd, n); err != nil {
				fd.Close()
				return total, err
			}
		}
		pos := off % s.segmentSize
		size := min(int64(len(p)), s.segmentSize-pos, s.end-off)
		err := readAtFull(fd, p[:size], privateSegmentHeaderSize+pos, "snapshot "+s.name)
		if own {
			err = errors.Join(err, fd.Close())
		}
		if err != nil {
			return total, err
		}
		p = p[size:]
		total += int(size)
		off += size
	}
	if len(p) > 0 {
		return total, io.EOF
	}
	return total, nil
}

func (s *snapshotStream) sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file != nil {
		return s.forceFile()
	}
	return nil
}

func (s *snapshotStream) forceFile() error {
	err := s.file.Sync()
	if err == nil {
		s.metrics.forces.Add(1)
	}
	return err
}

func (s *snapshotStream) closeLocked(force bool) error {
	if s.file == nil {
		return nil
	}
	if force {
		if err := s.forceFile(); err != nil {
			return err
		}
	}
	err := s.file.Close()
	s.file = nil
	return err
}

func (s *snapshotStream) close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closeLocked(false)
}

// Bytes above the published high water are unreachable. Reuse their offsets
// without depending on a filesystem truncate for correctness.
func (s *snapshotStream) rewind(end int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.end = end
}

func snapshotFrame(body []byte) []byte {
	b := make([]byte, 4, 8+len(body))
	binary.LittleEndian.PutUint32(b, uint32(len(body)))
	b = append(b, body...)
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(body, crc32cTable))
}

func readSnapshotFrame(r io.Reader, maxSize int) ([]byte, error) {
	var word [4]byte
	if _, err := io.ReadFull(r, word[:]); err != nil {
		return nil, err
	}
	n := binary.LittleEndian.Uint32(word[:])
	if n == 0 || uint64(n) > uint64(maxSize) {
		return nil, fmt.Errorf("invalid snapshot frame length %d", n)
	}
	b := make([]byte, int(n))
	if _, err := io.ReadFull(r, b); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	if _, err := io.ReadFull(r, word[:]); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	if crc32.Checksum(b, crc32cTable) != binary.LittleEndian.Uint32(word[:]) {
		return nil, errors.New("snapshot frame checksum mismatch")
	}
	return b, nil
}

// Immutable B+tree pages store the minimum key of each child. Leaf addresses
// point into the logical change stream. Root zero denotes an empty tree.
const snapshotFanout = 32
const snapshotPageLimit = (snapshotFanout+1)*(MaxKeySize+10) + 1

type snapshotEntry struct {
	key  string
	addr int64
}
type snapshotPage struct {
	leaf    bool
	entries []snapshotEntry
}
type snapshotCachedPage struct {
	addr int64
	p    snapshotPage
}
type snapshotIndex struct {
	pages *snapshotStream
	mu    sync.Mutex
	cache [128]snapshotCachedPage
}

func (t *snapshotIndex) load(addr int64) (snapshotPage, error) {
	if addr <= 0 {
		return snapshotPage{}, errors.New("invalid snapshot page address")
	}
	slot := uint64(addr) % uint64(len(t.cache))
	t.mu.Lock()
	c := t.cache[slot]
	t.mu.Unlock()
	if c.addr == addr {
		return c.p, nil
	}
	b, err := readSnapshotFrame(io.NewSectionReader(t.pages, addr-1, snapshotPageLimit+8), snapshotPageLimit)
	if err != nil {
		return snapshotPage{}, err
	}
	if b[0] > 1 {
		return snapshotPage{}, errors.New("invalid snapshot page kind")
	}
	p := snapshotPage{leaf: b[0] == 1}
	for b = b[1:]; len(b) > 0; {
		if len(b) < 10 {
			return p, io.ErrUnexpectedEOF
		}
		n := int(binary.LittleEndian.Uint16(b))
		ref := int64(binary.LittleEndian.Uint64(b[2:]))
		b = b[10:]
		if n == 0 || n > MaxKeySize || len(b) < n || ref <= 0 || (!p.leaf && ref >= addr) {
			return p, errors.New("invalid snapshot page entry")
		}
		key := string(b[:n])
		b = b[n:]
		if len(p.entries) > 0 && p.entries[len(p.entries)-1].key >= key {
			return p, errors.New("unordered snapshot page")
		}
		p.entries = append(p.entries, snapshotEntry{key, ref})
	}
	if len(p.entries) == 0 || len(p.entries) > snapshotFanout {
		return p, errors.New("invalid snapshot page fanout")
	}
	t.mu.Lock()
	t.cache[slot] = snapshotCachedPage{addr, p}
	t.mu.Unlock()
	return p, nil
}

func (t *snapshotIndex) save(leaf bool, entries []snapshotEntry) (snapshotEntry, error) {
	b := []byte{0}
	if leaf {
		b[0] = 1
	}
	for _, e := range entries {
		b = binary.LittleEndian.AppendUint16(b, uint16(len(e.key)))
		b = binary.LittleEndian.AppendUint64(b, uint64(e.addr))
		b = append(b, e.key...)
	}
	off, err := t.pages.write(snapshotFrame(b))
	if err == nil {
		addr := off + 1
		t.mu.Lock()
		t.cache[uint64(addr)%uint64(len(t.cache))] = snapshotCachedPage{addr, snapshotPage{leaf, entries}}
		t.mu.Unlock()
	}
	return snapshotEntry{entries[0].key, off + 1}, err
}

func (t *snapshotIndex) insert(addr int64, item snapshotEntry) (int64, error) {
	entries, err := t.insertPage(addr, item)
	if err != nil {
		return 0, err
	}
	if len(entries) == 1 {
		return entries[0].addr, nil
	}
	root, err := t.save(false, entries)
	return root.addr, err
}

func (t *snapshotIndex) insertPage(addr int64, item snapshotEntry) ([]snapshotEntry, error) {
	p := snapshotPage{leaf: true}
	if addr != 0 {
		var err error
		p, err = t.load(addr)
		if err != nil {
			return nil, err
		}
	}
	i := sort.Search(len(p.entries), func(i int) bool { return p.entries[i].key >= item.key })
	drop := 0
	add := []snapshotEntry{item}
	if p.leaf {
		if i < len(p.entries) && p.entries[i].key == item.key {
			drop = 1
		}
	} else {
		if i == len(p.entries) || p.entries[i].key != item.key {
			i = max(0, i-1)
		}
		var err error
		add, err = t.insertPage(p.entries[i].addr, item)
		if err != nil {
			return nil, err
		}
		drop = 1
	}
	all := make([]snapshotEntry, 0, len(p.entries)+len(add)-drop)
	all = append(all, p.entries[:i]...)
	all = append(all, add...)
	all = append(all, p.entries[i+drop:]...)
	if len(all) <= snapshotFanout {
		e, err := t.save(p.leaf, all)
		return []snapshotEntry{e}, err
	}
	mid := len(all) / 2
	a, err := t.save(p.leaf, all[:mid])
	if err != nil {
		return nil, err
	}
	b, err := t.save(p.leaf, all[mid:])
	return []snapshotEntry{a, b}, err
}

// seek returns the address of the first qualifying change record. Empty key
// selects the corresponding end of the tree.
func (t *snapshotIndex) seek(addr int64, key string, strict, reverse bool) (snapshotEntry, bool, error) {
	if addr == 0 {
		return snapshotEntry{}, false, nil
	}
	p, err := t.load(addr)
	if err != nil {
		return snapshotEntry{}, false, err
	}
	a := p.entries
	i := sort.Search(len(a), func(i int) bool { return a[i].key >= key })
	eq := i < len(a) && a[i].key == key
	if p.leaf {
		if reverse {
			if key == "" {
				i = len(a) - 1
			} else if !eq || strict {
				i--
			}
		} else if eq && strict {
			i++
		}
		if i < 0 || i >= len(a) {
			return snapshotEntry{}, false, nil
		}
		return a[i], true, nil
	}
	if key == "" && reverse {
		i = len(a) - 1
	} else if !eq {
		i = max(0, i-1)
	}
	step := 1
	if reverse {
		step = -1
	}
	for i >= 0 && i < len(a) {
		e, ok, err := t.seek(a[i].addr, key, strict, reverse)
		if ok || err != nil {
			return e, ok, err
		}
		i += step
		key = ""
		strict = false
	}
	return snapshotEntry{}, false, nil
}

// snapshotValueFile presents the frozen VLOG plus a privately writable suffix
// at stable virtual offsets, preserving ordinary and lazy VPtr semantics.
type snapshotValueFile struct {
	vfs.File
	base   int64
	suffix *snapshotStream
}

func (f *snapshotValueFile) ReadAt(p []byte, off int64) (int, error) {
	if off >= f.base {
		return f.suffix.ReadAt(p, off-f.base)
	}
	if off < 0 {
		return 0, errors.New("invalid VLOG base boundary")
	}
	if int64(len(p)) > f.base-off {
		// A read that crosses the base reads the rest from the suffix: a
		// VLOG reader may read past an entry's end (an upper bound of
		// its length).
		n, err := f.File.ReadAt(p[:f.base-off], off)
		if err != nil {
			return n, err
		}
		m, err := f.suffix.ReadAt(p[n:], 0)
		return n + m, err
	}
	return f.File.ReadAt(p, off)
}
func (f *snapshotValueFile) WriteAt(p []byte, off int64) (int, error) {
	if off != f.base+f.suffix.length() {
		return 0, errors.New("non-append snapshot VLOG write")
	}
	start, err := f.suffix.write(p)
	if err != nil {
		f.suffix.rewind(start)
		return 0, err
	}
	return len(p), nil
}
func (f *snapshotValueFile) Sync() error          { return f.suffix.sync() }
func (f *snapshotValueFile) SyncData() error      { return f.suffix.sync() }
func (f *snapshotValueFile) Truncate(int64) error { return os.ErrPermission }
