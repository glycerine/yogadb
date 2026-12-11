package yogadb

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/minio/minlz"
	"hash"
	"hash/crc32"
	"io"
	"math"
	"path/filepath"

	"github.com/glycerine/blake3"
	"github.com/glycerine/vfs"
)

// The logical stream can split at any byte, including halfway through a value.
// Each digest covers its header (including its predecessor), data and trailer.
const snapHeaderSize = 8 + 32 + 64 + 8 + 32
const snapTrailerSize = 8 + 1 + 4*8 + 32

type walCut struct {
	Groups, Big, Small int64
	Clock              HLC
}
type walIdentity struct{ ID, Base string }

func walHeader(id walIdentity, i int, prev []byte) []byte {
	b := append([]byte("YOGAWAL1"), id.ID...)
	b = append(b, id.Base...)
	b = binary.LittleEndian.AppendUint64(b, uint64(i))
	return append(b, prev...)
}
func walTrailer(final bool, c walCut) []byte {
	b := []byte("YOGAEND1")
	if final {
		b = append(b, 1)
	} else {
		b = append(b, 0)
	}
	for _, v := range []int64{c.Groups, c.Big, c.Small, int64(c.Clock)} {
		b = binary.LittleEndian.AppendUint64(b, uint64(v))
	}
	return b
}

type walExporter struct {
	out         io.Writer
	offset      *io.OffsetWriter
	fs          vfs.FS
	dir         string
	id          walIdentity
	limit, used int64
	count       int
	prev        [32]byte
	fd          vfs.File
	h           hash.Hash
}

func (w *walExporter) open() error {
	fd, err := w.fs.Create(w.fs.PathJoin(w.dir, exportName(w.count)), vfs.WriteCategoryUnspecified)
	if err != nil {
		return err
	}
	w.fd = fd
	w.used = 0
	w.h = sha256.New()
	w.offset = io.NewOffsetWriter(fd, 0)
	w.out = io.MultiWriter(w.h, w.offset)
	_, err = w.out.Write(walHeader(w.id, w.count, w.prev[:]))
	return err
}
func (w *walExporter) close() error {
	if w.fd == nil {
		return nil
	}
	err := w.fd.Close()
	w.fd = nil
	return err
}
func (w *walExporter) seal(final bool, cut walCut) error {
	if w.fd == nil {
		if err := w.open(); err != nil {
			return err
		}
	}
	trailer := walTrailer(final, cut)
	w.h.Write(trailer)
	copy(w.prev[:], w.h.Sum(nil))
	_, err := w.offset.Write(append(trailer, w.prev[:]...))
	if err == nil {
		err = w.fd.Sync()
	}
	err = errors.Join(err, w.close())
	if err == nil {
		w.count++
	}
	return err
}
func (w *walExporter) Write(p []byte) (n int, err error) {
	for len(p) > 0 {
		if w.fd != nil && w.used == w.limit {
			if err = w.seal(false, walCut{}); err != nil {
				return
			}
		}
		if w.fd == nil {
			if err = w.open(); err != nil {
				return
			}
		}
		size := min(int64(len(p)), w.limit-w.used)
		var k int
		k, err = w.out.Write(p[:size])
		n += k
		if err != nil {
			return
		}
		w.used += int64(k)
		p = p[k:]
	}
	return
}

type walImportReader struct {
	fs        vfs.FS
	paths     []string
	id        walIdentity
	i         int
	remaining int64
	fd        vfs.File
	h         hash.Hash
	prev      [32]byte
	cut       walCut
	finished  bool
}

func (r *walImportReader) close() error {
	if r.fd == nil {
		return nil
	}
	err := r.fd.Close()
	r.fd = nil
	return err
}
func (r *walImportReader) open() error {
	if r.i >= len(r.paths) {
		return errors.New("missing final snapshot WAL segment")
	}
	p := r.paths[r.i]
	if !filepath.IsAbs(p) {
		return fmt.Errorf("snapshot WAL path must be absolute: %q", p)
	}
	fd, err := r.fs.Open(p)
	if err != nil {
		return err
	}
	r.fd = fd
	fi, err := fd.Stat()
	if err != nil {
		return err
	}
	if !fi.Mode().IsRegular() || fi.Size() < snapHeaderSize+snapTrailerSize {
		return errors.New("invalid snapshot WAL segment size")
	}
	var header [snapHeaderSize]byte
	if _, err = io.ReadFull(fd, header[:]); err != nil {
		return err
	}
	if r.i == 0 {
		r.id = walIdentity{string(header[8:40]), string(header[40:104])}
		if !validSnapshotID(r.id.ID) {
			return errors.New("invalid snapshot WAL ID")
		}
		if _, err = hex.DecodeString(r.id.Base); err != nil {
			return err
		}
	}
	if !bytes.Equal(header[:], walHeader(r.id, r.i, r.prev[:])) {
		return errors.New("wrong snapshot WAL version, generation, sequence or predecessor")
	}
	r.h = sha256.New()
	r.h.Write(header[:])
	r.remaining = fi.Size() - snapHeaderSize - snapTrailerSize
	return nil
}
func (r *walImportReader) finishSegment() error {
	var b [snapTrailerSize]byte
	if _, err := io.ReadFull(r.fd, b[:]); err != nil {
		return err
	}
	r.h.Write(b[:len(b)-32])
	sum := r.h.Sum(nil)
	if !bytes.Equal(b[len(b)-32:], sum) || string(b[:8]) != "YOGAEND1" || b[8] > 1 {
		return errors.New("invalid snapshot WAL trailer or checksum")
	}
	var extra [1]byte
	if n, err := r.fd.Read(extra[:]); n != 0 || err != io.EOF {
		return errors.New("trailing snapshot WAL bytes")
	}
	if err := r.close(); err != nil {
		return err
	}
	copy(r.prev[:], sum)
	r.i++
	final := b[8] == 1
	if final != (r.i == len(r.paths)) {
		return errors.New("incomplete or extra snapshot WAL segments")
	}
	c := walCut{int64(binary.LittleEndian.Uint64(b[9:])), int64(binary.LittleEndian.Uint64(b[17:])), int64(binary.LittleEndian.Uint64(b[25:])), HLC(binary.LittleEndian.Uint64(b[33:]))}
	if !final && c != (walCut{}) || c.Groups < 0 || c.Big < 0 || c.Small < 0 {
		return errors.New("invalid snapshot WAL counts")
	}
	r.cut = c
	r.finished = final
	return nil
}
func (r *walImportReader) Read(p []byte) (int, error) {
	for !r.finished {
		if r.fd == nil {
			if err := r.open(); err != nil {
				return 0, err
			}
		}
		if r.remaining == 0 {
			if err := r.finishSegment(); err != nil {
				return 0, err
			}
			continue
		}
		n, err := r.fd.Read(p[:min(int64(len(p)), r.remaining)])
		r.h.Write(p[:n])
		r.remaining -= int64(n)
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return n, err
	}
	return 0, io.EOF
}

// validateSnapshotValue copies one VLOG entry (header and stored bytes)
// from r to w, checking it is a valid entry for a value of length bytes,
// and returns the entry's length. A raw value, even of many gigabytes,
// streams through the fixed-size buf; a compressed one (at most a minlz
// block) is decoded in memory to check its blake3.
// The HLC in a deduplicated value header can precede the record's HLC.
func validateSnapshotValue(r io.Reader, w io.Writer, length uint64, buf []byte) (int64, error) {
	if length <= vlogInlineThreshold || length > math.MaxInt64-vlogEntryHeaderSize {
		return 0, errors.New("invalid WAL value length")
	}
	var hdr [vlogEntryHeaderSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, err
	}
	vp := VPtr{Length: length}
	h, err := parseVLOGHeader(hdr[:], vp)
	if err != nil {
		return 0, errors.New("invalid snapshot value header")
	}
	if h.codec != CompressNone && h.stored > uint64(minlz.MaxEncodedLen(minlz.MaxBlockSize)) {
		return 0, errors.New("invalid snapshot value header")
	}
	if _, err := w.Write(hdr[:]); err != nil {
		return 0, err
	}
	entryLen := int64(vlogEntryHeaderSize + h.stored)
	if h.codec != CompressNone {
		stored := make([]byte, h.stored)
		if _, err := io.ReadFull(r, stored); err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return 0, err
		}
		entry := append(hdr[:], stored...)
		if _, _, err := vlogAppendEntryValue(nil, entry, vp, true); err != nil {
			return 0, errors.New("snapshot value checksum mismatch")
		}
		if _, err := w.Write(stored); err != nil {
			return 0, err
		}
		return entryLen, nil
	}
	crc := crc32.New(crc32cTable)
	b3 := blake3.New(32, nil)
	n, err := io.CopyBuffer(io.MultiWriter(w, crc, b3), io.LimitReader(r, int64(length)), buf)
	if err != nil {
		return 0, err
	}
	if n != int64(length) {
		return 0, io.ErrUnexpectedEOF
	}
	if crc.Sum32() != h.valCRC || !bytes.Equal(b3.Sum(nil), hdr[vlogHdrB3:]) {
		return 0, errors.New("snapshot value checksum mismatch")
	}
	return entryLen, nil
}
