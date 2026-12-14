package yogadb

// vlog_codec.go - how a VLOG entry's value bytes are stored, and the
// entry header that records it.
//
// Each VLOG entry is a 38-byte header followed by the stored value bytes
// (integers little-endian unless noted):
//
//   [0:4]   hdrCRC   CRC32C of header bytes 4..38
//   [4:12]  HLC      big-endian
//   [12:20] length   the value's length, uncompressed (uint64)
//   [20:28] stored   how many value bytes follow the header (uint64)
//   [28:30] codec    CompressCodec of the stored bytes (uint16)
//   [30:34] valCRC   CRC32C of the stored bytes
//   [34:38] rawCRC   CRC32C of the uncompressed value
//
// A VPtr carries the uncompressed length, which is also how readers tell a
// VPtr from an inline value (length > vlogInlineThreshold). A value is
// stored compressed only if that makes it smaller, so an entry is never
// longer than the header plus VPtr.Length: a reader fetches that many
// bytes in one read and finds the true end in the header.
//
// valCRC catches damage to the bytes on disk before they are decoded;
// rawCRC checks the decoded value, so a decoder fault is caught too. For
// a raw (CompressNone) entry the two are the same.

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"sort"

	"github.com/klauspost/compress/s2"
	"github.com/minio/minlz"
)

// CompressCodec says how a VLOG entry's value bytes are stored.
type CompressCodec uint16

const (
	// CompressNone stores the value bytes as they are.
	CompressNone CompressCodec = 0

	// CompressMinLZFast stores one minlz block at minlz.LevelFastest.
	CompressMinLZFast CompressCodec = 1

	// CompressS2 stores one s2 block (github.com/klauspost/compress/s2,
	// s2.Encode: its default, fastest level).
	CompressS2 CompressCodec = 2
)

// VLOGCompression chooses how new VLOG values are compressed
// (Config.VLOGCompression): a codec and its level. The level is only the
// encoder's: an entry's header records the codec (CompressMinLZFast or
// CompressS2), which says how to decode it, so values written at any
// level read back with any setting, and by earlier versions too.
// Stronger levels write smaller entries more slowly; reading them is
// about as fast.
type VLOGCompression uint8

const (
	// VLOGCompressionDefault is VLOGCompressionMinLZFastest.
	VLOGCompressionDefault VLOGCompression = iota
	// VLOGCompressionNone stores values uncompressed.
	VLOGCompressionNone
	// minlz (github.com/minio/minlz) at LevelFastest, LevelBalanced,
	// LevelSmallest.
	VLOGCompressionMinLZFastest
	VLOGCompressionMinLZBalanced
	VLOGCompressionMinLZSmallest
	// s2 (github.com/klauspost/compress/s2) with s2.Encode (its fastest),
	// s2.EncodeBetter, s2.EncodeBest.
	VLOGCompressionS2
	VLOGCompressionS2Better
	VLOGCompressionS2Best
)

// vlogCodecLevel is c's codec and encoder level (0: the codec's fastest,
// 1: the middle one, 2: the strongest).
func (c VLOGCompression) vlogCodecLevel() (CompressCodec, uint8, error) {
	switch c {
	case VLOGCompressionDefault:
		return vlogDefaultCodec, 0, nil
	case VLOGCompressionNone:
		return CompressNone, 0, nil
	case VLOGCompressionMinLZFastest, VLOGCompressionMinLZBalanced, VLOGCompressionMinLZSmallest:
		return CompressMinLZFast, uint8(c - VLOGCompressionMinLZFastest), nil
	case VLOGCompressionS2, VLOGCompressionS2Better, VLOGCompressionS2Best:
		return CompressS2, uint8(c - VLOGCompressionS2), nil
	}
	return 0, 0, fmt.Errorf("flexdb: unknown VLOGCompression %d", c)
}

// vlogDefaultCodec compresses every new VLOG value with minlz level
// Fastest, at ~1.3-8 GB/s on 256B-4KB values, decoding at ~3.3 GB/s;
// incompressible values are stored raw. CompressS2 compressed as well
// and decoded ~30% faster in isolation, but end to end (1M x 256B
// values) the two were level: both ~+9% batch writes, ~-10% scattered
// scans and 48% less VLOG than no compression.
const vlogDefaultCodec = CompressMinLZFast

const (
	vlogEntryHeaderSize = 38

	vlogHdrHLC    = 4
	vlogHdrLen    = 12
	vlogHdrStored = 20
	vlogHdrCodec  = 28
	vlogHdrValCRC = 30
	vlogHdrRawCRC = 34

	// vlogMaxCompressLen: larger values are stored raw, whatever the
	// codec (minlz blocks hold at most this much). A compressed entry is
	// therefore at most vlogMaxStoredCompressed bytes after its header.
	vlogMaxCompressLen = minlz.MaxBlockSize
)

// vlogMaxStoredCompressed bounds the stored bytes of a compressed entry.
var vlogMaxStoredCompressed = uint64(max(minlz.MaxEncodedLen(vlogMaxCompressLen), s2.MaxEncodedLen(vlogMaxCompressLen)))

type vlogHeader struct {
	hlc    HLC
	vlen   uint64
	stored uint64
	codec  CompressCodec
	valCRC uint32
	rawCRC uint32
}

// vlogCRCs returns the CRC32Cs of an entry's stored bytes and of its
// value: one computation for a raw entry, where they are the same bytes.
func vlogCRCs(value, stored []byte, codec CompressCodec) (valCRC, rawCRC uint32) {
	valCRC = crc32.Checksum(stored, crc32cTable)
	if codec == CompressNone {
		return valCRC, valCRC
	}
	return valCRC, crc32.Checksum(value, crc32cTable)
}

// encodeVLOGHeader fills dst (vlogEntryHeaderSize bytes) for a value of
// length vlen stored as stored with codec; valCRC and rawCRC are from
// vlogCRCs.
func encodeVLOGHeader(dst []byte, vlen int, stored []byte, codec CompressCodec, hlc HLC, valCRC, rawCRC uint32) {
	_ = dst[vlogEntryHeaderSize-1]
	binary.BigEndian.PutUint64(dst[vlogHdrHLC:], uint64(hlc))
	binary.LittleEndian.PutUint64(dst[vlogHdrLen:], uint64(vlen))
	binary.LittleEndian.PutUint64(dst[vlogHdrStored:], uint64(len(stored)))
	binary.LittleEndian.PutUint16(dst[vlogHdrCodec:], uint16(codec))
	binary.LittleEndian.PutUint32(dst[vlogHdrValCRC:], valCRC)
	binary.LittleEndian.PutUint32(dst[vlogHdrRawCRC:], rawCRC)
	binary.LittleEndian.PutUint32(dst[:4], crc32.Checksum(dst[4:vlogEntryHeaderSize], crc32cTable))
}

// vlogHeaderCRCOK reports whether the header's CRC matches its bytes.
func vlogHeaderCRCOK(hdr []byte) (ok bool, stored, computed uint32) {
	stored = binary.LittleEndian.Uint32(hdr[0:4])
	computed = crc32.Checksum(hdr[4:vlogEntryHeaderSize], crc32cTable)
	return stored == computed, stored, computed
}

// parseVLOGHeader checks the header CRC, that the header describes vp's
// value, and that its codec and stored size are consistent.
func parseVLOGHeader(hdr []byte, vp VPtr) (h vlogHeader, err error) {
	_ = hdr[vlogEntryHeaderSize-1]
	if ok, s, c := vlogHeaderCRCOK(hdr); !ok {
		return h, fmt.Errorf("vlog: header CRC mismatch at offset %d: stored %08x, computed %08x", vp.Offset, s, c)
	}
	h = vlogHeader{
		hlc:    HLC(binary.BigEndian.Uint64(hdr[vlogHdrHLC:])),
		vlen:   binary.LittleEndian.Uint64(hdr[vlogHdrLen:]),
		stored: binary.LittleEndian.Uint64(hdr[vlogHdrStored:]),
		codec:  CompressCodec(binary.LittleEndian.Uint16(hdr[vlogHdrCodec:])),
		valCRC: binary.LittleEndian.Uint32(hdr[vlogHdrValCRC:]),
		rawCRC: binary.LittleEndian.Uint32(hdr[vlogHdrRawCRC:]),
	}
	if h.vlen != vp.Length {
		return h, fmt.Errorf("vlog: length mismatch at offset %d: stored %d, expected %d", vp.Offset, h.vlen, vp.Length)
	}
	var ok bool
	switch h.codec {
	case CompressNone:
		ok = h.stored == h.vlen && h.rawCRC == h.valCRC
	case CompressMinLZFast, CompressS2:
		ok = h.stored > 0 && h.stored < h.vlen
	}
	if !ok {
		return h, fmt.Errorf("vlog: bad codec %d / stored size %d for length %d at offset %d", h.codec, h.stored, h.vlen, vp.Offset)
	}
	return h, nil
}

// vlogStore returns how value is to be stored under codec: compressed,
// if that makes it smaller, into arena's free capacity (arena is
// returned extended, or replaced when full - stored bytes already handed
// out keep the old backing array), else value itself with CompressNone.
//
// level picks codec's encoder: 0 its fastest, 1 its middle, 2 its
// strongest (VLOGCompression).
func vlogStore(arena, value []byte, codec CompressCodec, level uint8) (newArena, stored []byte, used CompressCodec) {
	if len(value) > vlogMaxCompressLen || len(value) <= vlogInlineThreshold {
		return arena, value, CompressNone
	}
	var need int
	switch codec {
	case CompressMinLZFast:
		need = minlz.MaxEncodedLen(len(value))
	case CompressS2:
		need = s2.MaxEncodedLen(len(value))
	default:
		return arena, value, CompressNone
	}
	if need < 0 {
		return arena, value, CompressNone
	}
	if cap(arena)-len(arena) < need {
		arena = make([]byte, 0, max(2*cap(arena), need, 64<<10))
	}
	start := len(arena)
	var out []byte
	if codec == CompressS2 {
		switch level {
		case 1:
			out = s2.EncodeBetter(arena[start:], value)
		case 2:
			out = s2.EncodeBest(arena[start:], value)
		default:
			out = s2.Encode(arena[start:], value)
		}
	} else {
		lvl := minlz.LevelFastest
		switch level {
		case 1:
			lvl = minlz.LevelBalanced
		case 2:
			lvl = minlz.LevelSmallest
		}
		var err error
		if out, err = minlz.Encode(arena[start:], value, lvl); err != nil {
			return arena, value, CompressNone
		}
	}
	if len(out) >= len(value) {
		return arena, value, CompressNone
	}
	return arena[:start+len(out)], out, codec
}

// storeBatch sets vl.batchStored[i] and vl.batchCodecs[i] to how
// values[i] is stored under vl.codec, and vl.batchCRCs[i] to the entry's
// valCRC and rawCRC. A large batch is done on several cores.
func (vl *valueLog) storeBatch(values [][]byte) {
	n := len(values)
	if cap(vl.batchStored) < n {
		vl.batchStored = make([][]byte, n)
		vl.batchCodecs = make([]CompressCodec, n)
		vl.batchCRCs = make([][2]uint32, n)
	}
	vl.batchStored = vl.batchStored[:n]
	vl.batchCodecs = vl.batchCodecs[:n]
	vl.batchCRCs = vl.batchCRCs[:n]
	stored, codecs, crcs := vl.batchStored, vl.batchCodecs, vl.batchCRCs
	workers := batchWorkers(values)
	for len(vl.batchArenas) < workers {
		vl.batchArenas = append(vl.batchArenas, nil)
	}
	forValueChunks(values, workers, func(w, lo, hi int) {
		arena := vl.batchArenas[w][:0]
		for i := lo; i < hi; i++ {
			c, lvl := vl.codecFor(len(values[i]))
			arena, stored[i], codecs[i] = vlogStore(arena, values[i], c, lvl)
			crcs[i][0], crcs[i][1] = vlogCRCs(values[i], stored[i], codecs[i])
		}
		if cap(arena) > vlogMaxRetainedBatchBuf {
			arena = nil
		}
		vl.batchArenas[w] = arena
	})
}

// codecFor is the codec and level a value of n bytes is stored with:
// none below vl.minCompress (Config.VLOGMinCompressBytes), else vl.codec
// at vl.level.
func (vl *valueLog) codecFor(n int) (CompressCodec, uint8) {
	if n < vl.minCompress {
		return CompressNone, 0
	}
	return vl.codec, vl.level
}

// vlogStoreBound is at most how many bytes vlogStore may use in its arena
// for a value of n bytes, and the most stored bytes it may return.
func vlogStoreBound(n int, codec CompressCodec) int {
	if n > vlogMaxCompressLen || n <= vlogInlineThreshold {
		return n
	}
	var need int
	switch codec {
	case CompressMinLZFast:
		need = minlz.MaxEncodedLen(n)
	case CompressS2:
		need = s2.MaxEncodedLen(n)
	}
	return max(n, need)
}

// packBatch lays out values as VLOG entries, all with hlc, on several
// cores: worker w puts the entries of values[lo:hi] one after another
// into vl.batchArenas[w], which is returned in bufs[w], and sets rel[i]
// to where value i's entry starts in its worker's buffer. Written one
// after another, the buffers are the batch's entries in order.
func (vl *valueLog) packBatch(values [][]byte, hlc HLC) (bufs [][]byte, rel []int64, per int) {
	n := len(values)
	if cap(vl.batchRel) < n {
		vl.batchRel = make([]int64, n)
	}
	rel = vl.batchRel[:n]
	workers := batchWorkers(values)
	for len(vl.batchArenas) < workers {
		vl.batchArenas = append(vl.batchArenas, nil)
	}
	per = (n + workers - 1) / workers
	bufs = make([][]byte, (n+per-1)/per)
	codec := vl.codec
	forValueChunks(values, workers, func(w, lo, hi int) {
		need := 0
		for i := lo; i < hi; i++ {
			need += vlogEntryHeaderSize + vlogStoreBound(len(values[i]), codec)
		}
		arena := vl.batchArenas[w][:0]
		if cap(arena) < need {
			arena = make([]byte, 0, need)
		}
		for i := lo; i < hi; i++ {
			v := values[i]
			at := len(arena)
			rel[i] = int64(at)
			arena = arena[:at+vlogEntryHeaderSize]
			// arena has room for the bound: vlogStore compresses in place.
			var stored []byte
			var used CompressCodec
			c, lvl := vl.codecFor(len(v))
			arena, stored, used = vlogStore(arena, v, c, lvl)
			if used == CompressNone {
				arena = append(arena, v...)
				stored = arena[len(arena)-len(v):]
			}
			valCRC, rawCRC := vlogCRCs(v, stored, used)
			encodeVLOGHeader(arena[at:at+vlogEntryHeaderSize], len(v), stored, used, hlc, valCRC, rawCRC)
		}
		bufs[w] = arena
		if cap(arena) > vlogMaxRetainedBatchBuf {
			arena = nil
		}
		vl.batchArenas[w] = arena
	})
	return bufs, rel, per
}

// releaseBatchStored drops the batch's references to its values.
func (vl *valueLog) releaseBatchStored() {
	clear(vl.batchStored)
}

// vlogEntryStored verifies an entry's header against vp and the CRC of its
// stored bytes, and returns the stored bytes, a subslice of entry. entry
// starts at the header and may run past the entry's end.
func vlogEntryStored(entry []byte, vp VPtr) (stored []byte, h vlogHeader, err error) {
	if len(entry) < vlogEntryHeaderSize {
		return nil, h, fmt.Errorf("vlog: short entry at offset %d: %d bytes", vp.Offset, len(entry))
	}
	h, err = parseVLOGHeader(entry, vp)
	if err != nil {
		return nil, h, err
	}
	if uint64(len(entry)-vlogEntryHeaderSize) < h.stored {
		return nil, h, fmt.Errorf("vlog: short entry at offset %d: %d of %d stored bytes", vp.Offset, len(entry)-vlogEntryHeaderSize, h.stored)
	}
	stored = entry[vlogEntryHeaderSize : vlogEntryHeaderSize+int(h.stored)]
	if c := crc32.Checksum(stored, crc32cTable); c != h.valCRC {
		return nil, h, fmt.Errorf("vlog: value CRC mismatch at offset %d: stored %08x, computed %08x", vp.Offset, h.valCRC, c)
	}
	return stored, h, nil
}

// vlogCheckRawCRC checks a decoded value against its header's rawCRC.
func vlogCheckRawCRC(val []byte, h vlogHeader, vp VPtr) error {
	if c := crc32.Checksum(val, crc32cTable); c != h.rawCRC {
		return fmt.Errorf("vlog: decoded value CRC mismatch at offset %d: stored %08x, computed %08x", vp.Offset, h.rawCRC, c)
	}
	return nil
}

// vlogDecodeAppend appends the value that stored (with header h) holds.
func vlogDecodeAppend(dst, stored []byte, h vlogHeader, vp VPtr) ([]byte, error) {
	if h.codec == CompressNone {
		return append(dst, stored...), nil
	}
	var size int
	var err error
	if h.codec == CompressS2 {
		size, err = s2.DecodedLen(stored)
	} else {
		var ok bool
		if ok, size, err = minlz.IsMinLZ(stored); err == nil && !ok {
			err = errors.New("not a minlz block")
		}
	}
	if err != nil || uint64(size) != h.vlen {
		return dst, fmt.Errorf("vlog: bad codec %d block at offset %d (decoded size %d, want %d): %v", h.codec, vp.Offset, size, h.vlen, err)
	}
	n := len(dst)
	if cap(dst)-n < size {
		grown := make([]byte, n, n+size)
		copy(grown, dst)
		dst = grown
	}
	out, err := minlz.Decode(dst[n:n+size], stored)
	if err != nil || len(out) != size || &out[0] != &dst[n : n+1][0] {
		return dst, fmt.Errorf("vlog: minlz decode at offset %d: %v", vp.Offset, err)
	}
	return dst[:n+size], nil
}

// vlogAppendEntryValue verifies one entry against vp, appends its value
// to dst, and returns the entry's length on disk. entry starts at the
// header and may run past the entry's end. A decoded value is checked
// against the header's rawCRC; a raw one is covered by valCRC.
func vlogAppendEntryValue(dst, entry []byte, vp VPtr) (out []byte, entryLen int64, err error) {
	stored, h, err := vlogEntryStored(entry, vp)
	if err != nil {
		return dst, 0, err
	}
	n := len(dst)
	out, err = vlogDecodeAppend(dst, stored, h, vp)
	if err != nil {
		return dst, 0, err
	}
	if h.codec != CompressNone {
		if err := vlogCheckRawCRC(out[n:], h, vp); err != nil {
			return dst, 0, err
		}
	}
	return out, vlogEntryHeaderSize + int64(h.stored), nil
}

// liveEntryBytes sums the on-disk length (header + stored bytes) of the
// entries vps point to, counting an entry once per VPtr. Headers that lie
// close together are read in one go.
func (vl *valueLog) liveEntryBytes(vps []VPtr) (int64, error) {
	const span = 1 << 20
	sort.Slice(vps, func(i, j int) bool { return vps[i].Offset < vps[j].Offset })
	var buf []byte
	var bufOff int64
	var live int64
	for i := 0; i < len(vps); {
		start := int64(vps[i].Offset)
		if !(start >= bufOff && start+vlogEntryHeaderSize <= bufOff+int64(len(buf))) {
			// Read from this header through the last one within span.
			end := start + vlogEntryHeaderSize
			for j := i + 1; j < len(vps) && int64(vps[j].Offset)+vlogEntryHeaderSize-start <= span; j++ {
				end = int64(vps[j].Offset) + vlogEntryHeaderSize
			}
			if cap(buf) < int(end-start) {
				buf = make([]byte, end-start, max(end-start, span))
			}
			buf = buf[:end-start]
			if err := vl.readAt(buf, start, "vlog live headers"); err != nil {
				return 0, err
			}
			bufOff = start
		}
		h, err := parseVLOGHeader(buf[start-bufOff:], vps[i])
		if err != nil {
			return 0, err
		}
		live += vlogEntryHeaderSize + int64(h.stored)
		i++
	}
	return live, nil
}
