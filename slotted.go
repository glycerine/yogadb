package yogadb

// slotted.go: Slotted page interval encoding for FlexSpace.
//
// A slotted page stores multiple KV entries in a bidirectional layout:
// entry records packed forward, values packed backward, with free space
// between them for O(1) appends. Entry records include the key and
// its length, the HLC timestamp delta from the baseHLC, the length
// of the value, and the type of the value (local (<=64 bytes) or
// VPtr into LARGE.VLOG).
//
// note:
//
// THIS IS THE ONLY OVERWRITTEN IN PLACE ON-DISK DATA STRUCTURE
// IN YOGA DB. It was not in the original paper. We added it
// for update efficiency, after seeing very large Write
// Amplification with the original FlexSpace design.
//
// Here is the design strategy:
//
// "Hybrid In-Place Updates"
// FlexSpace mandates out-of-place updates to avoid random
// write penalties. However, on modern NVMe SSDs, random
// writes are much faster than they were on HDDs.
//
// How it works: If YogaDB detects an update where the new
// value's byte size is exactly the same as (or smaller than)
// the old value, we bypass the append-only log and overwrite
// the data in place at the existing physical offset.
//
// Trade-off: This completely eliminates space amplification
// for fixed-size updates, but we must ensure our write-ahead
// log (WAL) is rock solid to maintain crash consistency,
// as we are breaking the pure append-only paradigm.
//
//
//
// On-disk layout:
//
//  --------------------------------------------------------------------------
// |Header | Entry Records ->>>                              |free|<<- Values|Checksum|
// | 27B   | N x [keyLen valInfo entryVtyp? hlcDelta key]    |    |          | 4B   |
//  --------------------------------------------------------------------------
//
// Header (27 bytes):
//   [16] magic      slottedPageMagic (16-byte signature)
//   [1]  unsorted   uint8 - number of unsorted appended entries at end
//   [2]  count      uint16 LE - total number of KV entries
//   [8]  baseHLC    int64 BE - minimum HLC among all entries
//
// Entry Records (packed forward, one per entry):
//   [2] keyLen      uint16 LE - key length in bytes
//   [2] valInfo     uint16 LE - value descriptor:
//     0x0000        = live key with zero-length value and Vtyp == 0
//     0x0002..0x0042 = inline value length (valInfo - 2) and Vtyp == 0
//     0x8000        = live key with zero-length value and nonzero Vtyp
//     0x8002..0x8042 = inline value length (valInfo&^0x8000 - 2) and nonzero Vtyp
//     0xFFFD        = VPtr plus nonzero Vtyp
//     0xFFFE        = tombstone (0 value bytes)
//     0xFFFF        = VPtr with Vtyp == 0 (16 value bytes: 8B offset + 8B length)
//   [varint] entryVtyp - present for any live value with nonzero Vtyp.
//                        Encoded by encoding/binary.PutUvarint and decoded
//                        by encoding/binary.Uvarint.
//   [varint] HLC delta from baseHLC (uvarint, 1-10 bytes)
//   [keyLen] key bytes
//
// Values region: values packed contiguously from the back (before CRC).
//   VPtr entries store only the 16-byte VPtr. Nonzero Vtyp is always stored
//   in the entry record; Vtyp == 0 is elided.
//   Value[0] is closest to CRC, value[N-1] is closest to the entries.
//   Value[i] offset = totalSize - 4 - sum(valBytes[0..i])
//
// Checksum (4 bytes): covers bytes [0 .. totalSize-4).
//
// The interleaved entry record layout (slot+HLC+key together) enables
// O(1) appends: extend forward with a new entry record, extend backward
// with a new value. No data movement for existing entries.

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"strings"
	"unsafe"
)

// slottedPageMagic is a 16-byte signature at the start of
// every slotted page in KV.SLOT_BLOCKS.
// Derived from base64url("JFfXCmE-0VK1McB3uOIvlPQ3H8fxowydbRK0UddtmCkg")[:16].
var slottedPageMagic = [16]byte{
	0x24, 0x57, 0xd7, 0x0a, 0x61, 0x3e, 0xd1, 0x52,
	0xb5, 0x31, 0xc0, 0x77, 0xb8, 0xe2, 0x2f, 0x94,
}

// kv128ExtentMagic is a 16-byte signature written at the start of kv128-format
// extents in KV.SLOT_BLOCKS. Derived from base64url("xKts5aFDwMqctYg9tsZimUeKBkETaJZpe3SliPNMbqQc")[:16].
var kv128ExtentMagic = [16]byte{
	0xc4, 0xab, 0x6c, 0xe5, 0xa1, 0x43, 0xc0, 0xca,
	0x9c, 0xb5, 0x88, 0x3d, 0xb6, 0xc6, 0x62, 0x99,
}

const (
	// SLOTTED_PAGE_KB is the target page size for slotted page intervals.
	// Tune this for different workloads. Larger pages amortize overhead
	// better but increase rewrite cost. At 4 KB pages we are 2x faster at
	// load than pebble and 2x faster at read than Bolt. At 64 KB pages
	// our load time is the same as pebble, but we are 3x faster than Bolt.
	// See go test -v -tags memfs -run=xxx -bench Iter
	// And go test -v -tags memfs -run=xxx -bench BigRandomRWBatch
	//
	// 10 is a nice middle ground: 2x write vs Pebble,2x read vs Bolt. With tight splits (Config.PaddedSplits = false, the default).
	SLOTTED_PAGE_KB = 4 // 10:5.214 8:5.84 12:7.874 // up from 2 to 10 seems to help scans alot. 10: (9.984, 10.01, 9.817 ns/key); 2: (23.72 ns/key); 20:14.84 128: 4ns/key sequential scan, nice. 8: 5.347 ns/key. 4: very fast insert. 7.6 ns/key full scan. 32:4.473 ns/key. choice for now: keep at 4 for a litle balance between insert and scan through. but 64:4.168 ns/key, but random rw slows 2x.

	slottedPageMaxSize = SLOTTED_PAGE_KB * 1024 // e.g. 65536 bytes if we used 64 for SLOTTED_PAGE_KB

	// MAX_KEY_BYTES is the maximum key size in bytes that a slotted page
	// can hold. Derived from SLOTTED_PAGE_KB to ensure at least one key
	// always fits in a page.
	MAX_KEY_BYTES = SLOTTED_PAGE_KB * 512

	slottedPageMagicSize  = 16
	slottedPageHeaderSize = 27 // 16 magic + 1 unsorted + 2 count + 8 baseHLC
	slottedPageCRCSize    = 4

	// valInfo sentinels and flags
	slottedValInfoNilValue       = 0x0000 // live key, zero-length value, no Vtyp
	slottedValInfoInlineVtypFlag = 0x8000 // inline value carries a Uvarint nonzero Vtyp in the entry record
	slottedValInfoValueIsKey     = 0xFFFC // inline value bytes are identical to the key bytes, Vtyp == 0
	slottedValInfoVPtrWithVtyp   = 0xFFFD // VPtr with a Uvarint nonzero Vtyp in the entry record
	slottedValInfoTombstone      = 0xFFFE // deletion marker
	slottedValInfoVPtr           = 0xFFFF // value in VLOG, no Vtyp
)

func slottedPageChecksum(b []byte) uint32 {
	return crc32.Checksum(b, crc32cTable)
}

// slottedPageEncode encodes a sorted slice of KVs into a slotted page.
// Returns the encoded page bytes. The input kvs must be sorted by key.
func slottedPageEncode(kvs []KV) []byte {
	return slottedPageEncodeInto(kvs, 0, 0)
}

// slottedPageEncodeWithUnsorted encodes KVs with the given unsorted count in the header.
func slottedPageEncodeWithUnsorted(kvs []KV, unsorted uint8) []byte {
	return slottedPageEncodeInto(kvs, unsorted, 0)
}

// slottedPageEncodePadded encodes KVs into a fixed-size page of targetSize bytes.
// The page is zero-padded between the entry records and the values region.
// Panics if the encoded content exceeds targetSize.
func slottedPageEncodePadded(kvs []KV, targetSize int) []byte {
	return slottedPageEncodeInto(kvs, 0, targetSize)
}

// slottedPageEncodeInto is the common encoder. If targetSize > 0, the output is
// padded to exactly targetSize bytes. Otherwise, output is tight (no padding).
func slottedPageEncodeInto(kvs []KV, unsorted uint8, targetSize int) []byte {
	return slottedPageEncodeIntoBuffer(nil, kvs, unsorted, targetSize)
}

// slottedPageSizes returns a non-empty page's base HLC (the least)
// and the sizes of its entry records and of its values region. Each
// entry record = 2B keyLen + 2B valInfo + optional Uvarint Vtyp +
// varint(HLC delta) + keyLen bytes.
func slottedPageSizes(kvs []KV) (baseHLC HLC, totalEntriesSize, totalValsSize int) {
	baseHLC = kvs[0].Hlc
	for i := 1; i < len(kvs); i++ {
		if kvs[i].Hlc < baseHLC {
			baseHLC = kvs[i].Hlc
		}
	}
	for i := range kvs {
		totalEntriesSize += 4 + slottedEntryVtypBytes(kvs[i]) + uvarintLen64(uint64(kvs[i].Hlc-baseHLC)) + len(kvs[i].Key)
		totalValsSize += slottedValBytes(kvs[i])
	}
	return
}

// slottedPageEncodedLen is len(slottedPageEncode(kvs)), without
// encoding (or allocating) the page.
func slottedPageEncodedLen(kvs []KV) int {
	if len(kvs) == 0 {
		return 0
	}
	_, e, v := slottedPageSizes(kvs)
	return slottedPageHeaderSize + e + v + slottedPageCRCSize
}

func slottedPageEncodeIntoBuffer(dst []byte, kvs []KV, unsorted uint8, targetSize int) []byte {
	count := len(kvs)
	if count == 0 {
		if targetSize > 0 {
			// Empty padded page: header + CRC, zero-padded.
			buf := make([]byte, targetSize)
			copy(buf[0:slottedPageMagicSize], slottedPageMagic[:])
			// count=0, unsorted=0, baseHLC=0 - all zero is fine
			crcOff := targetSize - slottedPageCRCSize
			checksum := slottedPageChecksum(buf[:crcOff])
			binary.LittleEndian.PutUint32(buf[crcOff:], checksum)
			return buf
		}
		return nil
	}
	if count > 0xFFFF {
		panic(fmt.Sprintf("slottedPageEncode: too many KVs: %d", count))
	}

	baseHLC, totalEntriesSize, totalValsSize := slottedPageSizes(kvs)

	contentSize := slottedPageHeaderSize +
		totalEntriesSize +
		totalValsSize +
		slottedPageCRCSize

	totalSize := contentSize
	if targetSize > 0 {
		if contentSize > targetSize {
			// Content exceeds target - can happen transiently during flush
			// when HLC deltas are mixed (some entries updated, others not).
			// Encode tight (no padding); caller must handle the size mismatch.
			targetSize = 0
		} else {
			totalSize = targetSize
		}
	}

	var buf []byte
	reused := cap(dst) >= totalSize
	if reused {
		buf = dst[:totalSize]
	} else {
		buf = make([]byte, totalSize)
	}

	// --- Header ---
	copy(buf[0:slottedPageMagicSize], slottedPageMagic[:])
	buf[16] = unsorted
	binary.LittleEndian.PutUint16(buf[17:19], uint16(count))
	binary.BigEndian.PutUint64(buf[19:27], uint64(baseHLC))

	// --- Entry Records (forward) ---
	entryOff := slottedPageHeaderSize
	for i := 0; i < count; i++ {
		binary.LittleEndian.PutUint16(buf[entryOff:entryOff+2], uint16(len(kvs[i].Key)))
		vi := slottedValInfo(kvs[i])
		binary.LittleEndian.PutUint16(buf[entryOff+2:entryOff+4], vi)
		entryOff += 4
		if slottedValInfoHasEntryVtyp(vi) {
			entryOff += binary.PutUvarint(buf[entryOff:], kvs[i].Vtyp())
		}
		delta := uint64(kvs[i].Hlc - baseHLC)
		n := binary.PutUvarint(buf[entryOff:], delta)
		entryOff += n
		copy(buf[entryOff:], kvs[i].Key)
		entryOff += len(kvs[i].Key)
	}

	// --- Values Region (packed backward from CRC) ---
	// Value[0] is closest to CRC end, value[N-1] is farthest.
	valEnd := totalSize - slottedPageCRCSize // points past last value byte
	for i := 0; i < count; i++ {
		valEnd = slottedPutValBefore(buf, valEnd, kvs[i])
	}
	if reused {
		// A padded page's gap lies between the entry records and the
		// values; zero what the buffer last held there.
		clear(buf[entryOff:valEnd])
	}

	// --- CRC32C ---
	crcOff := totalSize - slottedPageCRCSize
	checksum := slottedPageChecksum(buf[:crcOff])
	binary.LittleEndian.PutUint32(buf[crcOff:], checksum)

	return buf
}

func slottedPageEncodeKnownSize(dst []byte, kvs []KV, baseHLC HLC, totalSize int) []byte {
	count := len(kvs)
	if count == 0 {
		return nil
	}
	if count > 0xFFFF {
		panic(fmt.Sprintf("slottedPageEncode: too many KVs: %d", count))
	}
	if totalSize < slottedPageHeaderSize+slottedPageCRCSize {
		panic(fmt.Sprintf("slottedPageEncodeKnownSize: invalid total size %d", totalSize))
	}
	var buf []byte
	if cap(dst) >= totalSize {
		buf = dst[:totalSize]
	} else {
		buf = make([]byte, totalSize)
	}

	copy(buf[0:slottedPageMagicSize], slottedPageMagic[:])
	buf[16] = 0
	binary.LittleEndian.PutUint16(buf[17:19], uint16(count))
	binary.BigEndian.PutUint64(buf[19:27], uint64(baseHLC))

	entryOff := slottedPageHeaderSize
	for i := 0; i < count; i++ {
		binary.LittleEndian.PutUint16(buf[entryOff:entryOff+2], uint16(len(kvs[i].Key)))
		vi := slottedValInfo(kvs[i])
		binary.LittleEndian.PutUint16(buf[entryOff+2:entryOff+4], vi)
		entryOff += 4
		if slottedValInfoHasEntryVtyp(vi) {
			entryOff += binary.PutUvarint(buf[entryOff:], kvs[i].Vtyp())
		}
		delta := uint64(kvs[i].Hlc - baseHLC)
		entryOff += binary.PutUvarint(buf[entryOff:], delta)
		copy(buf[entryOff:], kvs[i].Key)
		entryOff += len(kvs[i].Key)
	}

	valEnd := totalSize - slottedPageCRCSize
	for i := 0; i < count; i++ {
		valEnd = slottedPutValBefore(buf, valEnd, kvs[i])
	}
	if entryOff > valEnd {
		panic(fmt.Sprintf("slottedPageEncodeKnownSize: entry/value overlap entryOff=%d valEnd=%d total=%d", entryOff, valEnd, totalSize))
	}

	crcOff := totalSize - slottedPageCRCSize
	checksum := slottedPageChecksum(buf[:crcOff])
	binary.LittleEndian.PutUint32(buf[crcOff:], checksum)
	return buf
}

func slottedKVSmallInlineZeroVtyp(kv KV) bool {
	return kv.Vptr.Length <= vlogInlineThreshold &&
		kv.Vptr.Length != rawVlenTombstone &&
		kv.Vptr.Offset == 0 &&
		len(kv.Value) == int(kv.Vptr.Length)
}

func slottedKVEncodedSizeSmallInlineZeroVtyp(kv KV, baseHLC HLC) int {
	var hlcBuf [binary.MaxVarintLen64]byte
	delta := uint64(kv.Hlc - baseHLC)
	return 4 + binary.PutUvarint(hlcBuf[:], delta) + len(kv.Key) + slottedValBytes(kv)
}

func slottedKVEncodedSizeSmallInlineZeroVtypKnown(kv KV, baseHLC HLC) int {
	return 4 + uvarintLen64(uint64(kv.Hlc-baseHLC)) + len(kv.Key) + slottedValBytes(kv)
}

func slottedKVEncodedSizeSmallInlineZeroVtypValueIsKey(kv KV, baseHLC HLC) int {
	return 4 + uvarintLen64(uint64(kv.Hlc-baseHLC)) + len(kv.Key)
}

func uvarintLen64(x uint64) int {
	if x < 1<<7 {
		return 1
	}
	if x < 1<<14 {
		return 2
	}
	if x < 1<<21 {
		return 3
	}
	if x < 1<<28 {
		return 4
	}
	if x < 1<<35 {
		return 5
	}
	if x < 1<<42 {
		return 6
	}
	if x < 1<<49 {
		return 7
	}
	if x < 1<<56 {
		return 8
	}
	if x < 1<<63 {
		return 9
	}
	return 10
}

func varintLen64(x int64) int {
	ux := uint64(x) << 1
	if x < 0 {
		ux = ^ux
	}
	return uvarintLen64(ux)
}

func slottedPageEncodeKnownSizeSmallInlineZeroVtyp(dst []byte, kvs []KV, baseHLC HLC, totalSize int) []byte {
	count := len(kvs)
	if count == 0 {
		return nil
	}
	if count > 0xFFFF {
		panic(fmt.Sprintf("slottedPageEncode: too many KVs: %d", count))
	}
	if totalSize < slottedPageHeaderSize+slottedPageCRCSize {
		panic(fmt.Sprintf("slottedPageEncodeKnownSizeSmallInlineZeroVtyp: invalid total size %d", totalSize))
	}
	var buf []byte
	if cap(dst) >= totalSize {
		buf = dst[:totalSize]
	} else {
		buf = make([]byte, totalSize)
	}

	copy(buf[0:slottedPageMagicSize], slottedPageMagic[:])
	buf[16] = 0
	binary.LittleEndian.PutUint16(buf[17:19], uint16(count))
	binary.BigEndian.PutUint64(buf[19:27], uint64(baseHLC))

	entryOff := slottedPageHeaderSize
	for i := 0; i < count; i++ {
		kv := kvs[i]
		binary.LittleEndian.PutUint16(buf[entryOff:entryOff+2], uint16(len(kv.Key)))
		vi := uint16(slottedValInfoNilValue)
		if slottedInlineValueAliasesKey(kv) {
			vi = slottedValInfoValueIsKey
		} else if len(kv.Value) != 0 {
			vi = uint16(len(kv.Value) + 2)
		}
		binary.LittleEndian.PutUint16(buf[entryOff+2:entryOff+4], vi)
		entryOff += 4
		delta := uint64(kv.Hlc - baseHLC)
		entryOff += binary.PutUvarint(buf[entryOff:], delta)
		copy(buf[entryOff:], kv.Key)
		entryOff += len(kv.Key)
	}

	valEnd := totalSize - slottedPageCRCSize
	for i := 0; i < count; i++ {
		valEnd = slottedPutValBefore(buf, valEnd, kvs[i])
	}
	if entryOff > valEnd {
		panic(fmt.Sprintf("slottedPageEncodeKnownSizeSmallInlineZeroVtyp: entry/value overlap entryOff=%d valEnd=%d total=%d", entryOff, valEnd, totalSize))
	}

	crcOff := totalSize - slottedPageCRCSize
	checksum := slottedPageChecksum(buf[:crcOff])
	binary.LittleEndian.PutUint32(buf[crcOff:], checksum)
	return buf
}

func slottedPageEncodeKnownSizeSmallInlineZeroVtypValueIsKey(dst []byte, kvs []KV, baseHLC HLC, totalSize int) []byte {
	count := len(kvs)
	if count == 0 {
		return nil
	}
	if count > 0xFFFF {
		panic(fmt.Sprintf("slottedPageEncode: too many KVs: %d", count))
	}
	if totalSize < slottedPageHeaderSize+slottedPageCRCSize {
		panic(fmt.Sprintf("slottedPageEncodeKnownSizeSmallInlineZeroVtypValueIsKey: invalid total size %d", totalSize))
	}
	var buf []byte
	if cap(dst) >= totalSize {
		buf = dst[:totalSize]
	} else {
		buf = make([]byte, totalSize)
	}

	copy(buf[0:slottedPageMagicSize], slottedPageMagic[:])
	buf[16] = 0
	binary.LittleEndian.PutUint16(buf[17:19], uint16(count))
	binary.BigEndian.PutUint64(buf[19:27], uint64(baseHLC))

	entryOff := slottedPageHeaderSize
	valEnd := totalSize - slottedPageCRCSize
	for i := 0; i < count; i++ {
		kv := kvs[i]
		binary.LittleEndian.PutUint16(buf[entryOff:entryOff+2], uint16(len(kv.Key)))
		binary.LittleEndian.PutUint16(buf[entryOff+2:entryOff+4], slottedValInfoValueIsKey)
		entryOff += 4
		delta := uint64(kv.Hlc - baseHLC)
		entryOff += binary.PutUvarint(buf[entryOff:], delta)
		copy(buf[entryOff:], kv.Key)
		entryOff += len(kv.Key)
	}
	if entryOff > valEnd {
		panic(fmt.Sprintf("slottedPageEncodeKnownSizeSmallInlineZeroVtypValueIsKey: entry/value overlap entryOff=%d valEnd=%d total=%d", entryOff, valEnd, totalSize))
	}

	crcOff := totalSize - slottedPageCRCSize
	checksum := slottedPageChecksum(buf[:crcOff])
	binary.LittleEndian.PutUint32(buf[crcOff:], checksum)
	return buf
}

// slottedPageDecode decodes a slotted page into a slice of KVs.
// Returns the decoded KVs and the total bytes consumed, or an error.
func slottedPageDecode(src []byte) ([]KV, int, error) {
	if len(src) < slottedPageHeaderSize+slottedPageCRCSize {
		return nil, 0, fmt.Errorf("slotted page: too short (%d bytes)", len(src))
	}
	if !slottedPageHasMagic(src) {
		return nil, 0, fmt.Errorf("slotted page: bad magic %x", src[:min(len(src), slottedPageMagicSize)])
	}

	count := int(binary.LittleEndian.Uint16(src[17:19]))
	baseHLC := HLC(binary.BigEndian.Uint64(src[19:27]))

	if count == 0 {
		// For padded pages, consume the entire buffer.
		consumed := slottedPageHeaderSize + slottedPageCRCSize
		if len(src) > consumed {
			consumed = len(src)
		}
		return nil, consumed, nil
	}

	// Scan entry records to extract keys, keyLens, valInfos, and HLC deltas.
	type entryMeta struct {
		keyLen    uint16
		valInfo   uint16
		entryVtyp uint64
		hlc       HLC
		keyOff    int // offset of key bytes within src
	}
	entries := make([]entryMeta, count)

	off := slottedPageHeaderSize
	totalValsSize := 0
	for i := 0; i < count; i++ {
		if off+4 > len(src) {
			return nil, 0, fmt.Errorf("slotted page: truncated entry record %d at offset %d", i, off)
		}
		entries[i].keyLen = binary.LittleEndian.Uint16(src[off : off+2])
		entries[i].valInfo = binary.LittleEndian.Uint16(src[off+2 : off+4])
		off += 4
		if slottedValInfoHasEntryVtyp(entries[i].valInfo) {
			entryVtyp, n, err := slottedDecodeEntryVtyp(src[off:], i)
			if err != nil {
				return nil, 0, err
			}
			entries[i].entryVtyp = entryVtyp
			off += n
		}

		delta, n := binary.Uvarint(src[off:])
		if n <= 0 {
			return nil, 0, fmt.Errorf("slotted page: bad HLC delta at entry %d", i)
		}
		entries[i].hlc = baseHLC + HLC(delta)
		off += n

		kl := int(entries[i].keyLen)
		if off+kl > len(src) {
			return nil, 0, fmt.Errorf("slotted page: truncated key at entry %d", i)
		}
		entries[i].keyOff = off
		off += kl

		totalValsSize += slottedValInfoToLen(entries[i].valInfo)
	}

	// Total content size = entries region end + values + checksum (no padding).
	entriesEnd := off
	tightSize := entriesEnd + totalValsSize + slottedPageCRCSize

	if len(src) < tightSize {
		return nil, 0, fmt.Errorf("slotted page: truncated (%d < %d)", len(src), tightSize)
	}

	// Verify checksum. Try tight layout first; if that fails and the buffer is
	// larger (padded page), try the checksum at the end of the full buffer.
	totalSize := tightSize
	crcOff := totalSize - slottedPageCRCSize
	storedCRC := binary.LittleEndian.Uint32(src[crcOff : crcOff+4])
	if storedCRC != slottedPageChecksum(src[:crcOff]) {
		// Try padded layout: checksum and values at end of full buffer.
		if len(src) > tightSize {
			paddedSize := len(src)
			paddedCRCOff := paddedSize - slottedPageCRCSize
			paddedStoredCRC := binary.LittleEndian.Uint32(src[paddedCRCOff : paddedCRCOff+4])
			if paddedStoredCRC == slottedPageChecksum(src[:paddedCRCOff]) {
				totalSize = paddedSize
				crcOff = paddedCRCOff
			} else {
				return nil, 0, fmt.Errorf("slotted page: checksum mismatch (stored %08x)", storedCRC)
			}
		} else {
			return nil, 0, fmt.Errorf("slotted page: checksum mismatch (stored %08x)", storedCRC)
		}
	}

	// Build KV slice.
	kvs := make([]KV, count)
	for i := 0; i < count; i++ {
		kl := int(entries[i].keyLen)
		kvs[i].Key = string(src[entries[i].keyOff : entries[i].keyOff+kl])
		kvs[i].Hlc = entries[i].hlc
	}

	// Decode values (packed backward from CRC).
	valEnd := crcOff
	for i := 0; i < count; i++ {
		vl := slottedValInfoToLen(entries[i].valInfo)
		valStart := valEnd - vl
		slottedDecodeValueInto(&kvs[i], src[valStart:valEnd], entries[i].valInfo, entries[i].entryVtyp)
		valEnd = valStart
	}

	return kvs, totalSize, nil
}

// slottedDecodeValueInto fills kv's value fields (Value, Vptr) from one
// entry's valInfo, entryVtyp, and value bytes val (len == slottedValInfoToLen).
// kv.Key must already be set. Shared by slottedPageDecode and slottedPageFind
// so the whole-page and in-place paths cannot diverge.
func slottedDecodeValueInto(kv *KV, val []byte, valInfo uint16, entryVtyp uint64) {
	switch slottedValInfoBase(valInfo) {
	case slottedValInfoTombstone:
		// tombstone: mark with sentinel, Value stays nil
		kv.Vptr.Length = rawVlenTombstone
	case slottedValInfoNilValue:
		// live key, zero-length value: Value stays nil, Vptr stays zero
		kv.Vptr.Offset = entryVtyp
	case slottedValInfoValueIsKey:
		kv.Vptr.Length = uint64(len(kv.Key))
		kv.Value = []byte(kv.Key)
	case slottedValInfoVPtr:
		kv.Vptr = decodeVPtr(val[:vptrSize])
	case slottedValInfoVPtrWithVtyp:
		kv.Vptr = decodeVPtr(val[:vptrSize])
		kv.Value = make([]byte, 8)
		putUint64(kv.Value, entryVtyp)
	default:
		kv.Vptr.Offset = entryVtyp
		kv.Vptr.Length = uint64(len(val))
		kv.Value = make([]byte, len(val))
		copy(kv.Value, val)
	}
}

// slottedPageFind looks up key in a slotted page without decoding the whole
// page: it walks the entry records in place (no per-entry allocation),
// verifies the page checksum exactly as slottedPageDecode does, and
// materializes only the matching KV. Duplicate keys (from unsorted appends)
// resolve as the cache loader resolves them (intervalCacheDedup): highest
// HLC wins, and the earliest entry wins ties. The returned KV's Key is the
// caller's key string. A tombstone match is returned with found == true;
// callers check isTombstone().
//
// Entry records are variable-length and value offsets are cumulative, so a
// binary search over the records is not possible without a slot directory;
// the walk is a cheap linear scan over at most a few hundred small records.
func slottedPageFind(src []byte, key string) (kv KV, found bool, err error) {
	if len(src) < slottedPageHeaderSize+slottedPageCRCSize {
		return KV{}, false, fmt.Errorf("slotted page: too short (%d bytes)", len(src))
	}
	if !slottedPageHasMagic(src) {
		return KV{}, false, fmt.Errorf("slotted page: bad magic %x", src[:min(len(src), slottedPageMagicSize)])
	}
	count := int(binary.LittleEndian.Uint16(src[17:19]))
	if count == 0 {
		return KV{}, false, nil
	}
	baseHLC := HLC(binary.BigEndian.Uint64(src[19:27]))

	best := -1
	var bestHLC HLC
	var bestValInfo uint16
	var bestVtyp uint64
	bestValsBefore := 0 // sum of value bytes of entries before best

	off := slottedPageHeaderSize
	totalValsSize := 0
	for i := 0; i < count; i++ {
		if off+4 > len(src) {
			return KV{}, false, fmt.Errorf("slotted page: truncated entry record %d at offset %d", i, off)
		}
		kl := int(binary.LittleEndian.Uint16(src[off : off+2]))
		valInfo := binary.LittleEndian.Uint16(src[off+2 : off+4])
		off += 4
		var entryVtyp uint64
		if slottedValInfoHasEntryVtyp(valInfo) {
			v, n, err := slottedDecodeEntryVtyp(src[off:], i)
			if err != nil {
				return KV{}, false, err
			}
			entryVtyp = v
			off += n
		}
		delta, n := binary.Uvarint(src[off:])
		if n <= 0 {
			return KV{}, false, fmt.Errorf("slotted page: bad HLC delta at entry %d", i)
		}
		off += n
		if off+kl > len(src) {
			return KV{}, false, fmt.Errorf("slotted page: truncated key at entry %d", i)
		}
		if kl == len(key) && string(src[off:off+kl]) == key { // no allocation
			hlc := baseHLC + HLC(delta)
			if best < 0 || hlc > bestHLC {
				best, bestHLC, bestValInfo, bestVtyp, bestValsBefore = i, hlc, valInfo, entryVtyp, totalValsSize
			}
		}
		off += kl
		totalValsSize += slottedValInfoToLen(valInfo)
	}

	tightSize := off + totalValsSize + slottedPageCRCSize
	if len(src) < tightSize {
		return KV{}, false, fmt.Errorf("slotted page: truncated (%d < %d)", len(src), tightSize)
	}
	crcOff := tightSize - slottedPageCRCSize
	if binary.LittleEndian.Uint32(src[crcOff:crcOff+4]) != slottedPageChecksum(src[:crcOff]) {
		// Padded layout: values and checksum sit at the end of the buffer.
		storedCRC := binary.LittleEndian.Uint32(src[crcOff : crcOff+4])
		if len(src) <= tightSize {
			return KV{}, false, fmt.Errorf("slotted page: checksum mismatch (stored %08x)", storedCRC)
		}
		crcOff = len(src) - slottedPageCRCSize
		if binary.LittleEndian.Uint32(src[crcOff:crcOff+4]) != slottedPageChecksum(src[:crcOff]) {
			return KV{}, false, fmt.Errorf("slotted page: checksum mismatch (stored %08x)", storedCRC)
		}
	}
	if best < 0 {
		return KV{}, false, nil
	}
	valEnd := crcOff - bestValsBefore
	valStart := valEnd - slottedValInfoToLen(bestValInfo)
	kv.Key = key
	kv.Hlc = bestHLC
	slottedDecodeValueInto(&kv, src[valStart:valEnd], bestValInfo, bestVtyp)
	return kv, true, nil
}

// slottedPageHasMagic checks if src starts with the 16-byte slotted page magic.
func slottedPageHasMagic(src []byte) bool {
	if len(src) < slottedPageMagicSize {
		return false
	}
	for i := 0; i < slottedPageMagicSize; i++ {
		if src[i] != slottedPageMagic[i] {
			return false
		}
	}
	return true
}

// slottedPageIsSlotted checks if the data at src starts with a slotted page.
func slottedPageIsSlotted(src []byte) bool {
	return slottedPageHasMagic(src)
}

// kv128HasMagic checks if src starts with the 16-byte kv128 extent magic.
func kv128HasMagic(src []byte) bool {
	if len(src) < slottedPageMagicSize {
		return false
	}
	for i := 0; i < slottedPageMagicSize; i++ {
		if src[i] != kv128ExtentMagic[i] {
			return false
		}
	}
	return true
}

// slottedValInfo returns the valInfo uint16 for a KV entry.
func slottedValInfo(kv KV) uint16 {
	if kv.isTombstone() {
		return slottedValInfoTombstone
	}
	if kv.HasVPtr() {
		if kv.Vtyp() != 0 {
			return slottedValInfoVPtrWithVtyp
		}
		return slottedValInfoVPtr
	}
	var vi uint16
	if len(kv.Value) == 0 {
		vi = slottedValInfoNilValue
	} else if kv.Vptr.Offset == 0 && slottedInlineValueAliasesKey(kv) {
		vi = slottedValInfoValueIsKey
	} else {
		vi = uint16(len(kv.Value) + 2)
	}
	if kv.Vptr.Offset != 0 {
		vi |= slottedValInfoInlineVtypFlag
	}
	return vi
}

func slottedValInfoHasInlineVtyp(vi uint16) bool {
	switch vi {
	case slottedValInfoValueIsKey, slottedValInfoTombstone, slottedValInfoVPtr, slottedValInfoVPtrWithVtyp:
		return false
	default:
		return vi&slottedValInfoInlineVtypFlag != 0
	}
}

func slottedValInfoHasEntryVtyp(vi uint16) bool {
	return vi == slottedValInfoVPtrWithVtyp || slottedValInfoHasInlineVtyp(vi)
}

func slottedValInfoBase(vi uint16) uint16 {
	if slottedValInfoHasInlineVtyp(vi) {
		return vi &^ slottedValInfoInlineVtypFlag
	}
	return vi
}

func slottedEntryVtypBytes(kv KV) int {
	vtyp := kv.Vtyp()
	if kv.isTombstone() || vtyp == 0 {
		return 0
	}
	return slottedUvarintLen(vtyp)
}

func slottedUvarintLen(v uint64) int {
	var buf [binary.MaxVarintLen64]byte
	return binary.PutUvarint(buf[:], v)
}

func slottedDecodeEntryVtyp(src []byte, entry int) (uint64, int, error) {
	vtyp, n := binary.Uvarint(src)
	if n == 0 {
		return 0, 0, fmt.Errorf("slotted page: truncated entry vtyp at entry %d", entry)
	}
	if n < 0 {
		return 0, 0, fmt.Errorf("slotted page: overflow entry vtyp at entry %d", entry)
	}
	if vtyp == 0 {
		return 0, 0, fmt.Errorf("slotted page: zero entry vtyp at entry %d with nonzero-vtyp descriptor", entry)
	}
	return vtyp, n, nil
}

// slottedValBytes returns the number of value bytes stored for a KV.
func slottedValBytes(kv KV) int {
	if kv.isTombstone() {
		return 0
	}
	if kv.HasVPtr() {
		return vptrSize
	}
	if kv.Vptr.Offset == 0 && slottedInlineValueAliasesKey(kv) {
		return 0
	}
	return len(kv.Value)
}

// slottedPutValBefore writes kv's stored value bytes (as
// slottedValBytesOf gives them) so that they end at buf[valEnd], and
// returns where they start. A VPtr is encoded in place, so encoding a
// page does not allocate per VLOG value.
func slottedPutValBefore(buf []byte, valEnd int, kv KV) int {
	if !kv.isTombstone() && kv.HasVPtr() {
		valStart := valEnd - vptrSize
		kv.Vptr.encode(buf[valStart:valEnd])
		return valStart
	}
	vb := slottedValBytesOf(kv)
	valStart := valEnd - len(vb)
	copy(buf[valStart:], vb)
	return valStart
}

// slottedValBytesOf returns the raw value bytes to store for a KV.
func slottedValBytesOf(kv KV) []byte {
	if kv.isTombstone() {
		return nil
	}
	if kv.HasVPtr() {
		var buf [vptrSize]byte
		kv.Vptr.encode(buf[:])
		return buf[:]
	}
	if kv.Vptr.Offset == 0 && slottedInlineValueAliasesKey(kv) {
		return nil
	}
	return kv.Value
}

// slottedInlineValueAliasesKey reports whether an inline value can use the
// compact slottedValInfoValueIsKey encoding (value bytes omitted on disk).
// The value need not share memory with the key: equal bytes suffice.
// Comparing by content (not just pointer identity) matters because
// slottedPageDecode materializes ValueIsKey values as separate copies; a
// pointer-only check would expand every compact entry to full value bytes
// on any page rewrite (VacuumKV, flush merges), bloating value==key data.
func slottedInlineValueAliasesKey(kv KV) bool {
	if len(kv.Value) == 0 || len(kv.Value) != len(kv.Key) {
		return false
	}
	if unsafe.StringData(kv.Key) == unsafe.SliceData(kv.Value) {
		return true
	}
	return string(kv.Value) == kv.Key // compiler avoids allocating here
}

// slottedPageFirstKey extracts the first key from a slotted page without
// fully decoding it. Used by recovery to reconstruct anchor keys.
func slottedPageFirstKey(src []byte) (string, bool) {
	// Need at least header + first entry's 4B slot header.
	if len(src) < slottedPageHeaderSize+4 {
		return "", false
	}
	if !slottedPageHasMagic(src) {
		return "", false
	}
	count := int(binary.LittleEndian.Uint16(src[17:19]))
	if count == 0 {
		return "", false
	}
	off := slottedPageHeaderSize
	keyLen := int(binary.LittleEndian.Uint16(src[off : off+2]))
	valInfo := binary.LittleEndian.Uint16(src[off+2 : off+4])
	off += 4 // skip keyLen + valInfo
	if slottedValInfoHasEntryVtyp(valInfo) {
		_, n, err := slottedDecodeEntryVtyp(src[off:], 0)
		if err != nil {
			return "", false
		}
		off += n
	}
	// Skip HLC delta varint.
	_, n := binary.Uvarint(src[off:])
	if n <= 0 {
		return "", false
	}
	off += n
	if off+keyLen > len(src) {
		return "", false
	}
	return string(src[off : off+keyLen]), true
}

// slottedValInfoToLen returns the number of value bytes for a valInfo.
func slottedValInfoToLen(vi uint16) int {
	if vi == slottedValInfoNilValue || vi == slottedValInfoValueIsKey || vi == slottedValInfoTombstone {
		return 0
	}
	if vi == slottedValInfoVPtr {
		return vptrSize
	}
	if vi == slottedValInfoVPtrWithVtyp {
		return vptrSize
	}
	base := slottedValInfoBase(vi)
	if base == slottedValInfoNilValue {
		return 0
	}
	if base < 2 {
		return 0
	}
	return int(base - 2)
}

// slottedPageUnsorted returns the unsorted count from a slotted page header.
func slottedPageUnsorted(src []byte) uint8 {
	if len(src) < slottedPageHeaderSize {
		return 0
	}
	return src[16]
}

// slottedPageComputeSize returns the encoded size of a slotted page for the given KVs.
func slottedPageComputeSize(kvs []KV) int {
	if len(kvs) == 0 {
		return 0
	}
	var hlcBuf [binary.MaxVarintLen64]byte
	baseHLC := kvs[0].Hlc
	for i := 1; i < len(kvs); i++ {
		if kvs[i].Hlc < baseHLC {
			baseHLC = kvs[i].Hlc
		}
	}
	totalEntriesSize := 0
	totalValsSize := 0
	for i := 0; i < len(kvs); i++ {
		delta := uint64(kvs[i].Hlc - baseHLC)
		varintLen := binary.PutUvarint(hlcBuf[:], delta)
		totalEntriesSize += 4 + slottedEntryVtypBytes(kvs[i]) + varintLen + len(kvs[i].Key)
		totalValsSize += slottedValBytes(kvs[i])
	}
	return slottedPageHeaderSize + totalEntriesSize + totalValsSize + slottedPageCRCSize
}

// slottedPageWouldFit returns true if adding newKV to the existing kvs
// (with one entry possibly replaced at replaceIdx, or -1 for insert) would
// still fit within targetSize bytes.
func slottedPageWouldFit(kvs []KV, count int, newKV KV, replaceIdx int, targetSize int) bool {
	var hlcBuf [binary.MaxVarintLen64]byte

	// Compute baseHLC considering all entries including newKV.
	baseHLC := newKV.Hlc
	for i := 0; i < count; i++ {
		if i == replaceIdx {
			continue // will be replaced by newKV
		}
		if kvs[i].Hlc < baseHLC {
			baseHLC = kvs[i].Hlc
		}
	}

	totalEntriesSize := 0
	totalValsSize := 0

	for i := 0; i < count; i++ {
		kv := kvs[i]
		if i == replaceIdx {
			kv = newKV // use replacement
		}
		delta := uint64(kv.Hlc - baseHLC)
		varintLen := binary.PutUvarint(hlcBuf[:], delta)
		totalEntriesSize += 4 + slottedEntryVtypBytes(kv) + varintLen + len(kv.Key)
		totalValsSize += slottedValBytes(kv)
	}
	if replaceIdx < 0 {
		// inserting new entry (not replacing)
		delta := uint64(newKV.Hlc - baseHLC)
		varintLen := binary.PutUvarint(hlcBuf[:], delta)
		totalEntriesSize += 4 + slottedEntryVtypBytes(newKV) + varintLen + len(newKV.Key)
		totalValsSize += slottedValBytes(newKV)
	}

	contentSize := slottedPageHeaderSize + totalEntriesSize + totalValsSize + slottedPageCRCSize
	return contentSize <= targetSize
}

func slottedKVEncodedSize(kv KV, baseHLC HLC) int {
	var hlcBuf [binary.MaxVarintLen64]byte
	delta := uint64(kv.Hlc - baseHLC)
	varintLen := binary.PutUvarint(hlcBuf[:], delta)
	return 4 + slottedEntryVtypBytes(kv) + varintLen + len(kv.Key) + slottedValBytes(kv)
}

func intervalCacheEntrySlottedKVsSize(kvs []KV, baseHLC HLC) int {
	size := slottedPageHeaderSize + slottedPageCRCSize
	for i := range kvs {
		size += slottedKVEncodedSize(kvs[i], baseHLC)
	}
	return size
}

func intervalCacheEntrySlottedKVsSizeSmallInlineZeroVtyp(kvs []KV, baseHLC HLC) int {
	size := slottedPageHeaderSize + slottedPageCRCSize
	for i := range kvs {
		size += slottedKVEncodedSizeSmallInlineZeroVtypKnown(kvs[i], baseHLC)
	}
	return size
}

func intervalCacheEntrySlottedKVsSizeSmallInlineZeroVtypValueIsKey(kvs []KV, baseHLC HLC) int {
	size := slottedPageHeaderSize + slottedPageCRCSize
	for i := range kvs {
		size += slottedKVEncodedSizeSmallInlineZeroVtypValueIsKey(kvs[i], baseHLC)
	}
	return size
}

func intervalCacheEntrySlottedSize(fce *intervalCacheEntry) int {
	if fce.slotValid {
		return fce.slotSize
	}
	if fce.count == 0 {
		fce.baseHLC = 0
		fce.slotSize = slottedPageHeaderSize + slottedPageCRCSize
		fce.slotValid = true
		return fce.slotSize
	}
	baseHLC := fce.kvs[0].Hlc
	for i := 1; i < fce.count; i++ {
		if fce.kvs[i].Hlc < baseHLC {
			baseHLC = fce.kvs[i].Hlc
		}
	}
	size := intervalCacheEntrySlottedKVsSize(fce.kvs[:fce.count], baseHLC)
	fce.baseHLC = baseHLC
	fce.slotSize = size
	fce.slotValid = true
	return size
}

func intervalCacheEntryWouldFit(fce *intervalCacheEntry, newKV KV, replaceIdx int, targetSize int) bool {
	if replaceIdx >= 0 {
		return slottedPageWouldFit(fce.kvs, fce.count, newKV, replaceIdx, targetSize)
	}
	size := intervalCacheEntrySlottedSize(fce)
	if fce.count == 0 || newKV.Hlc < fce.baseHLC {
		fce.slotValid = false
		return slottedPageWouldFit(fce.kvs, fce.count, newKV, replaceIdx, targetSize)
	}
	return size+slottedKVEncodedSize(newKV, fce.baseHLC) <= targetSize
}

// slottedPageDump returns a human-readable multi-line string describing the
// structure of a raw slotted page buffer. Useful for debugging.
func slottedPageDump(src []byte) string {
	return slottedPageDumpImpl(src, nil)
}

// slottedPageDumpWithVLog is like slottedPageDump but also follows VPtr entries
// and prints the resolved value bytes from the given valueLog (VLOG file).
// If vlog is nil, behaves identically to slottedPageDump.
func slottedPageDumpWithVLog(src []byte, vlog *valueLog) string {
	return slottedPageDumpImpl(src, vlog)
}

func slottedPageDumpImpl(src []byte, vlog *valueLog) string {
	var b strings.Builder
	totalSize := len(src)

	if totalSize < slottedPageHeaderSize+slottedPageCRCSize {
		fmt.Fprintf(&b, "SlottedPage [%dB] ERROR: too short\n", totalSize)
		return b.String()
	}
	if !slottedPageHasMagic(src) {
		fmt.Fprintf(&b, "SlottedPage [%dB] ERROR: bad magic %x\n", totalSize, src[:min(totalSize, slottedPageMagicSize)])
		return b.String()
	}

	unsorted := src[16]
	count := int(binary.LittleEndian.Uint16(src[17:19]))
	baseHLC := HLC(binary.BigEndian.Uint64(src[19:27]))

	// Verify checksum (try tight first, then padded).
	crcStatus := "OK"
	crcOff := -1
	// We need to scan entries to find tight size, but also want checksum status in the header.
	// Do a quick checksum check at the end of the full buffer (works for both padded and tight).
	{
		off := totalSize - slottedPageCRCSize
		stored := binary.LittleEndian.Uint32(src[off : off+4])
		if stored == slottedPageChecksum(src[:off]) {
			crcOff = off
		}
	}
	// If that failed and buffer might be tight, update after scanning entries.

	fmt.Fprintf(&b, "SlottedPage [%dB] count=%d unsorted=%d baseHLC=%d", totalSize, count, unsorted, baseHLC)

	if count == 0 {
		if crcOff >= 0 {
			fmt.Fprintf(&b, " Checksum=OK\n")
		} else {
			fmt.Fprintf(&b, " Checksum=INVALID\n")
		}
		return b.String()
	}

	// Scan entry records.
	type entryInfo struct {
		keyLen    uint16
		valInfo   uint16
		entryVtyp uint64
		hlc       HLC
		keyOff    int
	}
	entries := make([]entryInfo, 0, count)
	off := slottedPageHeaderSize
	totalValsSize := 0
	scanOK := true
	for i := 0; i < count; i++ {
		if off+4 > totalSize {
			scanOK = false
			break
		}
		var e entryInfo
		e.keyLen = binary.LittleEndian.Uint16(src[off : off+2])
		e.valInfo = binary.LittleEndian.Uint16(src[off+2 : off+4])
		off += 4
		if slottedValInfoHasEntryVtyp(e.valInfo) {
			entryVtyp, n, err := slottedDecodeEntryVtyp(src[off:], i)
			if err != nil {
				scanOK = false
				break
			}
			e.entryVtyp = entryVtyp
			off += n
		}
		delta, n := binary.Uvarint(src[off:])
		if n <= 0 {
			scanOK = false
			break
		}
		e.hlc = baseHLC + HLC(delta)
		off += n
		if off+int(e.keyLen) > totalSize {
			scanOK = false
			break
		}
		e.keyOff = off
		off += int(e.keyLen)
		totalValsSize += slottedValInfoToLen(e.valInfo)
		entries = append(entries, e)
	}
	entriesEnd := off

	// Now try tight checksum if full-buffer checksum failed.
	if crcOff < 0 && scanOK {
		tightSize := entriesEnd + totalValsSize + slottedPageCRCSize
		if tightSize <= totalSize {
			tOff := tightSize - slottedPageCRCSize
			stored := binary.LittleEndian.Uint32(src[tOff : tOff+4])
			if stored == slottedPageChecksum(src[:tOff]) {
				crcOff = tOff
				crcStatus = "OK"
			}
		}
	}
	if crcOff < 0 {
		crcStatus = "INVALID"
	}

	fmt.Fprintf(&b, " Checksum=%s\n", crcStatus)

	// Determine values region start.
	valRegionEnd := totalSize - slottedPageCRCSize
	if crcOff >= 0 {
		valRegionEnd = crcOff
	}
	valRegionStart := valRegionEnd - totalValsSize

	// Entry table.
	entriesSize := entriesEnd - slottedPageHeaderSize
	fmt.Fprintf(&b, "  Entries (%dB from offset %d):\n", entriesSize, slottedPageHeaderSize)
	for i, e := range entries {
		key := string(src[e.keyOff : e.keyOff+int(e.keyLen)])
		if len(key) > 40 {
			key = key[:37] + "..."
		}
		delta := e.hlc - baseHLC

		var valDesc string
		baseValInfo := slottedValInfoBase(e.valInfo)
		switch {
		case baseValInfo == slottedValInfoNilValue:
			valDesc = "zero-length"
		case baseValInfo == slottedValInfoValueIsKey:
			valDesc = "value-is-key"
		case baseValInfo == slottedValInfoTombstone:
			valDesc = "tombstone"
		case baseValInfo == slottedValInfoVPtr:
			// Try to decode the VPtr if we have the values region.
			valDesc = "vptr"
			// We'd need to compute this entry's value offset to show details,
			// so do a forward scan of value sizes.
		case baseValInfo == slottedValInfoVPtrWithVtyp:
			valDesc = "vptr"
		default:
			valDesc = fmt.Sprintf("val=%dB", slottedValInfoToLen(e.valInfo))
		}
		if slottedValInfoHasEntryVtyp(e.valInfo) && e.entryVtyp != 0 {
			valDesc += fmt.Sprintf(" vtyp=%d", e.entryVtyp)
		}

		// For vptr entries, try to show offset/length and optionally resolve value.
		if (baseValInfo == slottedValInfoVPtr || baseValInfo == slottedValInfoVPtrWithVtyp) && scanOK {
			// Compute this entry's value position by summing preceding value sizes.
			vEnd := valRegionEnd
			for j := 0; j <= i; j++ {
				vEnd -= slottedValInfoToLen(entries[j].valInfo)
			}
			vStart := vEnd // vEnd is now start of entry i's value
			vLen := slottedValInfoToLen(e.valInfo)
			if vStart >= 0 && vStart+vLen <= totalSize {
				vp := decodeVPtr(src[vStart : vStart+vptrSize])
				valDesc = fmt.Sprintf("vptr(off=%d,len=%d)", vp.Offset, vp.Length)
				if baseValInfo == slottedValInfoVPtrWithVtyp {
					valDesc += fmt.Sprintf(" vtyp=%d", e.entryVtyp)
				}
				if vlog != nil {
					const x = true
					data, err := vlog.read(vp)
					if err != nil {
						valDesc += fmt.Sprintf(" ERR:%s", err)
					} else {
						preview := string(data)
						if len(preview) > 68 {
							preview = preview[:65] + "..."
						}
						valDesc += fmt.Sprintf(" => %dB %q", len(data), preview)
					}
				}
			}
		}

		fmt.Fprintf(&b, "    [%02d] key=%-42q %s  hlc=%d (+%d)\n", i, key, valDesc, e.hlc, delta)
	}
	if !scanOK {
		fmt.Fprintf(&b, "    ... (truncated, scan error)\n")
	}

	// Space summary.
	freeSpace := valRegionStart - entriesEnd
	if freeSpace < 0 {
		freeSpace = 0
	}
	utilPct := 100.0 * float64(totalSize-freeSpace) / float64(totalSize)
	fmt.Fprintf(&b, "  Values (%dB before CRC at offset %d):\n", totalValsSize, valRegionEnd)
	fmt.Fprintf(&b, "  Free: %dB (%.1f%% utilization of %dB)\n", freeSpace, utilPct, totalSize)

	return b.String()
}
