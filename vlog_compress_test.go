package yogadb

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"path/filepath"
	"testing"
)

// repeatTail64 is like the benchmark's repeat_tail64 values: a short JSON
// pattern repeated, then 64 random bytes.
func repeatTail64(rng *rand.Rand, n int) []byte {
	pat := []byte(`{"key":"value","active":true}`)
	b := make([]byte, n)
	for i := 0; i < n; {
		i += copy(b[i:], pat)
	}
	rng.Read(b[n-64:])
	return b
}

func randomBytes(rng *rand.Rand, n int) []byte {
	b := make([]byte, n)
	rng.Read(b)
	return b
}

// A VLOG entry header records how its value bytes are stored: the codec
// byte and the stored size. Compressible values are stored compressed
// (minlz, level Fastest) and incompressible ones raw.
func TestVLOGCompress_HeaderRecordsCodecAndStoredSize(t *testing.T) {
	for _, codec := range []CompressCodec{CompressMinLZFast, CompressS2} {
		t.Run(fmt.Sprint(codec), func(t *testing.T) { testVLOGHeaderRecordsCodec(t, codec) })
	}
}

func testVLOGHeaderRecordsCodec(t *testing.T, codec CompressCodec) {
	fs, dir := newTestFS(t)
	vl, err := openValueLog(filepath.Join(dir, "VLOG"), fs)
	panicOn(err)
	defer vl.close()
	if vl.codec != vlogDefaultCodec {
		t.Fatalf("codec = %d, want the default %d", vl.codec, vlogDefaultCodec)
	}
	vl.codec = codec
	rng := rand.New(rand.NewSource(1))
	n := bigLen(256) // a VLOG value: 256 bytes at the default threshold
	comp := repeatTail64(rng, n)
	raw := randomBytes(rng, n)
	vpC, err := vl.append(comp, HLC(1))
	panicOn(err)
	vpR, err := vl.append(raw, HLC(2))
	panicOn(err)
	panicOn(vl.flushBuf())

	hdr := make([]byte, vlogEntryHeaderSize)
	panicOn(vl.readAt(hdr, int64(vpC.Offset), "test"))
	h, err := parseVLOGHeader(hdr, vpC)
	panicOn(err)
	if h.codec != codec || CompressCodec(binary.LittleEndian.Uint16(hdr[vlogHdrCodec:])) != codec {
		t.Fatalf("compressible value: codec %d, want %d", h.codec, codec)
	}
	if h.stored >= uint64(n*200/256) || h.stored == 0 {
		t.Fatalf("compressible %dB value stored in %d bytes, want < %d", n, h.stored, n*200/256)
	}
	if vpR.Offset != vpC.Offset+uint64(vlogEntryHeaderSize)+h.stored {
		t.Fatalf("next entry at %d, want right after the stored bytes (%d)", vpR.Offset, vpC.Offset+uint64(vlogEntryHeaderSize)+h.stored)
	}
	if got := binary.LittleEndian.Uint64(hdr[vlogHdrLen:]); got != uint64(n) {
		t.Fatalf("header value length %d, want the uncompressed %d", got, n)
	}

	panicOn(vl.readAt(hdr, int64(vpR.Offset), "test"))
	h, err = parseVLOGHeader(hdr, vpR)
	panicOn(err)
	if h.codec != CompressNone || h.stored != uint64(n) {
		t.Fatalf("random value: codec %d stored %d, want raw %d", h.codec, h.stored, n)
	}
	if vl.tail != int64(vpR.Offset)+vlogEntryHeaderSize+int64(n) {
		t.Fatalf("tail %d", vl.tail)
	}

	for _, c := range []struct {
		vp   VPtr
		want []byte
	}{{vpC, comp}, {vpR, raw}} {
		got, err := vl.read(c.vp)
		panicOn(err)
		if !bytes.Equal(got, c.want) {
			t.Fatalf("read at %d: value differs", c.vp.Offset)
		}
		var ra vlogReadahead
		got, err = vl.readAheadAppend(nil, c.vp, &ra, false)
		panicOn(err)
		if !bytes.Equal(got, c.want) {
			t.Fatalf("readAhead at %d: value differs", c.vp.Offset)
		}
	}

	// CompressNone writes every value raw.
	vl.codec = CompressNone
	vpN, err := vl.append(comp, HLC(3))
	panicOn(err)
	panicOn(vl.readAt(hdr, int64(vpN.Offset), "test"))
	h, err = parseVLOGHeader(hdr, vpN)
	panicOn(err)
	if h.codec != CompressNone || h.stored != uint64(n) {
		t.Fatalf("CompressNone: codec %d stored %d", h.codec, h.stored)
	}
}

// Through the whole database - Put, batches large enough to compress on
// several cores, values written directly (over vlogDirectWrite),
// overwrites, scans both ways, reopen and VacuumVLOG - compressible values
// take much less VLOG space and every value reads back as written.
func TestVLOGCompress_DBRoundTripAndSmallerVLOG(t *testing.T) {
	for _, codec := range []CompressCodec{CompressMinLZFast, CompressS2} {
		t.Run(fmt.Sprint(codec), func(t *testing.T) { testVLOGCompressDBRoundTrip(t, codec) })
	}
}

func testVLOGCompressDBRoundTrip(t *testing.T, codec CompressCodec) {
	fs, dir := newTestFS(t)
	db := openTestDBAt(fs, t, dir, nil)
	db.vlog.codec = codec
	rng := rand.New(rand.NewSource(2))
	want := map[string][]byte{}
	var rawBytes int64

	put := func(k string, v []byte) {
		want[k] = v
		rawBytes += int64(len(v))
	}
	for i := 0; i < 50; i++ { // single Puts
		k := fmt.Sprintf("p%05d", i)
		v := repeatTail64(rng, bigLen(256))
		put(k, v)
		if _, err := db.sess().Put(k, v, 0); err != nil {
			t.Fatal(err)
		}
	}
	for round := 0; round < 3; round++ { // big batches: ~2.5MB each
		b := db.sess().NewBatch()
		for i := 0; i < 10000; i++ {
			k := fmt.Sprintf("b%05d", i)
			v := repeatTail64(rng, bigLen(256))
			put(k, v)
			b.Set(k, v, 0)
		}
		big := bytes.Repeat([]byte("large compressible value "), 400<<10/25)
		put(fmt.Sprintf("L%d", round), big)
		b.Set(fmt.Sprintf("L%d", round), big, 0)
		if _, err := b.Commit(false); err != nil {
			t.Fatal(err)
		}
	}
	// One more batch of incompressible values: they must round-trip raw.
	b := db.sess().NewBatch()
	for i := 0; i < 100; i++ {
		k := fmt.Sprintf("r%05d", i)
		v := randomBytes(rng, bigLen(300))
		put(k, v)
		b.Set(k, v, 0)
	}
	if _, err := b.Commit(false); err != nil {
		t.Fatal(err)
	}
	panicOn(db.sess().Sync())

	check := func(when string) {
		t.Helper()
		for k, v := range want {
			got, found, _, _, err := db.sess().Get(k)
			if err != nil || !found || !bytes.Equal(got, v) {
				t.Fatalf("%s: Get(%q) found=%v err=%v equal=%v", when, k, found, err, bytes.Equal(got, v))
			}
		}
		for _, desc := range []bool{false, true} {
			n := 0
			panicOn(db.sess().View(func(ro *ReadOnlyTx) error {
				fn := func(key string, value []byte, vtyp uint64, hlc HLC) bool {
					if !bytes.Equal(value, want[key]) {
						t.Fatalf("%s: scan(desc=%v) %q differs", when, desc, key)
					}
					n++
					return true
				}
				if desc {
					ro.Descend("", fn)
				} else {
					ro.Ascend("", fn)
				}
				return nil
			}))
			if n != len(want) {
				t.Fatalf("%s: scan(desc=%v) saw %d keys, want %d", when, desc, n, len(want))
			}
		}
	}
	check("after writes")
	if sz := db.vlog.size(); sz > rawBytes*6/10 {
		t.Fatalf("VLOG is %d bytes for %d value bytes; compression should keep it under 60%%", sz, rawBytes)
	}

	db.Close()
	db = openTestDBAt(fs, t, dir, nil)
	db.vlog.codec = codec
	check("after reopen")

	// Overwrite half the batch keys, then vacuum.
	b = db.sess().NewBatch()
	for i := 0; i < 10000; i += 2 {
		k := fmt.Sprintf("b%05d", i)
		v := repeatTail64(rng, bigLen(256))
		want[k] = v
		b.Set(k, v, 0)
	}
	if _, err := b.Commit(false); err != nil {
		t.Fatal(err)
	}
	check("after overwrite")
	stats, err := db.sess().VacuumVLOG()
	panicOn(err)
	if stats.NewVLOGSize >= stats.OldVLOGSize {
		t.Fatalf("vacuum did not shrink: %d -> %d", stats.OldVLOGSize, stats.NewVLOGSize)
	}
	check("after vacuum")
	// A garbage-free VLOG is left alone: the live entries' stored sizes
	// account for every byte.
	stats, err = db.sess().VacuumVLOG()
	panicOn(err)
	if stats.NewVLOGSize != stats.OldVLOGSize || stats.BytesReclaimed != 0 {
		t.Fatalf("second vacuum rewrote a garbage-free VLOG: %+v", stats)
	}
	check("after second vacuum")
	db.Close()
}
