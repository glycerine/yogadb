package yogadb

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"testing"
)

// TestVLOGCompressionLevels: every Config.VLOGCompression stores values
// that read back intact, by Put and by Batch, after a vacuum (which keeps
// the setting) and after reopening with another setting (an entry's
// header names its codec, never its level, so any setting reads it).
// Compressed settings take less room than None, and a codec's stronger
// levels no more than its fastest.
func TestVLOGCompressionLevels(t *testing.T) {
	all := []VLOGCompression{
		VLOGCompressionDefault, VLOGCompressionNone,
		VLOGCompressionMinLZFastest, VLOGCompressionMinLZBalanced, VLOGCompressionMinLZSmallest,
		VLOGCompressionS2, VLOGCompressionS2Better, VLOGCompressionS2Best,
	}
	rng := rand.New(rand.NewSource(1))
	// Half like unified_bench's values, half text of random words, where
	// a stronger level finds more to remove.
	words := []string{"alpha", "beta", "gamma", "delta", "flex", "space", "tree", "value", "log", "key", "scan", "the", "of", "and", "to", "memtable", "version", "reader", "writer", "commit"}
	vals := make([][]byte, 200)
	for i := range vals {
		if i%2 == 0 {
			vals[i] = repeatTail64(rng, 256+i*7)
			continue
		}
		var w bytes.Buffer
		for w.Len() < 2000+i*10 {
			w.WriteString(words[rng.Intn(len(words))])
			w.WriteByte(' ')
		}
		vals[i] = w.Bytes()
	}
	key := func(i int) string { return fmt.Sprintf("k%05d", i) }
	size := map[VLOGCompression]int64{}
	for _, c := range all {
		db, fs := openTestDB(t, &Config{VLOGCompression: c})
		dir := db.Path
		wantCodec, _, err := c.vlogCodecLevel()
		panicOn(err)
		before := db.vlog.size()
		for i := 0; i < 100; i++ {
			_, err := db.sess().Put(key(i), vals[i], 0)
			panicOn(err)
		}
		b := db.sess().NewBatch()
		for i := 100; i < len(vals); i++ {
			panicOn(b.Set(key(i), vals[i], 0))
		}
		_, err = b.Commit(true)
		panicOn(err)
		b.Close()
		size[c] = db.vlog.size() - before
		// Each entry's header names the codec only: the one chosen.
		var hdr [vlogEntryHeaderSize]byte
		panicOn(db.vlog.readAt(hdr[:], before, "test"))
		if got := CompressCodec(binary.LittleEndian.Uint16(hdr[vlogHdrCodec:])); got != wantCodec {
			t.Fatalf("%d: first entry's codec %d, want %d", c, got, wantCodec)
		}
		check := func(what string) {
			t.Helper()
			for i := range vals {
				got, ok, _, _, err := db.sess().Get(key(i))
				panicOn(err)
				if !ok || !bytes.Equal(got, vals[i]) {
					t.Fatalf("%d %s: key %d read back wrong", c, what, i)
				}
			}
		}
		check("written")
		_, err = db.sess().VacuumVLOG()
		panicOn(err)
		if db.vlog.codec != wantCodec {
			t.Fatalf("%d: vacuum left codec %d, want %d", c, db.vlog.codec, wantCodec)
		}
		check("vacuumed")
		db.Close()
		other := VLOGCompressionS2Best
		if c == other {
			other = VLOGCompressionNone
		}
		db = openTestDBAt(fs, t, dir, &Config{VLOGCompression: other})
		check("reopened with another setting")
		db.Close()
	}
	for _, c := range all[2:] {
		if size[c] >= size[VLOGCompressionNone] {
			t.Fatalf("%d took %d bytes, uncompressed %d", c, size[c], size[VLOGCompressionNone])
		}
	}
	for _, g := range [][]VLOGCompression{
		{VLOGCompressionMinLZFastest, VLOGCompressionMinLZBalanced, VLOGCompressionMinLZSmallest},
		{VLOGCompressionS2, VLOGCompressionS2Better, VLOGCompressionS2Best},
	} {
		// The level reaches the encoder: the strongest is smaller.
		if size[g[1]] > size[g[0]] || size[g[2]] >= size[g[0]] {
			t.Fatalf("levels of one codec: %d %d %d bytes, want the stronger smaller", size[g[0]], size[g[1]], size[g[2]])
		}
	}
	if size[VLOGCompressionDefault] != size[VLOGCompressionMinLZFastest] {
		t.Fatalf("default took %d bytes, MinLZFastest %d", size[VLOGCompressionDefault], size[VLOGCompressionMinLZFastest])
	}
	t.Logf("VLOG bytes by setting: %v", size)

	// An unknown setting is refused at open.
	fs, dir := newTestFS(t)
	_ = fs
	if db, err := OpenFlexDB(dir, &Config{VLOGCompression: 99, FS: fs}); err == nil {
		db.Close()
		t.Fatal("VLOGCompression 99 opened")
	}
}
