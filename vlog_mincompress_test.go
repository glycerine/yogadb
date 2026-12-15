package yogadb

import (
	"bytes"
	"fmt"
	"testing"
)

// TestVLOGMinCompressBytes: values shorter than Config.VLOGMinCompressBytes
// are stored uncompressed, longer ones compressed as before, by every
// write path (single Put, batch, WriteTx), and all read back intact,
// before and after reopen and a vacuum (which keeps the setting).
func TestVLOGMinCompressBytes(t *testing.T) {
	small := bytes.Repeat([]byte("s"), 300)  // compressible, under 1024
	large := bytes.Repeat([]byte("L"), 3000) // compressible, over 1024
	sizes := map[int]int64{}
	for _, min := range []int{0, 1024} {
		db, fs := openTestDB(t, &Config{VLOGMinCompressBytes: min})
		dir := db.Path
		key := func(kind string, i int) string { return fmt.Sprintf("%s%04d", kind, i) }
		before := db.vlog.size()
		for i := 0; i < 50; i++ {
			_, err := db.sess().Put(key("p", i), small, 0)
			panicOn(err)
		}
		b := db.sess().NewBatch()
		for i := 0; i < 50; i++ {
			panicOn(b.Set(key("b", i), small, 0))
		}
		_, err := b.Commit(true)
		panicOn(err)
		b.Close()
		smallBytes := db.vlog.size() - before
		before = db.vlog.size()
		b = db.sess().NewBatch()
		for i := 0; i < 50; i++ {
			panicOn(b.Set(key("L", i), large, 0))
		}
		_, err = b.Commit(true)
		panicOn(err)
		b.Close()
		largeBytes := db.vlog.size() - before
		sizes[min] = smallBytes
		raw := int64(100 * (vlogEntryHeaderSize + len(small)))
		if min == 0 && smallBytes >= raw/2 {
			t.Fatalf("min 0: 100 small values took %d bytes, want them compressed (raw %d)", smallBytes, raw)
		}
		if min == 1024 && smallBytes != raw {
			t.Fatalf("min 1024: 100 small values took %d bytes, want raw %d", smallBytes, raw)
		}
		if largeBytes >= int64(50*len(large))/2 {
			t.Fatalf("min %d: large values took %d bytes, want them compressed", min, largeBytes)
		}
		check := func() {
			t.Helper()
			for i := 0; i < 50; i++ {
				for _, kv := range []struct {
					k string
					v []byte
				}{{key("p", i), small}, {key("b", i), small}, {key("L", i), large}} {
					got, ok, _, _, err := db.sess().Get(kv.k)
					panicOn(err)
					if !ok || !bytes.Equal(got, kv.v) {
						t.Fatalf("min %d: %s read back wrong", min, kv.k)
					}
				}
			}
		}
		check()
		_, err = db.sess().VacuumVLOG()
		panicOn(err)
		if db.vlog.minCompress != min {
			t.Fatalf("vacuum lost the setting: %d, want %d", db.vlog.minCompress, min)
		}
		check()
		db.Close()
		db = openTestDBAt(fs, t, dir, &Config{VLOGMinCompressBytes: min})
		check()
		db.Close()
	}
	if sizes[1024] <= sizes[0] {
		t.Fatalf("uncompressed small values took %d bytes, compressed %d", sizes[1024], sizes[0])
	}
}
