package yogadb

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/glycerine/vfs"
)

// batchVlogPackValue is value i of the batch: inline, compressible,
// incompressible, and, in even rounds, now and then larger than
// vlogDirectWrite.
func batchVlogPackValue(round, i int) []byte {
	rng := rand.New(rand.NewPCG(uint64(round), uint64(i)))
	switch i % 5 {
	case 0:
		return []byte(fmt.Sprintf("inline-%d-%d", round, i))
	case 1, 2:
		return bytes.Repeat([]byte(fmt.Sprintf("compressible-%d-%d|", round, i)), 20)
	case 3:
		v := make([]byte, 300+i%700)
		for j := range v {
			v[j] = byte(rng.Uint32())
		}
		return v
	default:
		if round%2 == 0 && i%50 == 4 { // odd rounds have none
			v := make([]byte, vlogDirectWrite+1000+i)
			for j := range v {
				v[j] = byte(rng.Uint32())
			}
			return v
		}
		return bytes.Repeat([]byte{byte(i)}, 4000)
	}
}

// A batch commit's large values are in the VLOG, readable right after
// Commit returns and, with fsync, durable across a crash that drops every
// unsynced byte; back-to-back batches do not disturb each other's entries.
func TestBatch_VLOGValuesReadableAndDurable(t *testing.T) {
	for _, omitFsync := range []bool{false, true} {
		t.Run(fmt.Sprintf("omitMemWalFsync=%v", omitFsync), func(t *testing.T) {
			dir := "test_batch_vlog_pack"
			fs := vfs.NewCrashableMem()
			panicOn(fs.MkdirAll(dir, 0755))
			cfg := func(f vfs.FS) *Config {
				return &Config{FS: f, DisableBackgroundFlush: true, OmitMemWalFsync: omitFsync}
			}
			db, err := OpenFlexDB(dir, cfg(fs))
			panicOn(err)
			db.AllowReads()

			const rounds, n = 4, 400
			check := func(db *FlexDB, rounds int) {
				t.Helper()
				for r := 0; r < rounds; r++ {
					for i := 0; i < n; i++ {
						key := fmt.Sprintf("k%d-%05d", r, i)
						got, found, _, _, err := db.sess().Get(key)
						if err != nil || !found {
							t.Fatalf("Get(%q): found=%v err=%v", key, found, err)
						}
						if want := batchVlogPackValue(r, i); !bytes.Equal(got, want) {
							t.Fatalf("Get(%q): %d bytes, want %d bytes of value", key, len(got), len(want))
						}
					}
				}
			}
			for r := 0; r < rounds; r++ {
				b := db.sess().NewBatch()
				for i := 0; i < n; i++ {
					panicOn(b.Set(fmt.Sprintf("k%d-%05d", r, i), batchVlogPackValue(r, i), 0))
				}
				_, err := b.Commit(!omitFsync)
				panicOn(err)
				check(db, r+1)
			}
			if omitFsync {
				db.Close()
				return
			}
			crashed := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0, RNG: rand.New(rand.NewPCG(3, 4))})
			db2, err := OpenFlexDB(dir, cfg(crashed))
			if err != nil {
				t.Fatalf("OpenFlexDB after crash: %v", err)
			}
			db2.AllowReads()
			check(db2, rounds)
			if errs := must(db2.sess().CheckIntegrity()); len(errs) != 0 {
				t.Fatalf("CheckIntegrity after crash: %v", errs)
			}
			db2.Close()
			db.Close()
		})
	}
}
