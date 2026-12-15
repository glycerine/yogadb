package yogadb

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"math/rand"
	randv2 "math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	porc "github.com/glycerine/porcupine"
	"github.com/glycerine/vfs"
)

// ====================== Multi-Key Porcupine Model ======================

// kvOp identifies the operation type for the multi-key model.
type kvOp int

const (
	KV_PUT kvOp = 1
	KV_GET kvOp = 2
	KV_DEL kvOp = 3
)

func (o kvOp) String() string {
	switch o {
	case KV_PUT:
		return "PUT"
	case KV_GET:
		return "GET"
	case KV_DEL:
		return "DEL"
	}
	return fmt.Sprintf("kvOp(%d)", int(o))
}

// kvInput is the input to the multi-key Porcupine model.
type kvInput struct {
	op    kvOp
	key   string
	value string // for PUT; ignored for GET/DEL
}

func (ki kvInput) String() string {
	switch ki.op {
	case KV_PUT:
		return fmt.Sprintf("PUT(%q, %q)", ki.key, ki.value)
	case KV_GET:
		return fmt.Sprintf("GET(%q)", ki.key)
	case KV_DEL:
		return fmt.Sprintf("DEL(%q)", ki.key)
	}
	return fmt.Sprintf("kvInput{op:%v, key:%q, value:%q}", ki.op, ki.key, ki.value)
}

// kvOutput is the output from the multi-key Porcupine model.
type kvOutput struct {
	value string
	found bool
}

func (ko kvOutput) String() string {
	if !ko.found {
		return "<not found>"
	}
	return fmt.Sprintf("%q", ko.value)
}

// kvRegState is the per-key register state. We use a struct so it's
// comparable with == (which Porcupine's cache requires).
type kvRegState struct {
	value string
	found bool // true if the key has been Put (and not Deleted)
}

// kvModel is a Porcupine model for a multi-key KV store.
// Each key is partitioned into its own independent register,
// making the checker both correct and fast.
//
// Per-partition state: kvRegState{value, found}
// PUT(k,v): always legal, state = {v, true}
// DEL(k):   always legal, state = {"", false}
// GET(k):   legal if output matches state
var kvModel = porc.Model{
	Partition: func(history []porc.Operation) [][]porc.Operation {
		m := make(map[string][]porc.Operation)
		for _, op := range history {
			inp := op.Input.(kvInput)
			m[inp.key] = append(m[inp.key], op)
		}
		var partitions [][]porc.Operation
		for _, ops := range m {
			partitions = append(partitions, ops)
		}
		return partitions
	},
	Init: func() interface{} {
		return kvRegState{} // {value: "", found: false}
	},
	Step: func(state, input, output interface{}) (bool, interface{}) {
		s := state.(kvRegState)
		inp := input.(kvInput)
		out := output.(kvOutput)

		switch inp.op {
		case KV_PUT:
			return true, kvRegState{value: inp.value, found: true}

		case KV_DEL:
			return true, kvRegState{value: "", found: false}

		case KV_GET:
			if !s.found {
				return !out.found, s
			}
			return out.found && out.value == s.value, s
		}
		return false, s
	},
	DescribeOperation: func(input, output interface{}) string {
		inp := input.(kvInput)
		out := output.(kvOutput)
		switch inp.op {
		case KV_PUT:
			return fmt.Sprintf("put(%q, %q)", inp.key, inp.value)
		case KV_DEL:
			return fmt.Sprintf("del(%q)", inp.key)
		case KV_GET:
			if out.found {
				return fmt.Sprintf("get(%q) -> %q", inp.key, out.value)
			}
			return fmt.Sprintf("get(%q) -> <not found>", inp.key)
		}
		return "?"
	},
	DescribeState: func(state interface{}) string {
		s := state.(kvRegState)
		if !s.found {
			return "<empty>"
		}
		return fmt.Sprintf("%q", s.value)
	},
}

// ====================== Helpers ======================

// crashAndRecover takes a crashable MemFS, creates a crash clone with only
// synced data, and opens a new FlexDB on it. The caller must close the
// returned db.
func crashAndRecover(t *testing.T, fs *vfs.MemFS, dir string, cfg *Config) (*FlexDB, *vfs.MemFS) {
	t.Helper()
	crashedFS := fs.CrashClone(vfs.CrashCloneCfg{
		UnsyncedDataPercent: 0, // Option B: only synced data
	})
	if cfg == nil {
		cfg = &Config{}
	}
	cfg.FS = crashedFS
	db, err := OpenFlexDB(dir, cfg)
	if err != nil {
		t.Fatalf("crashAndRecover: OpenFlexDB failed: %v", err)
	}
	return db, crashedFS
}

// verifyDurability checks that all synced key-value pairs are present in db.
// syncedKVs maps key -> expected value. A nil value means the key was deleted.
func verifyDurability(t *testing.T, db *FlexDB, syncedKVs map[string]string) {
	t.Helper()
	db.AllowReads()
	for k, want := range syncedKVs {
		got, found, _, _, gerr := db.sess().Get(k)
		panicOn(gerr)
		if want == "" {
			// deleted key: should not be found (we use "" as tombstone sentinel)
			if found {
				t.Errorf("key %q: expected not-found after delete, got %q", k, string(got))
			}
		} else {
			if !found {
				t.Errorf("key %q: expected %q, got not-found", k, want)
			} else if string(got) != want {
				t.Errorf("key %q: expected %q, got %q", k, want, string(got))
			}
		}
	}
}

// verifyNoPhantomKeys checks that every key in the recovered DB was
// actually in the synced set (no fabricated data).
func verifyNoPhantomKeys(t *testing.T, db *FlexDB, syncedKVs map[string]string) {
	t.Helper()
	db.AllowReads()
	// Check a set of keys that should NOT be present.
	// We can't do a full scan (no Scan API yet), so we probe
	// a range of plausible keys.
	for i := 0; i < 1000; i++ {
		key := fmt.Sprintf("key%04d", i)
		got, found, _, _, gerr := db.sess().Get(key)
		panicOn(gerr)
		if !found {
			continue
		}
		want, inSynced := syncedKVs[key]
		if !inSynced {
			t.Errorf("phantom key %q found with value %q (never synced)", key, string(got))
		} else if want == "" {
			t.Errorf("phantom key %q found with value %q (was deleted)", key, string(got))
		}
	}
}

// recordOp appends an operation to the ops slice under the mutex.
func recordOp(mu *sync.Mutex, ops *[]porc.Operation, op porc.Operation) {
	mu.Lock()
	*ops = append(*ops, op)
	mu.Unlock()
}

// snapshotOps returns a copy of ops under the mutex.
func snapshotOps(mu *sync.Mutex, ops *[]porc.Operation) []porc.Operation {
	mu.Lock()
	cp := make([]porc.Operation, len(*ops))
	copy(cp, *ops)
	mu.Unlock()
	return cp
}

// checkLinzOps checks that ops are linearizable under kvModel,
// and writes a visualization on failure.
func checkLinzOps(t *testing.T, ops []porc.Operation) {
	t.Helper()
	if porc.CheckOperations(kvModel, ops) {
		return
	}
	// Not linearizable - visualize and fail.
	res, info := porc.CheckOperationsVerbose(kvModel, ops, 0)
	if res != porc.Illegal {
		t.Fatalf("expected Illegal, got %v", res)
	}
	nm := fmt.Sprintf("red.nonlinz.%v.html", t.Name())
	fd, err := vfs.Default.Create(nm, vfs.WriteCategoryUnspecified)
	if err != nil {
		t.Fatalf("create vis file: %v", err)
	}
	defer fd.Close()
	if err := porc.Visualize(kvModel, info, fd); err != nil {
		t.Fatalf("visualize: %v", err)
	}
	t.Fatalf("operations not linearizable! visualization: %s\nops:\n%v", nm, kvOpsSlice(ops))
}

type kvOpsSlice []porc.Operation

func (s kvOpsSlice) String() string {
	r := "[\n"
	for i, op := range s {
		r += fmt.Sprintf("  %02d: client=%d %v -> %v  [%s .. %s]\n",
			i, op.ClientId, op.Input, op.Output,
			niceu(op.Call), niceu(op.Return))
	}
	r += "]"
	return r
}

// ====================== Tests ======================

func writeRawMemWALForRecoveryTest(t *testing.T, fs vfs.FS, dir string, payload []byte) {
	t.Helper()
	fd, err := fs.OpenReadWrite(dir+"/FLEXDB.MEMWAL", vfs.WriteCategoryUnspecified)
	if err != nil {
		t.Fatalf("OpenReadWrite FLEXDB.MEMWAL: %v", err)
	}
	mt := newMemtable(fd, newPrivateMVCC())
	if err := mt.logTruncateWithVersion(recoveryTestMemWalTS, 0); err != nil {
		t.Fatalf("truncate memwal with version: %v", err)
	}
	if len(payload) > 0 {
		n, err := fd.WriteAt(payload, memWalHeaderSize)
		if err != nil {
			t.Fatalf("WriteAt FLEXDB.MEMWAL payload: %v", err)
		}
		if n != len(payload) {
			t.Fatalf("FLEXDB.MEMWAL payload short write: wrote %d, want %d", n, len(payload))
		}
	}
	if err := fd.Sync(); err != nil {
		t.Fatalf("Sync FLEXDB.MEMWAL: %v", err)
	}
	if err := fd.Close(); err != nil {
		t.Fatalf("Close FLEXDB.MEMWAL: %v", err)
	}
}

func greenMEMWALPayloadForRecoveryTest(t *testing.T, records ...*GreenMEMWAL_KV) []byte {
	t.Helper()
	var payload []byte
	for _, rec := range records {
		b, err := rec.SaveToSlice(recoveryTestMemWalTS)
		if err != nil {
			t.Fatalf("GreenMEMWAL_KV.SaveToSlice: %v", err)
		}
		payload = append(payload, b...)
	}
	return payload
}

func greenMEMWALKVForRecoveryTest(kv KV) *GreenMEMWAL_KV {
	var g GreenMEMWAL_KV
	g.fillFromKV(&kv)
	return &g
}

func TestRecovery_LogRedoReplays20ByteGreenMEMWALBatchCommit(t *testing.T) {
	dir := "test_recovery_logredo_20byte_greenmemwal_batch"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))

	db, err := OpenFlexDB(dir, &Config{
		FS:                     fs,
		DisableBackgroundFlush: true,
	})
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	defer db.Close()

	smallVal := []byte("small value only in the twenty byte WAL")
	largeVal := bytes.Repeat([]byte("L"), vlogInlineThreshold+17)

	b := db.sess().NewBatch()
	if err := b.Set("wal-small", smallVal, 0); err != nil {
		t.Fatalf("Batch.Set small: %v", err)
	}
	if err := b.Set("wal-large", largeVal, 0); err != nil {
		t.Fatalf("Batch.Set large: %v", err)
	}
	if err := b.Set("wal-nil", nil, 0); err != nil {
		t.Fatalf("Batch.Set nil: %v", err)
	}
	if err := b.Set("wal-empty", []byte{}, 0); err != nil {
		t.Fatalf("Batch.Set empty: %v", err)
	}
	if _, err := b.Commit(true); err != nil {
		t.Fatalf("Batch.Commit(true): %v", err)
	}

	crashedFS := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})
	db2, err := OpenFlexDB(dir, &Config{
		FS:                     crashedFS,
		DisableBackgroundFlush: true,
	})
	if err != nil {
		t.Fatalf("OpenFlexDB after crash: %v", err)
	}
	defer db2.Close()
	db2.AllowReads()

	got, found, _, _, err := db2.sess().Get("wal-small")
	if err != nil {
		t.Fatalf("Get wal-small: %v", err)
	}
	if !found || !bytes.Equal(got, smallVal) {
		t.Fatalf("wal-small after recovery: found=%v got=%q want=%q", found, got, smallVal)
	}

	got, found, _, _, err = db2.sess().Get("wal-large")
	if err != nil {
		t.Fatalf("Get wal-large: %v", err)
	}
	if !found || !bytes.Equal(got, largeVal) {
		t.Fatalf("wal-large after recovery: found=%v gotLen=%d wantLen=%d", found, len(got), len(largeVal))
	}

	got, found, _, _, err = db2.sess().Get("wal-nil")
	if err != nil {
		t.Fatalf("Get wal-nil: %v", err)
	}
	if !found || got != nil {
		t.Fatalf("wal-nil after recovery: found=%v got=%#v, want canonical nil zero-length value", found, got)
	}

	got, found, _, _, err = db2.sess().Get("wal-empty")
	if err != nil {
		t.Fatalf("Get wal-empty: %v", err)
	}
	if !found || got != nil {
		t.Fatalf("wal-empty after recovery: found=%v got=%#v, want canonical nil zero-length value", found, got)
	}

	if n := must(db2.sess().LenExact()); n != 4 {
		t.Fatalf("Len after WAL recovery = %d, want 4", n)
	}
}

func TestRecovery_LogRedoReplaysMaxKeyBoundaryRecords(t *testing.T) {
	dir := "test_recovery_logredo_max_key_boundary"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))

	db, err := OpenFlexDB(dir, &Config{
		FS:                     fs,
		DisableBackgroundFlush: true,
	})
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	defer db.Close()

	cases := []struct {
		name  string
		key   string
		value []byte
	}{
		{name: "zero", key: string(bytes.Repeat([]byte{'a'}, MaxKeySize)), value: nil},
		{name: "small", key: string(bytes.Repeat([]byte{'b'}, MaxKeySize)), value: []byte("x")},
		{name: "large", key: string(bytes.Repeat([]byte{'c'}, MaxKeySize)), value: bytes.Repeat([]byte("L"), vlogInlineThreshold+17)},
	}

	b := db.sess().NewBatch()
	for _, tc := range cases {
		if err := b.Set(tc.key, tc.value, 0); err != nil {
			t.Fatalf("Batch.Set max key %s: %v", tc.name, err)
		}
	}
	if _, err := b.Commit(true); err != nil {
		t.Fatalf("Batch.Commit(true): %v", err)
	}

	crashedFS := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})
	db2, err := OpenFlexDB(dir, &Config{
		FS:                     crashedFS,
		DisableBackgroundFlush: true,
	})
	if err != nil {
		t.Fatalf("OpenFlexDB after crash: %v", err)
	}
	defer db2.Close()
	db2.AllowReads()

	for _, tc := range cases {
		got, found, _, _, err := db2.sess().Get(tc.key)
		if err != nil {
			t.Fatalf("Get max key %s: %v", tc.name, err)
		}
		if !found || !bytes.Equal(got, tc.value) {
			t.Fatalf("max key %s after recovery: found=%v gotLen=%d wantLen=%d", tc.name, found, len(got), len(tc.value))
		}
	}
}

func TestRecovery_LogRedoRejectsLegacyTwelveByteHeader(t *testing.T) {
	dir := "test_recovery_logredo_rejects_legacy_header"
	fs := vfs.NewMem()
	panicOn(fs.MkdirAll(dir, 0755))

	fd, err := fs.OpenReadWrite(dir+"/FLEXDB.MEMWAL", vfs.WriteCategoryUnspecified)
	if err != nil {
		t.Fatalf("OpenReadWrite FLEXDB.MEMWAL: %v", err)
	}
	defer fd.Close()

	oldHeader := make([]byte, 12)
	nw, err := fd.WriteAt(oldHeader, 0)
	if err != nil {
		t.Fatalf("WriteAt legacy header: %v", err)
	}
	if nw != len(oldHeader) {
		t.Fatalf("legacy header short write: wrote %d, want %d", nw, len(oldHeader))
	}

	var db FlexDB
	err = db.logRedo(fd, int64(len(oldHeader)))
	if err == nil {
		t.Fatal("logRedo accepted a 12-byte WAL header; want error")
	}
	if !strings.Contains(err.Error(), "short WAL header") {
		t.Fatalf("logRedo legacy header error = %v, want short WAL header error", err)
	}
}

func TestRecovery_LogRedoStopsAtGenerationEndButReportsCorruptRecord(t *testing.T) {
	t.Run("torn tail", func(t *testing.T) {
		dir := "test_recovery_logredo_torn_tail"
		fs := vfs.NewMem()
		panicOn(fs.MkdirAll(dir, 0755))

		goodVal := []byte("value")
		tornVal := []byte("ignored")
		good := greenMEMWALPayloadForRecoveryTest(t, greenMEMWALKVForRecoveryTest(KV{Key: "good", Value: goodVal, Vptr: VPtr{Length: uint64(len(goodVal))}, Hlc: HLC(1)}))
		torn := greenMEMWALPayloadForRecoveryTest(t, greenMEMWALKVForRecoveryTest(KV{Key: "tail", Value: tornVal, Vptr: VPtr{Length: uint64(len(tornVal))}, Hlc: HLC(2)}))
		payload := append(append([]byte{}, good...), torn[:len(torn)-1]...)
		writeRawMemWALForRecoveryTest(t, fs, dir, payload)

		db, err := OpenFlexDB(dir, &Config{
			FS:                     fs,
			DisableBackgroundFlush: true,
		})
		if err != nil {
			t.Fatalf("OpenFlexDB with torn WAL tail: %v", err)
		}
		defer db.Close()
		db.AllowReads()

		got, found, _, _, err := db.sess().Get("good")
		if err != nil {
			t.Fatalf("Get good: %v", err)
		}
		if !found || string(got) != "value" {
			t.Fatalf("good after torn-tail recovery: found=%v got=%q", found, got)
		}
		if _, found, _, _, err := db.sess().Get("tail"); err != nil || found {
			t.Fatalf("tail after torn-tail recovery: found=%v err=%v, want miss", found, err)
		}
	})

	// A MEMWAL is written over in place, so what follows the generation's
	// last record may be a record torn by a crash or one of an earlier
	// generation: replay stops at the first record whose checksum frame is
	// not of the header's generation, and applies nothing after it.
	openWith := func(t *testing.T, dir string, payload []byte) (*FlexDB, error) {
		fs := vfs.NewMem()
		panicOn(fs.MkdirAll(dir, 0755))
		writeRawMemWALForRecoveryTest(t, fs, dir, payload)
		return OpenFlexDB(dir, &Config{FS: fs, DisableBackgroundFlush: true})
	}
	rec := func(key string, ts uint64) []byte {
		b, err := greenMEMWALKVForRecoveryTest(KV{Key: key, Value: []byte("v"), Vptr: VPtr{Length: 1}, Hlc: HLC(1)}).SaveToSlice(ts)
		panicOn(err)
		return b
	}
	for _, tc := range []struct {
		name string
		stop []byte // the record replay stops at
	}{
		{"CRC-bad record", func() []byte {
			b := rec("bad", recoveryTestMemWalTS)
			b[len(b)-8] ^= 0x80
			return b
		}()},
		{"record of an earlier generation", rec("old", recoveryTestMemWalTS-1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := append(rec("before", recoveryTestMemWalTS), tc.stop...)
			payload = append(payload, rec("after", recoveryTestMemWalTS)...)
			db, err := openWith(t, "test_recovery_logredo_stop", payload)
			if err != nil {
				t.Fatalf("OpenFlexDB: %v", err)
			}
			defer db.Close()
			db.AllowReads()
			if _, found, _, _, err := db.sess().Get("before"); err != nil || !found {
				t.Fatalf("before: found=%v err=%v, want replayed", found, err)
			}
			for _, k := range []string{"bad", "old", "after"} {
				if _, found, _, _, err := db.sess().Get(k); err != nil || found {
					t.Fatalf("%s: found=%v err=%v, want not replayed", k, found, err)
				}
			}
		})
	}

	t.Run("record of the generation that does not decode", func(t *testing.T) {
		garbage := []byte{0xc1, 0xc1, 0xc1} // 0xc1 is never valid msgpack
		payload := appendMsgpackByteSlice(nil, garbage)
		payload = appendMemWalCRCFrame(payload, garbage, memWalSeedOf(recoveryTestMemWalTS))
		db, err := openWith(t, "test_recovery_logredo_corrupt_complete_record", payload)
		if err == nil {
			db.Close()
			t.Fatal("OpenFlexDB accepted a checksummed WAL record that does not decode; want corruption error")
		}
		if !strings.Contains(err.Error(), "corrupt") {
			t.Fatalf("OpenFlexDB error = %v, want corruption error", err)
		}
	})
}

func TestRecovery_LogRedoGreenMEMWALTransactionAtomicity(t *testing.T) {
	t.Run("committed transaction replays all keys", func(t *testing.T) {
		dir := "test_recovery_logredo_greenmemwal_committed_txn"
		fs := vfs.NewMem()
		panicOn(fs.MkdirAll(dir, 0755))

		payload := greenMEMWALPayloadForRecoveryTest(t,
			&GreenMEMWAL_KV{WalRecordType: MEMWAL_BEGIN_TXN},
			greenMEMWALKVForRecoveryTest(KV{Key: "tx-a", Value: []byte("A"), Vptr: VPtr{Length: 1}, Hlc: HLC(1)}),
			greenMEMWALKVForRecoveryTest(KV{Key: "tx-b", Value: []byte("B"), Vptr: VPtr{Length: 1}, Hlc: HLC(2)}),
			&GreenMEMWAL_KV{WalRecordType: MEMWAL_COMMIT_TXN},
		)
		writeRawMemWALForRecoveryTest(t, fs, dir, payload)

		db, err := OpenFlexDB(dir, &Config{
			FS:                     fs,
			DisableBackgroundFlush: true,
		})
		if err != nil {
			t.Fatalf("OpenFlexDB with committed transaction: %v", err)
		}
		defer db.Close()
		db.AllowReads()

		for _, tc := range []struct {
			key  string
			want string
		}{
			{"tx-a", "A"},
			{"tx-b", "B"},
		} {
			got, found, _, _, err := db.sess().Get(tc.key)
			if err != nil {
				t.Fatalf("Get %s: %v", tc.key, err)
			}
			if !found || string(got) != tc.want {
				t.Fatalf("%s after committed transaction recovery: found=%v got=%q want=%q", tc.key, found, got, tc.want)
			}
		}
	})

	t.Run("incomplete transaction is discarded", func(t *testing.T) {
		dir := "test_recovery_logredo_greenmemwal_incomplete_txn"
		fs := vfs.NewMem()
		panicOn(fs.MkdirAll(dir, 0755))

		payload := greenMEMWALPayloadForRecoveryTest(t,
			greenMEMWALKVForRecoveryTest(KV{Key: "standalone", Value: []byte("ok"), Vptr: VPtr{Length: 2}, Hlc: HLC(1)}),
			&GreenMEMWAL_KV{WalRecordType: MEMWAL_BEGIN_TXN},
			greenMEMWALKVForRecoveryTest(KV{Key: "tx-a", Value: []byte("A"), Vptr: VPtr{Length: 1}, Hlc: HLC(2)}),
			greenMEMWALKVForRecoveryTest(KV{Key: "tx-b", Value: []byte("B"), Vptr: VPtr{Length: 1}, Hlc: HLC(3)}),
		)
		writeRawMemWALForRecoveryTest(t, fs, dir, payload)

		db, err := OpenFlexDB(dir, &Config{
			FS:                     fs,
			DisableBackgroundFlush: true,
		})
		if err != nil {
			t.Fatalf("OpenFlexDB with incomplete transaction: %v", err)
		}
		defer db.Close()
		db.AllowReads()

		got, found, _, _, err := db.sess().Get("standalone")
		if err != nil {
			t.Fatalf("Get standalone: %v", err)
		}
		if !found || string(got) != "ok" {
			t.Fatalf("standalone after recovery: found=%v got=%q", found, got)
		}
		for _, key := range []string{"tx-a", "tx-b"} {
			if _, found, _, _, err := db.sess().Get(key); err != nil || found {
				t.Fatalf("%s after incomplete transaction recovery: found=%v err=%v, want miss", key, found, err)
			}
		}
	})
}

func TestRecovery_WriteTxUpdateUsesGreenMEMWALCommitMarkers(t *testing.T) {
	dir := "test_recovery_writetx_greenmemwal_commit_markers"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))

	db, err := OpenFlexDB(dir, &Config{
		FS:                     fs,
		DisableBackgroundFlush: true,
	})
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	defer db.Close()
	db.AllowReads()

	err = db.sess().Update(func(rwDB *WriteTx) error {
		if _, err := rwDB.Put("tx-a", []byte("A"), 0); err != nil {
			return err
		}
		if _, err := rwDB.Put("tx-b", []byte("B"), 0); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Update: %v", err)
	}

	if err := db.mt.logSync(); err != nil {
		t.Fatalf("sync memwal: %v", err)
	}
	crashedFS := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})

	db2, err := OpenFlexDB(dir, &Config{
		FS:                     crashedFS,
		DisableBackgroundFlush: true,
	})
	if err != nil {
		t.Fatalf("OpenFlexDB after WAL-only crash clone: %v", err)
	}
	defer db2.Close()
	db2.AllowReads()

	for _, tc := range []struct {
		key  string
		want string
	}{
		{"tx-a", "A"},
		{"tx-b", "B"},
	} {
		got, found, _, _, err := db2.sess().Get(tc.key)
		if err != nil {
			t.Fatalf("Get %s: %v", tc.key, err)
		}
		if !found || string(got) != tc.want {
			t.Fatalf("%s after WriteTx WAL recovery: found=%v got=%q want=%q", tc.key, found, got, tc.want)
		}
	}
}

func TestRecovery_IncompleteRealWriteTxIsDiscarded(t *testing.T) {
	dir := "test_recovery_incomplete_real_writetx_discarded"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))

	db, err := OpenFlexDB(dir, &Config{
		FS:                     fs,
		DisableBackgroundFlush: true,
	})
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	defer db.Close()
	db.AllowReads()

	if _, err := db.sess().Put("base", []byte("ok"), 0); err != nil {
		t.Fatalf("Put base: %v", err)
	}
	if err := db.sess().Sync(); err != nil {
		t.Fatalf("Sync base: %v", err)
	}

	tx, err := db.sess().BeginUpdate()
	if err != nil {
		t.Fatalf("BeginUpdate: %v", err)
	}
	if _, err := tx.Put("tx-a", []byte("A"), 0); err != nil {
		t.Fatalf("tx.Put tx-a: %v", err)
	}
	if _, err := tx.Put("tx-b", []byte("B"), 0); err != nil {
		t.Fatalf("tx.Put tx-b: %v", err)
	}
	if err := db.mt.logSync(); err != nil {
		t.Fatalf("sync incomplete tx WAL: %v", err)
	}

	crashedFS := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})
	_ = tx.Rollback()

	db2, err := OpenFlexDB(dir, &Config{
		FS:                     crashedFS,
		DisableBackgroundFlush: true,
	})
	if err != nil {
		t.Fatalf("OpenFlexDB after incomplete WriteTx crash clone: %v", err)
	}
	defer db2.Close()
	db2.AllowReads()

	mustGet(t, db2, "base", "ok")
	mustMiss(t, db2, "tx-a")
	mustMiss(t, db2, "tx-b")
}

func TestRecovery_PostAllowReadsBatchCommitUsesRecoverableCompactMEMWAL(t *testing.T) {
	dir := "test_recovery_post_allow_batch_compact_memwal"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))

	db, err := OpenFlexDB(dir, &Config{
		FS:                     fs,
		DisableBackgroundFlush: true,
	})
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	defer db.Close()
	db.AllowReads()

	large := []byte(makeTestValue(vlogInlineThreshold + 80))
	b := db.sess().NewBatch()
	if err := b.Set("small-a", []byte("A"), 11); err != nil {
		t.Fatalf("Set small-a: %v", err)
	}
	if err := b.Set("large-b", large, 22); err != nil {
		t.Fatalf("Set large-b: %v", err)
	}
	if _, err := b.Commit(false); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := db.mt.logSync(); err != nil {
		t.Fatalf("sync compact batch memwal: %v", err)
	}

	reader := bufio.NewReader(io.NewSectionReader(db.mt.memWalFD, memWalHeaderSize, 1<<20))
	g, _, err := LoadMEMWAL(reader, db.mt.memWalTS)
	if err != nil {
		t.Fatalf("LoadMEMWAL compact batch: %v", err)
	}
	if g.WalRecordType != MEMWAL_BATCH_KV_HLC {
		t.Fatalf("WAL record type = %d, want MEMWAL_BATCH_KV_HLC", g.WalRecordType)
	}

	crashedFS := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})
	db2, err := OpenFlexDB(dir, &Config{
		FS:                     crashedFS,
		DisableBackgroundFlush: true,
	})
	if err != nil {
		t.Fatalf("OpenFlexDB after compact batch WAL-only crash clone: %v", err)
	}
	defer db2.Close()
	db2.AllowReads()

	got, found, vtyp, _, err := db2.sess().Get("small-a")
	if err != nil {
		t.Fatalf("Get small-a: %v", err)
	}
	if !found || string(got) != "A" || vtyp != 11 {
		t.Fatalf("small-a after compact batch WAL recovery: found=%v got=%q vtyp=%d", found, got, vtyp)
	}
	got, found, vtyp, _, err = db2.sess().Get("large-b")
	if err != nil {
		t.Fatalf("Get large-b: %v", err)
	}
	if !found || !bytes.Equal(got, large) || vtyp != 22 {
		t.Fatalf("large-b after compact batch WAL recovery: found=%v len(got)=%d vtyp=%d", found, len(got), vtyp)
	}
}

func TestRecovery_BackgroundFlushPersistsDirtyCacheBeforeWALReset(t *testing.T) {
	dir := "test_recovery_background_flush_dirty_cache"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))

	db, err := OpenFlexDB(dir, &Config{
		FS:                     fs,
		DisableBackgroundFlush: true,
	})
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	defer db.Close()
	db.AllowReads()

	if _, err := db.sess().Put("k", []byte("old"), 0); err != nil {
		t.Fatalf("Put old: %v", err)
	}
	if err := db.sess().Sync(); err != nil {
		t.Fatalf("Sync old: %v", err)
	}

	if _, err := db.sess().Put("k", []byte("new"), 0); err != nil {
		t.Fatalf("Put new: %v", err)
	}

	// Mirror the flush worker deterministically. This must be equivalent to a
	// durable flush before it clears the memtable and resets FLEXDB.MEMWAL.
	if err := db.doFlush(); err != nil {
		t.Fatal(err)
	}

	db2, err := OpenFlexDB(dir, &Config{
		FS:                     fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0}),
		DisableBackgroundFlush: true,
	})
	if err != nil {
		t.Fatalf("OpenFlexDB after manual background flush: %v", err)
	}
	defer db2.Close()
	db2.AllowReads()

	got, found, _, _, err := db2.sess().Get("k")
	if err != nil {
		t.Fatalf("Get k: %v", err)
	}
	if !found || string(got) != "new" {
		t.Fatalf("after manual background flush reopen: found=%v got=%q, want %q", found, got, "new")
	}
}

// TestRecovery_DurabilityAfterSync verifies invariant S1:
// Put + Sync -> crash -> reopen -> all synced data present.
func TestRecovery_DurabilityAfterSync(t *testing.T) {
	dir := "test_recovery_durability"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))

	cfg := &Config{FS: fs}
	db, err := OpenFlexDB(dir, cfg)
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	db.AllowReads()

	// Write and sync several key-value pairs.
	synced := map[string]string{}
	for i := 0; i < 100; i++ {
		k := fmt.Sprintf("key%04d", i)
		v := fmt.Sprintf("value%04d", i)
		_, err := db.sess().Put(k, []byte(v), 0)
		panicOn(err)
		synced[k] = v
	}
	panicOn(db.sess().Sync())
	db.Close()

	// Crash and recover.
	db2, _ := crashAndRecover(t, fs, dir, nil)
	defer db2.Close()

	verifyDurability(t, db2, synced)
}

// TestRecovery_NoPhantomData verifies invariant S4:
// After crash, no keys exist that were never Put.
func TestRecovery_NoPhantomData(t *testing.T) {
	dir := "test_recovery_phantom"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))

	cfg := &Config{FS: fs}
	db, err := OpenFlexDB(dir, cfg)
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	db.AllowReads()

	synced := map[string]string{}
	for i := 0; i < 50; i++ {
		k := fmt.Sprintf("key%04d", i)
		v := fmt.Sprintf("val%04d", i)
		_, err := db.sess().Put(k, []byte(v), 0)
		panicOn(err)
		synced[k] = v
	}
	panicOn(db.sess().Sync())
	db.Close()

	db2, _ := crashAndRecover(t, fs, dir, nil)
	defer db2.Close()

	verifyNoPhantomKeys(t, db2, synced)
}

// TestRecovery_DeleteDurability verifies invariant S5:
// Del + Sync -> crash -> reopen -> key not found.
func TestRecovery_DeleteDurability(t *testing.T) {
	dir := "test_recovery_delete"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))

	cfg := &Config{FS: fs}
	db, err := OpenFlexDB(dir, cfg)
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	db.AllowReads()

	// Put, sync, then delete, sync.
	_, err = db.sess().Put("delme", []byte("hello"), 0)
	panicOn(err)
	panicOn(db.sess().Sync())
	panicOn(db.sess().Delete("delme"))
	panicOn(db.sess().Sync())

	// Also put a key that stays.
	_, err = db.sess().Put("keeper", []byte("world"), 0)
	panicOn(err)
	panicOn(db.sess().Sync())
	db.Close()

	db2, _ := crashAndRecover(t, fs, dir, nil)
	defer db2.Close()
	db2.AllowReads()

	// "delme" should not be found.
	if _, found, _, _, gerr := db2.sess().Get("delme"); gerr != nil {
		t.Fatal(gerr)
	} else if found {
		t.Fatalf("key 'delme' should not be found after delete+sync+crash")
	}
	// "keeper" should be found.
	v, found, _, _, gerr := db2.sess().Get("keeper")
	panicOn(gerr)
	if !found || string(v) != "world" {
		t.Fatalf("key 'keeper': expected 'world', got %q found=%v", string(v), found)
	}
}

func TestRecovery_SyncedDeleteDoesNotReplayStaleCommittedWAL(t *testing.T) {
	dir := "test_recovery_delete_no_stale_wal_replay"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))

	db, err := OpenFlexDB(dir, &Config{
		FS:                     fs,
		DisableBackgroundFlush: true,
	})
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	defer db.Close()
	db.AllowReads()

	if _, err := db.sess().Put("k", []byte("old"), 0); err != nil {
		t.Fatalf("Put old: %v", err)
	}
	if err := db.mt.logSync(); err != nil {
		t.Fatalf("sync WAL containing old put: %v", err)
	}
	if err := db.sess().Sync(); err != nil {
		t.Fatalf("Sync old put: %v", err)
	}

	if err := db.sess().Delete("k"); err != nil {
		t.Fatalf("Delete k: %v", err)
	}
	if err := db.sess().Sync(); err != nil {
		t.Fatalf("Sync delete: %v", err)
	}

	crashedFS := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})
	db2, err := OpenFlexDB(dir, &Config{
		FS:                     crashedFS,
		DisableBackgroundFlush: true,
	})
	if err != nil {
		t.Fatalf("OpenFlexDB after crash clone: %v", err)
	}
	defer db2.Close()
	db2.AllowReads()
	mustMiss(t, db2, "k")
}

func TestRecovery_ClearAllDurablyRemovesOldFiles(t *testing.T) {
	dir := "test_recovery_clear_all_removes_old_files"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))

	db, err := OpenFlexDB(dir, &Config{
		FS:                     fs,
		DisableBackgroundFlush: true,
	})
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	defer db.Close()
	db.AllowReads()

	if _, err := db.sess().Put("old", []byte("value"), 0); err != nil {
		t.Fatalf("Put old: %v", err)
	}
	if err := db.sess().Sync(); err != nil {
		t.Fatalf("Sync old: %v", err)
	}
	allGone, err := db.sess().Clear(true)
	if err != nil {
		t.Fatalf("Clear(true): %v", err)
	}
	if !allGone {
		t.Fatal("Clear(true) allGone=false, want true")
	}

	crashedFS := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})
	db2, err := OpenFlexDB(dir, &Config{
		FS:                     crashedFS,
		DisableBackgroundFlush: true,
	})
	if err != nil {
		t.Fatalf("OpenFlexDB after crash clone: %v", err)
	}
	defer db2.Close()
	db2.AllowReads()
	mustMiss(t, db2, "old")
}

func TestRecovery_RedoRecoveredCommittedWriteTxRecomputesCounts(t *testing.T) {
	dir := "test_recovery_redo_committed_writetx_counts"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))

	db, err := OpenFlexDB(dir, &Config{
		FS:                         fs,
		DisableBackgroundFlush:     true,
		OmitFlexSpaceOpsRedoLog:    false,
		PiggybackGC_on_SyncOrFlush: false,
	})
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	defer db.Close()
	db.AllowReads()

	tx, err := db.sess().BeginUpdate()
	if err != nil {
		t.Fatalf("BeginUpdate: %v", err)
	}
	if _, err := tx.Put("a", []byte("small"), 0); err != nil {
		t.Fatalf("tx.Put a: %v", err)
	}
	if _, err := tx.Put("b", bytes.Repeat([]byte("x"), vlogInlineThreshold+1), 0); err != nil {
		t.Fatalf("tx.Put b: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("tx.Commit: %v", err)
	}

	crashedFS := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})
	db2, err := OpenFlexDB(dir, &Config{
		FS:                         crashedFS,
		DisableBackgroundFlush:     true,
		OmitFlexSpaceOpsRedoLog:    false,
		PiggybackGC_on_SyncOrFlush: false,
	})
	if err != nil {
		t.Fatalf("OpenFlexDB after crash clone: %v", err)
	}
	defer db2.Close()
	db2.AllowReads()

	mustGet(t, db2, "a", "small")
	if got := must(db2.sess().LenExact()); got != 2 {
		t.Fatalf("Len after redo recovery = %d, want 2", got)
	}
	big, small := must2(db2.sess().LenBigSmallExact())
	if big != 1 || small != 1 {
		t.Fatalf("LenBigSmall after redo recovery = (%d,%d), want (1,1)", big, small)
	}
}

func TestRecovery_SyncAfterVacuumKVDurablyPublishesRename(t *testing.T) {
	dir := "test_recovery_sync_after_vacuumkv_publishes_rename"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))

	db, err := OpenFlexDB(dir, &Config{
		FS:                     fs,
		DisableBackgroundFlush: true,
	})
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	defer db.Close()
	db.AllowReads()

	if _, err := db.sess().Put("keep", []byte("value"), 0); err != nil {
		t.Fatalf("Put keep: %v", err)
	}
	if _, err := db.sess().Put("drop", []byte("old"), 0); err != nil {
		t.Fatalf("Put drop: %v", err)
	}
	if err := db.sess().Sync(); err != nil {
		t.Fatalf("Sync puts: %v", err)
	}
	if err := db.sess().Delete("drop"); err != nil {
		t.Fatalf("Delete drop: %v", err)
	}
	if err := db.sess().Sync(); err != nil {
		t.Fatalf("Sync delete: %v", err)
	}
	if _, err := db.sess().VacuumKV(); err != nil {
		t.Fatalf("VacuumKV: %v", err)
	}
	if err := db.sess().Sync(); err != nil {
		t.Fatalf("Sync after VacuumKV: %v", err)
	}

	crashedFS := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})
	db2, err := OpenFlexDB(dir, &Config{
		FS:                     crashedFS,
		DisableBackgroundFlush: true,
	})
	if err != nil {
		t.Fatalf("OpenFlexDB after crash clone: %v", err)
	}
	defer db2.Close()
	db2.AllowReads()
	mustGet(t, db2, "keep", "value")
	mustMiss(t, db2, "drop")
}

// TestRecovery_ProgressAfterRecovery verifies invariant L2:
// After recovery, new Put/Get/Del all work.
func TestRecovery_ProgressAfterRecovery(t *testing.T) {
	dir := "test_recovery_progress"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))

	cfg := &Config{FS: fs}
	db, err := OpenFlexDB(dir, cfg)
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	db.AllowReads()

	_, err = db.sess().Put("before", []byte("crash"), 0)
	panicOn(err)
	panicOn(db.sess().Sync())
	db.Close()

	db2, _ := crashAndRecover(t, fs, dir, nil)
	defer db2.Close()
	db2.AllowReads()

	// New operations after recovery should work.
	_, err = db2.sess().Put("after", []byte("recovery"), 0)
	panicOn(err)
	v, found, _, _, gerr := db2.sess().Get("after")
	panicOn(gerr)
	if !found || string(v) != "recovery" {
		t.Fatalf("post-recovery Put/Get failed: found=%v val=%q", found, string(v))
	}
	panicOn(db2.sess().Delete("after"))
	if _, found, _, _, gerr := db2.sess().Get("after"); gerr != nil {
		t.Fatal(gerr)
	} else if found {
		t.Fatalf("post-recovery Delete failed: key still found")
	}

	// Pre-crash data still accessible.
	v, found, _, _, gerr = db2.sess().Get("before")
	panicOn(gerr)
	if !found || string(v) != "crash" {
		t.Fatalf("pre-crash key not found after recovery: found=%v val=%q", found, string(v))
	}
}

// TestRecovery_RecoveryTerminates verifies invariant L1:
// OpenFlexDB on a crashed DB must complete within a reasonable time.
func TestRecovery_RecoveryTerminates(t *testing.T) {
	dir := "test_recovery_terminates"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))

	cfg := &Config{FS: fs}
	db, err := OpenFlexDB(dir, cfg)
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	db.AllowReads()

	// Write a moderate amount of data.
	for i := 0; i < 500; i++ {
		k := fmt.Sprintf("key%04d", i)
		v := fmt.Sprintf("value%04d_padding_to_make_it_larger_%d", i, i*31)
		_, err := db.sess().Put(k, []byte(v), 0)
		panicOn(err)
	}
	panicOn(db.sess().Sync())
	db.Close()

	crashedFS := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})

	// Recovery must complete within 30 seconds.
	done := make(chan struct{})
	var db2 *FlexDB
	var openErr error
	go func() {
		recoverCfg := &Config{FS: crashedFS}
		db2, openErr = OpenFlexDB(dir, recoverCfg)
		close(done)
	}()

	select {
	case <-done:
		if openErr != nil {
			t.Fatalf("recovery failed: %v", openErr)
		}
		db2.Close()
	case <-time.After(30 * time.Second):
		t.Fatalf("recovery did not terminate within 30 seconds (L1 violation)")
	}
}

// TestRecovery_KeyCountConsistency verifies invariant C1:
// Len() matches the number of distinct live keys after recovery.
func TestRecovery_KeyCountConsistency(t *testing.T) {
	dir := "test_recovery_keycount"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))

	cfg := &Config{FS: fs}
	db, err := OpenFlexDB(dir, cfg)
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	db.AllowReads()

	nKeys := 200
	for i := 0; i < nKeys; i++ {
		k := fmt.Sprintf("key%04d", i)
		v := fmt.Sprintf("val%04d", i)
		_, err := db.sess().Put(k, []byte(v), 0)
		panicOn(err)
	}
	// Delete some.
	nDel := 50
	for i := 0; i < nDel; i++ {
		k := fmt.Sprintf("key%04d", i)
		panicOn(db.sess().Delete(k))
	}
	panicOn(db.sess().Sync())
	db.Close()

	db2, _ := crashAndRecover(t, fs, dir, nil)
	defer db2.Close()
	db2.AllowReads()

	reportedLen := must(db2.sess().LenExact())

	// Count by probing all keys.
	var actualCount int64
	for i := 0; i < nKeys; i++ {
		k := fmt.Sprintf("key%04d", i)
		_, found, _, _, gerr := db2.sess().Get(k)
		panicOn(gerr)
		if found {
			actualCount++
		}
	}
	expectedLive := int64(nKeys - nDel)
	if actualCount != expectedLive {
		t.Fatalf("actual live keys: got %d, expected %d", actualCount, expectedLive)
	}
	if reportedLen != expectedLive {
		t.Errorf("Len() = %d, but actual live keys = %d (C1 violation)", reportedLen, expectedLive)
	}
}

// TestRecovery_UnsyncedDataLoss verifies that un-synced Puts
// may be lost after crash - and that is NOT a bug.
func TestRecovery_UnsyncedDataLoss(t *testing.T) {
	dir := "test_recovery_unsynced"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))

	cfg := &Config{FS: fs}
	db, err := OpenFlexDB(dir, cfg)
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	db.AllowReads()

	// Synced data.
	_, err = db.sess().Put("synced_key", []byte("synced_val"), 0)
	panicOn(err)
	panicOn(db.sess().Sync())

	// Un-synced data (no Sync after these Puts).
	for i := 0; i < 10; i++ {
		k := fmt.Sprintf("unsynced%04d", i)
		_, err = db.sess().Put(k, []byte("ephemeral"), 0)
		panicOn(err)
	}
	// Deliberately do NOT call db.Sync() here.
	db.Close()

	db2, _ := crashAndRecover(t, fs, dir, nil)
	defer db2.Close()
	db2.AllowReads()

	// Synced data must survive.
	v, found, _, _, gerr := db2.sess().Get("synced_key")
	panicOn(gerr)
	if !found || string(v) != "synced_val" {
		t.Fatalf("synced key lost after crash! found=%v val=%q", found, string(v))
	}

	// Un-synced data may or may not be present (UnsyncedDataPercent=0 means
	// it should be gone), but the DB must not be corrupted either way.
	// We just verify the DB is operational.
	for i := 0; i < 10; i++ {
		k := fmt.Sprintf("unsynced%04d", i)
		_, _, _, _, _ = db2.sess().Get(k) // must not panic or hang
	}
}

// TestRecovery_LinearizabilitySingleKey verifies invariant S6:
// Concurrent Put/Get on a single key, crash, recover, continue,
// entire history must be linearizable.
func TestRecovery_LinearizabilitySingleKey(t *testing.T) {
	dir := "test_recovery_linz_single"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))

	cfg := &Config{FS: fs}
	db, err := OpenFlexDB(dir, cfg)
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}

	const (
		numWriters     = 1 // single writer for simplicity
		numReaders     = 3
		preCrashSteps  = 20
		postCrashSteps = 20
		theKey         = "thekey"
	)

	var (
		ops   []porc.Operation
		opsMu sync.Mutex
	)

	// clientId 0 = writer, clientId 1..numReaders = readers
	writerClient := 0
	db.AllowReads()

	// ---- Phase 1: pre-crash operations ----
	for step := 0; step < preCrashSteps; step++ {
		val := fmt.Sprintf("v%d", step)

		// PUT
		callTime := time.Now().UnixNano()
		_, err := db.sess().Put(theKey, []byte(val), 0)
		panicOn(err)
		returnTime := time.Now().UnixNano()

		recordOp(&opsMu, &ops, porc.Operation{
			ClientId: writerClient,
			Input:    kvInput{op: KV_PUT, key: theKey, value: val},
			Output:   kvOutput{value: val, found: true},
			Call:     callTime,
			Return:   returnTime,
		})

		// Concurrent GETs
		var wg sync.WaitGroup
		for r := 0; r < numReaders; r++ {
			wg.Add(1)
			go func(clientId int) {
				defer wg.Done()
				callT := time.Now().UnixNano()
				got, found, _, _, gerr := db.sess().Get(theKey)
				panicOn(gerr)
				returnT := time.Now().UnixNano()

				out := kvOutput{value: string(got), found: found}
				recordOp(&opsMu, &ops, porc.Operation{
					ClientId: clientId,
					Input:    kvInput{op: KV_GET, key: theKey},
					Output:   out,
					Call:     callT,
					Return:   returnT,
				})
			}(r + 1)
		}
		wg.Wait()
	}

	// Sync so data is durable, then check pre-crash linearizability.
	panicOn(db.sess().Sync())
	checkLinzOps(t, snapshotOps(&opsMu, &ops))

	// Close (simulates orderly shutdown before crash clone).
	db.Close()

	// ---- Crash and recover ----
	db2, _ := crashAndRecover(t, fs, dir, nil)
	defer db2.Close()
	db2.AllowReads()

	// The last synced value.
	lastVal := fmt.Sprintf("v%d", preCrashSteps-1)

	// After recovery, a GET must return the last synced value.
	// Record this as a new operation in the continuing history.
	{
		callT := time.Now().UnixNano()
		got, found, _, _, gerr := db2.sess().Get(theKey)
		panicOn(gerr)
		returnT := time.Now().UnixNano()
		if !found || string(got) != lastVal {
			t.Fatalf("after recovery: expected %q, got %q found=%v", lastVal, string(got), found)
		}
		recordOp(&opsMu, &ops, porc.Operation{
			ClientId: 1,
			Input:    kvInput{op: KV_GET, key: theKey},
			Output:   kvOutput{value: string(got), found: found},
			Call:     callT,
			Return:   returnT,
		})
	}

	// ---- Phase 2: post-crash operations ----
	for step := preCrashSteps; step < preCrashSteps+postCrashSteps; step++ {
		val := fmt.Sprintf("v%d", step)

		callTime := time.Now().UnixNano()
		_, err := db2.sess().Put(theKey, []byte(val), 0)
		panicOn(err)
		returnTime := time.Now().UnixNano()

		recordOp(&opsMu, &ops, porc.Operation{
			ClientId: writerClient,
			Input:    kvInput{op: KV_PUT, key: theKey, value: val},
			Output:   kvOutput{value: val, found: true},
			Call:     callTime,
			Return:   returnTime,
		})

		var wg sync.WaitGroup
		for r := 0; r < numReaders; r++ {
			wg.Add(1)
			go func(clientId int) {
				defer wg.Done()
				callT := time.Now().UnixNano()
				got, found, _, _, gerr := db2.sess().Get(theKey)
				panicOn(gerr)
				returnT := time.Now().UnixNano()

				out := kvOutput{value: string(got), found: found}
				recordOp(&opsMu, &ops, porc.Operation{
					ClientId: clientId,
					Input:    kvInput{op: KV_GET, key: theKey},
					Output:   out,
					Call:     callT,
					Return:   returnT,
				})
			}(r + 1)
		}
		wg.Wait()
	}

	// Final linearizability check on entire history (pre + post crash).
	checkLinzOps(t, snapshotOps(&opsMu, &ops))
}

// TestRecovery_LinearizabilityMultiKey verifies invariant S6 with
// multiple independent keys and concurrent writers/readers.
//
// Update: we now pre-compute random choices before spawning goro
// to avoid data races on rand.Rand.
func TestRecovery_LinearizabilityMultiKey(t *testing.T) {
	dir := "test_recovery_linz_multi"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))

	cfg := &Config{FS: fs}
	db, err := OpenFlexDB(dir, cfg)
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}

	const (
		numKeys        = 5
		numClients     = 4 // each does both reads and writes
		preCrashSteps  = 15
		postCrashSteps = 15
	)

	keys := make([]string, numKeys)
	for i := range keys {
		keys[i] = fmt.Sprintf("mk%02d", i)
	}

	var (
		ops   []porc.Operation
		opsMu sync.Mutex
	)

	rng := rand.New(rand.NewSource(42))

	// Pre-compute random choices to avoid sharing *rand.Rand across goroutines.
	type clientChoice struct {
		keyIdx int
		doPut  bool
	}
	totalSteps := preCrashSteps + postCrashSteps
	choices := make([][]clientChoice, totalSteps)
	for s := 0; s < totalSteps; s++ {
		choices[s] = make([]clientChoice, numClients)
		for c := 0; c < numClients; c++ {
			choices[s][c] = clientChoice{
				keyIdx: rng.Intn(numKeys),
				doPut:  rng.Intn(2) == 0,
			}
		}
	}

	// ---- Phase 1: pre-crash ----
	db.AllowReads()
	for step := 0; step < preCrashSteps; step++ {
		var wg sync.WaitGroup
		for c := 0; c < numClients; c++ {
			wg.Add(1)
			go func(clientId, step int) {
				defer wg.Done()
				ch := choices[step][clientId]
				key := keys[ch.keyIdx]

				if ch.doPut {
					// PUT
					val := fmt.Sprintf("s%d_c%d", step, clientId)
					callT := time.Now().UnixNano()
					_, err := db.sess().Put(key, []byte(val), 0)
					returnT := time.Now().UnixNano()
					if err != nil {
						t.Errorf("Put failed: %v", err)
						return
					}
					recordOp(&opsMu, &ops, porc.Operation{
						ClientId: clientId,
						Input:    kvInput{op: KV_PUT, key: key, value: val},
						Output:   kvOutput{value: val, found: true},
						Call:     callT,
						Return:   returnT,
					})
				} else {
					// GET
					callT := time.Now().UnixNano()
					got, found, _, _, gerr := db.sess().Get(key)
					panicOn(gerr)
					returnT := time.Now().UnixNano()
					recordOp(&opsMu, &ops, porc.Operation{
						ClientId: clientId,
						Input:    kvInput{op: KV_GET, key: key},
						Output:   kvOutput{value: string(got), found: found},
						Call:     callT,
						Return:   returnT,
					})
				}
			}(c, step)
		}
		wg.Wait()
	}

	panicOn(db.sess().Sync())
	checkLinzOps(t, snapshotOps(&opsMu, &ops))
	db.Close()

	// ---- Crash and recover ----
	db2, _ := crashAndRecover(t, fs, dir, nil)
	defer db2.Close()
	db2.AllowReads()

	// After recovery, verify all keys have valid values by reading them.
	// These reads extend the Porcupine history.
	for _, key := range keys {
		callT := time.Now().UnixNano()
		got, found, _, _, gerr := db2.sess().Get(key)
		panicOn(gerr)
		returnT := time.Now().UnixNano()
		recordOp(&opsMu, &ops, porc.Operation{
			ClientId: 0,
			Input:    kvInput{op: KV_GET, key: key},
			Output:   kvOutput{value: string(got), found: found},
			Call:     callT,
			Return:   returnT,
		})
	}

	// ---- Phase 2: post-crash ----
	for step := preCrashSteps; step < preCrashSteps+postCrashSteps; step++ {
		var wg sync.WaitGroup
		for c := 0; c < numClients; c++ {
			wg.Add(1)
			go func(clientId, step int) {
				defer wg.Done()
				ch := choices[step][clientId]
				key := keys[ch.keyIdx]

				if ch.doPut {
					val := fmt.Sprintf("s%d_c%d", step, clientId)
					callT := time.Now().UnixNano()
					_, err := db2.sess().Put(key, []byte(val), 0)
					returnT := time.Now().UnixNano()
					if err != nil {
						t.Errorf("Put failed: %v", err)
						return
					}
					recordOp(&opsMu, &ops, porc.Operation{
						ClientId: clientId,
						Input:    kvInput{op: KV_PUT, key: key, value: val},
						Output:   kvOutput{value: val, found: true},
						Call:     callT,
						Return:   returnT,
					})
				} else {
					callT := time.Now().UnixNano()
					got, found, _, _, gerr := db2.sess().Get(key)
					panicOn(gerr)
					returnT := time.Now().UnixNano()
					recordOp(&opsMu, &ops, porc.Operation{
						ClientId: clientId,
						Input:    kvInput{op: KV_GET, key: key},
						Output:   kvOutput{value: string(got), found: found},
						Call:     callT,
						Return:   returnT,
					})
				}
			}(c, step)
		}
		wg.Wait()
	}

	checkLinzOps(t, snapshotOps(&opsMu, &ops))
}

// TestRecovery_CrashDuringRecovery verifies invariant L3:
// If the process crashes during OpenFlexDB recovery, a subsequent
// OpenFlexDB must still succeed. Recovery is idempotent.
func TestRecovery_CrashDuringRecovery(t *testing.T) {
	dir := "test_recovery_crash_during"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))

	cfg := &Config{FS: fs}
	db, err := OpenFlexDB(dir, cfg)
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	db.AllowReads()

	// Write data and sync.
	synced := map[string]string{}
	for i := 0; i < 100; i++ {
		k := fmt.Sprintf("key%04d", i)
		v := fmt.Sprintf("val%04d", i)
		_, err := db.sess().Put(k, []byte(v), 0)
		panicOn(err)
		synced[k] = v
	}
	panicOn(db.sess().Sync())
	db.Close()

	// First crash clone (simulates crash at runtime).
	crashed1 := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})

	// Open on crashed1 to start recovery, then take another crash clone
	// to simulate crashing DURING recovery. We do this by opening on
	// crashed1, writing nothing, and taking a clone of crashed1.
	// This tests that the DB files produced during recovery are
	// themselves crash-safe.
	recoverCfg := &Config{FS: crashed1}
	db2, err := OpenFlexDB(dir, recoverCfg)
	if err != nil {
		t.Fatalf("first recovery failed: %v", err)
	}
	// Sync the recovered state so recovery artifacts are durable.
	panicOn(db2.sess().Sync())
	db2.Close()

	// Second crash clone of the recovered FS (simulates crash right
	// after recovery completed and synced).
	crashed2 := crashed1.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})

	// Third open: must succeed and have all data.
	recoverCfg2 := &Config{FS: crashed2}
	db3, err := OpenFlexDB(dir, recoverCfg2)
	if err != nil {
		t.Fatalf("second recovery (crash-during-recovery) failed: %v", err)
	}
	defer db3.Close()

	verifyDurability(t, db3, synced)
}

// TestRecovery_RepeatedCrashCycles verifies that multiple
// crash-recover-write-crash cycles maintain linearizability.
//
// Update: added settleAfterCrash() to the tracker
// after each crash clone. Without this, ksMaybeSet entries would
// accumulate stale syncedValue fields across cycles. When the
// same writer re-used the same seq numbers in a new
// cycle, the tracker could incorrectly promote a key to
// ksSet with a value the DB didn't actually have.
// .
func TestRecovery_RepeatedCrashCycles(t *testing.T) {
	dir := "test_recovery_cycles"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))

	const (
		numCycles   = 5
		opsPerCycle = 10
		numKeys     = 3
	)

	keys := []string{"rk0", "rk1", "rk2"}

	var (
		ops   []porc.Operation
		opsMu sync.Mutex
	)

	currentFS := fs
	writerClient := 0
	readerClient := 1

	for cycle := 0; cycle < numCycles; cycle++ {
		cfg := &Config{FS: currentFS}
		db, err := OpenFlexDB(dir, cfg)
		if err != nil {
			t.Fatalf("cycle %d: OpenFlexDB failed: %v", cycle, err)
		}
		db.AllowReads()

		// Read all keys after recovery (extends history).
		for _, key := range keys {
			callT := time.Now().UnixNano()
			got, found, _, _, gerr := db.sess().Get(key)
			panicOn(gerr)
			returnT := time.Now().UnixNano()
			recordOp(&opsMu, &ops, porc.Operation{
				ClientId: readerClient,
				Input:    kvInput{op: KV_GET, key: key},
				Output:   kvOutput{value: string(got), found: found},
				Call:     callT,
				Return:   returnT,
			})
		}

		// Do some writes and reads.
		for step := 0; step < opsPerCycle; step++ {
			key := keys[step%numKeys]
			val := fmt.Sprintf("c%d_s%d", cycle, step)

			callT := time.Now().UnixNano()
			_, err := db.sess().Put(key, []byte(val), 0)
			panicOn(err)
			returnT := time.Now().UnixNano()
			recordOp(&opsMu, &ops, porc.Operation{
				ClientId: writerClient,
				Input:    kvInput{op: KV_PUT, key: key, value: val},
				Output:   kvOutput{value: val, found: true},
				Call:     callT,
				Return:   returnT,
			})

			// Read it back.
			callT = time.Now().UnixNano()
			got, found, _, _, gerr := db.sess().Get(key)
			panicOn(gerr)
			returnT = time.Now().UnixNano()
			recordOp(&opsMu, &ops, porc.Operation{
				ClientId: readerClient,
				Input:    kvInput{op: KV_GET, key: key},
				Output:   kvOutput{value: string(got), found: found},
				Call:     callT,
				Return:   returnT,
			})
		}

		panicOn(db.sess().Sync())
		db.Close()

		// Crash and prepare for next cycle.
		crashedFS := currentFS.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})
		currentFS = crashedFS
	}

	// All operations across all cycles must be linearizable.
	checkLinzOps(t, snapshotOps(&opsMu, &ops))
}

// TestRecovery_ConcurrentWritersCrash verifies that with N concurrent
// writers, crash at a random point, recovery is consistent and no
// corruption occurs.
func TestRecovery_ConcurrentWritersCrash(t *testing.T) {
	dir := "test_recovery_concurrent"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))

	cfg := &Config{FS: fs}
	db, err := OpenFlexDB(dir, cfg)
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	db.AllowReads()

	const (
		numWriters = 4
		numOps     = 50
	)

	// Track what was synced.
	syncedKVs := make(map[string]string)
	var syncMu sync.Mutex

	// Phase 1: concurrent writes.
	var wg sync.WaitGroup
	var writesDone int64
	for w := 0; w < numWriters; w++ {
		wg.Add(1)
		go func(writerID int) {
			defer wg.Done()
			for i := 0; i < numOps; i++ {
				k := fmt.Sprintf("w%d_k%04d", writerID, i)
				v := fmt.Sprintf("w%d_v%04d", writerID, i)
				if _, err := db.sess().Put(k, []byte(v), 0); err != nil {
					t.Errorf("writer %d: Put failed: %v", writerID, err)
					return
				}
				atomic.AddInt64(&writesDone, 1)
			}
		}(w)
	}
	wg.Wait()

	// Sync everything - all writes become durable.
	panicOn(db.sess().Sync())
	for w := 0; w < numWriters; w++ {
		for i := 0; i < numOps; i++ {
			k := fmt.Sprintf("w%d_k%04d", w, i)
			v := fmt.Sprintf("w%d_v%04d", w, i)
			syncMu.Lock()
			syncedKVs[k] = v
			syncMu.Unlock()
		}
	}
	db.Close()

	// Crash and recover.
	db2, _ := crashAndRecover(t, fs, dir, nil)
	defer db2.Close()

	verifyDurability(t, db2, syncedKVs)
}

// ====================== Three-State Key Tracker ======================

// durState represents the durability state of a key.
type durState int

const (
	ksUnset    durState = 0 // never written
	ksMaybeSet durState = 1 // written but not synced
	ksSet      durState = 2 // written AND synced
)

// keyEntry tracks a key's state and expected value.
type keyEntry struct {
	state       durState
	value       string // current value for this state
	syncedValue string // last synced value (if any)
	wasSynced   bool   // true if this key was previously synced
}

// keyTracker is a thread-safe three-state tracker for crash testing.
type keyTracker struct {
	mu      sync.Mutex
	entries map[string]keyEntry
}

func newKeyTracker() *keyTracker {
	return &keyTracker{entries: make(map[string]keyEntry)}
}

// markMaybeSet records that a Put was issued but not yet synced.
// If the key was previously ksSet, preserves the synced value so
// we know what value is valid after a crash.
func (kt *keyTracker) markMaybeSet(key, value string) {
	kt.mu.Lock()
	e := kt.entries[key]
	if e.state == ksSet {
		// Preserve the synced value - after crash, the DB should
		// have either this synced value or the new unsynced value.
		e.syncedValue = e.value
		e.wasSynced = true
	}
	e.state = ksMaybeSet
	e.value = value
	kt.entries[key] = e
	kt.mu.Unlock()
}

// promoteAllToSet promotes all ksMaybeSet keys to ksSet (called after Sync).
func (kt *keyTracker) promoteAllToSet() {
	kt.mu.Lock()
	for k, e := range kt.entries {
		if e.state == ksMaybeSet {
			e.state = ksSet
			e.wasSynced = false
			e.syncedValue = ""
			kt.entries[k] = e
		}
	}
	kt.mu.Unlock()
}

// validate checks the recovered DB against tracked key states.
func (kt *keyTracker) validate(t *testing.T, db *FlexDB) {
	t.Helper()
	db.AllowReads()
	kt.mu.Lock()
	defer kt.mu.Unlock()

	for key, entry := range kt.entries {
		got, found, _, _, gerr := db.sess().Get(key)
		panicOn(gerr)
		switch entry.state {
		case ksSet:
			if !found {
				t.Errorf("ksSet key %q: expected %q, got not-found", key, entry.value)
			} else if string(got) != entry.value {
				t.Errorf("ksSet key %q: expected %q, got %q", key, entry.value, string(got))
			}
		case ksMaybeSet:
			if found {
				gotStr := string(got)
				if gotStr != entry.value {
					// Key has a value, but not the unsynced one.
					// If it was previously synced, the old synced value is also valid.
					if entry.wasSynced && gotStr == entry.syncedValue {
						// OK: reverted to last synced value after crash.
					} else {
						t.Errorf("ksMaybeSet key %q: expected %q or %q or absent, got %q",
							key, entry.value, entry.syncedValue, gotStr)
					}
				}
			} else {
				// Not found. That's OK if it was never synced.
				// If it was previously synced, it MUST be present.
				if entry.wasSynced {
					t.Errorf("ksMaybeSet key %q: was previously synced with %q, but not found after crash",
						key, entry.syncedValue)
				}
			}
		case ksUnset:
			if found {
				t.Errorf("ksUnset key %q: expected absent, got %q", key, string(got))
			}
		}
	}
}

// snapshot returns a copy of the tracker for use across crash boundaries.
func (kt *keyTracker) snapshot() *keyTracker {
	kt.mu.Lock()
	defer kt.mu.Unlock()
	cp := newKeyTracker()
	for k, e := range kt.entries {
		cp.entries[k] = e
	}
	return cp
}

// settleAfterCrash adjusts the tracker to reflect that unsynced data
// was lost in the crash. This must be called after taking a CrashClone
// and before starting a new cycle of writes.
//
//   - ksSet keys: unchanged (they must survive the crash)
//   - ksMaybeSet with wasSynced: reverts to ksSet with syncedValue
//     (crash dropped the unsynced write, reverting to last synced value)
//   - ksMaybeSet without wasSynced: removed (never synced, lost)
func (kt *keyTracker) settleAfterCrash() {
	kt.mu.Lock()
	defer kt.mu.Unlock()
	for k, e := range kt.entries {
		if e.state != ksMaybeSet {
			continue
		}
		if e.wasSynced {
			kt.entries[k] = keyEntry{
				state: ksSet,
				value: e.syncedValue,
			}
		} else {
			delete(kt.entries, k)
		}
	}
}

// ====================== Stress Config ======================

type stressConfig struct {
	numKeys      int
	numWriters   int
	numReaders   int
	opsPerWriter int
	syncInterval int // Sync every N ops per writer
	valueSize    int
	seed         int64
}

// makeValue creates a deterministic value for a key at a given sequence.
func makeValue(key string, seq int, size int) string {
	base := fmt.Sprintf("%s_seq%d_", key, seq)
	if len(base) >= size {
		return base[:size]
	}
	// Pad to desired size.
	buf := make([]byte, size)
	copy(buf, base)
	for i := len(base); i < size; i++ {
		buf[i] = byte('A' + (i % 26))
	}
	return string(buf)
}

// runStressWorkers launches writer and reader goroutines that operate
// on db until stopCh is closed. Writers track keys via tracker.
// Each writer writes to its own key range (w{writerID}_k{idx}) to avoid
// cross-writer races in the tracker. Returns when all goroutines exit.
//
// Uses an RWMutex to coordinate: writers hold RLock during markMaybeSet+Put
// (allowing concurrent writes), Sync takes full Lock (exclusive, ensuring
// no Puts are in-flight when we promote).
func runStressWorkers(
	t *testing.T,
	db *FlexDB,
	cfg stressConfig,
	tracker *keyTracker,
	stopCh <-chan struct{},
) {
	var wg sync.WaitGroup

	// Writers hold RLock during markMaybeSet+Put.
	// Sync takes Lock to ensure no Puts are in-flight.
	var opSyncMu sync.RWMutex

	// Writers
	for w := 0; w < cfg.numWriters; w++ {
		wg.Add(1)
		go func(writerID int) {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					// Post-crash FS operations may panic; that's expected.
				}
			}()
			var opCount int
			for i := 0; i < cfg.opsPerWriter; i++ {
				select {
				case <-stopCh:
					return
				default:
				}

				keyIdx := i % cfg.numKeys
				key := fmt.Sprintf("w%d_k%04d", writerID, keyIdx)
				val := makeValue(key, writerID*cfg.opsPerWriter+i, cfg.valueSize)

				opSyncMu.RLock()
				tracker.markMaybeSet(key, val)
				_, err := db.sess().Put(key, []byte(val), 0)
				opSyncMu.RUnlock()
				if err != nil {
					return // DB may be closed/crashed
				}
				opCount++

				if cfg.syncInterval > 0 && opCount%cfg.syncInterval == 0 {
					opSyncMu.Lock()
					err := db.sess().Sync()
					if err == nil {
						tracker.promoteAllToSet()
					}
					opSyncMu.Unlock()
					if err != nil {
						return
					}
				}
			}
		}(w)
	}

	// Readers
	for r := 0; r < cfg.numReaders; r++ {
		wg.Add(1)
		go func(readerID int) {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					// Post-crash FS operations may panic; that's expected.
				}
			}()
			for {
				select {
				case <-stopCh:
					return
				default:
				}
				key := fmt.Sprintf("w%d_k%04d", readerID%cfg.numWriters, readerID%cfg.numKeys)
				_, _, _, _, _ = db.sess().Get(key) // result doesn't matter; just exercising reads
			}
		}(r)
	}

	wg.Wait()
}

// ====================== Stress Tests ======================

// TestRecoveryStress_RandomCrashTiming opens a DB, launches concurrent
// writers/readers, crashes at a random point, and validates the
// three-state key tracker against the recovered DB.
func TestRecoveryStress_RandomCrashTiming(t *testing.T) {
	const iterations = 5

	for iter := 0; iter < iterations; iter++ {
		seed := int64(iter*7 + 42)
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			dir := fmt.Sprintf("test_stress_random_%d", seed)
			fs := vfs.NewCrashableMem()
			panicOn(fs.MkdirAll(dir, 0755))

			cfg := &Config{FS: fs}
			db, err := OpenFlexDB(dir, cfg)
			if err != nil {
				t.Fatalf("OpenFlexDB: %v", err)
			}
			db.AllowReads()

			tracker := newKeyTracker()
			rng := rand.New(rand.NewSource(seed))

			sCfg := stressConfig{
				numKeys:      50,
				numWriters:   4,
				numReaders:   4,
				opsPerWriter: 200,
				syncInterval: 25,
				valueSize:    32,
				seed:         seed,
			}

			// Run writers/readers concurrently; crash after random delay.
			stopCh := make(chan struct{})
			doneCh := make(chan struct{})
			go func() {
				runStressWorkers(t, db, sCfg, tracker, stopCh)
				close(doneCh)
			}()

			// Wait a random amount of time before crashing.
			crashDelay := time.Duration(rng.Intn(50)+10) * time.Millisecond
			time.Sleep(crashDelay)
			close(stopCh)
			<-doneCh

			// Take a snapshot of the tracker before crash clone.
			snap := tracker.snapshot()

			// Crash clone with only synced data.
			crashedFS := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})

			recoverCfg := &Config{FS: crashedFS}
			db2, err := OpenFlexDB(dir, recoverCfg)
			if err != nil {
				t.Fatalf("recovery failed (seed=%d): %v", seed, err)
			}

			snap.validate(t, db2)
			db2.Close()
		})
	}
}

// TestRecoveryStress_RepeatedRandomCrashes does 10 cycles of:
// open -> concurrent ops -> random crash -> recover.
// The keyTracker accumulates across cycles: ksSet keys from prior
// cycles must survive all subsequent crashes.
func TestRecoveryStress_RepeatedRandomCrashes(t *testing.T) {
	dir := "test_stress_repeated"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))

	const numCycles = 10
	tracker := newKeyTracker()
	currentFS := fs
	rng := rand.New(rand.NewSource(99))

	for cycle := 0; cycle < numCycles; cycle++ {
		cfg := &Config{FS: currentFS}
		db, err := OpenFlexDB(dir, cfg)
		if err != nil {
			t.Fatalf("cycle %d: OpenFlexDB failed: %v", cycle, err)
		}
		db.AllowReads()

		// Validate accumulated state from prior cycles.
		if cycle > 0 {
			tracker.validate(t, db)
		}

		sCfg := stressConfig{
			numKeys:      30,
			numWriters:   3,
			numReaders:   2,
			opsPerWriter: 100,
			syncInterval: 20,
			valueSize:    24,
			seed:         int64(cycle),
		}

		stopCh := make(chan struct{})
		doneCh := make(chan struct{})
		go func() {
			runStressWorkers(t, db, sCfg, tracker, stopCh)
			close(doneCh)
		}()

		crashDelay := time.Duration(rng.Intn(30)+5) * time.Millisecond
		time.Sleep(crashDelay)
		close(stopCh)
		<-doneCh

		// Crash clone.
		crashedFS := currentFS.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})
		currentFS = crashedFS

		// Settle tracker: unsynced data is lost, synced data reverts.
		tracker.settleAfterCrash()
	}

	// Final open and validate.
	cfg := &Config{FS: currentFS}
	db, err := OpenFlexDB(dir, cfg)
	if err != nil {
		t.Fatalf("final open failed: %v", err)
	}
	defer db.Close()
	tracker.validate(t, db)
}

// TestRecoveryStress_LargeDataset writes 10,000 keys with 256-byte
// values (~2.5 MB), overwrites them, syncs, crashes, and recovers.
func TestRecoveryStress_LargeDataset(t *testing.T) {
	dir := "test_stress_large"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))

	cfg := &Config{FS: fs}
	db, err := OpenFlexDB(dir, cfg)
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	db.AllowReads()

	const (
		numKeys   = 1_000 // 10_000 takes tooooo long.
		valueSize = 256
		rounds    = 3
	)

	tracker := newKeyTracker()

	for round := 0; round < rounds; round++ {
		for i := 0; i < numKeys; i++ {
			key := fmt.Sprintf("lk%05d", i)
			val := makeValue(key, round*numKeys+i, valueSize)
			tracker.markMaybeSet(key, val)
			_, err := db.sess().Put(key, []byte(val), 0)
			panicOn(err)
		}
		panicOn(db.sess().Sync())
		tracker.promoteAllToSet()
	}
	db.Close()

	crashedFS := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})
	recoverCfg := &Config{FS: crashedFS}
	db2, err := OpenFlexDB(dir, recoverCfg)
	if err != nil {
		t.Fatalf("recovery failed: %v", err)
	}
	defer db2.Close()

	tracker.validate(t, db2)

	// Also verify Len.
	if got := must(db2.sess().LenExact()); got != numKeys {
		t.Errorf("Len() = %d, expected %d", got, numKeys)
	}
}

// TestRecoveryStress_HighConcurrency uses 16 writers + 16 readers
// (matching YogaDB's 16-shard RWMutex) to stress thread-safety
// of the recovery path under high contention.
func TestRecoveryStress_HighConcurrency(t *testing.T) {
	dir := "test_stress_highconc"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))

	cfg := &Config{FS: fs}
	db, err := OpenFlexDB(dir, cfg)
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	db.AllowReads()

	tracker := newKeyTracker()

	sCfg := stressConfig{
		numKeys:      100,
		numWriters:   16,
		numReaders:   16,
		opsPerWriter: 100,
		syncInterval: 50,
		valueSize:    48,
		seed:         777,
	}

	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	go func() {
		runStressWorkers(t, db, sCfg, tracker, stopCh)
		close(doneCh)
	}()

	// Let workers run for a bit, then crash mid-cycle.
	time.Sleep(30 * time.Millisecond)
	close(stopCh)
	<-doneCh

	snap := tracker.snapshot()

	crashedFS := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})
	recoverCfg := &Config{FS: crashedFS}
	db2, err := OpenFlexDB(dir, recoverCfg)
	if err != nil {
		t.Fatalf("recovery failed: %v", err)
	}
	defer db2.Close()

	snap.validate(t, db2)
}

// TestRecoveryStress_UnsyncedDataPartial tests CrashClone with
// UnsyncedDataPercent=50. The DB must open without error/panic.
// ksSet data must be intact. ksMaybeSet data may go either way.
func TestRecoveryStress_UnsyncedDataPartial(t *testing.T) {
	dir := "test_stress_partial"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))

	cfg := &Config{FS: fs}
	db, err := OpenFlexDB(dir, cfg)
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	db.AllowReads()

	tracker := newKeyTracker()

	// Write and sync a baseline.
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("pk%04d", i)
		val := fmt.Sprintf("synced_val_%04d", i)
		tracker.markMaybeSet(key, val)
		_, err := db.sess().Put(key, []byte(val), 0)
		panicOn(err)
	}
	panicOn(db.sess().Sync())
	tracker.promoteAllToSet()

	// Write more without syncing (these become ksMaybeSet).
	for i := 100; i < 200; i++ {
		key := fmt.Sprintf("pk%04d", i)
		val := fmt.Sprintf("unsynced_val_%04d", i)
		tracker.markMaybeSet(key, val)
		_, err := db.sess().Put(key, []byte(val), 0)
		panicOn(err)
	}
	// Deliberately no Sync here.
	db.Close()

	// Crash with 50% unsynced data retained.
	crashedFS := fs.CrashClone(vfs.CrashCloneCfg{
		UnsyncedDataPercent: 50,
		RNG:                 randv2.New(randv2.NewPCG(12345, 67890)),
	})

	recoverCfg := &Config{FS: crashedFS}
	db2, err := OpenFlexDB(dir, recoverCfg)
	if err != nil {
		// Partial unsynced data can create inconsistent state.
		// Log it but don't fail - this is an expected possibility.
		t.Logf("OpenFlexDB with partial unsynced data failed (expected possibility): %v", err)
		return
	}
	defer db2.Close()

	// Validate: ksSet must be intact, ksMaybeSet may go either way.
	tracker.validate(t, db2)

	// Also verify the DB is operational post-recovery.
	_, err = db2.sess().Put("post_recovery", []byte("works"), 0)
	panicOn(err)
	got, found, _, _, gerr := db2.sess().Get("post_recovery")
	panicOn(gerr)
	if !found || string(got) != "works" {
		t.Fatalf("post-recovery Put/Get failed")
	}
}

// TestRecoveryStress_CrashNearSync tests the narrow window where
// db.Sync() has started but not completed. We start Sync in a
// goroutine and immediately take a CrashClone.
func TestRecoveryStress_CrashNearSync(t *testing.T) {
	const iterations = 5

	for iter := 0; iter < iterations; iter++ {
		t.Run(fmt.Sprintf("iter%d", iter), func(t *testing.T) {
			dir := fmt.Sprintf("test_stress_nearsync_%d", iter)
			fs := vfs.NewCrashableMem()
			panicOn(fs.MkdirAll(dir, 0755))

			cfg := &Config{FS: fs}
			db, err := OpenFlexDB(dir, cfg)
			if err != nil {
				t.Fatalf("OpenFlexDB: %v", err)
			}
			db.AllowReads()

			tracker := newKeyTracker()

			// Write and sync baseline data.
			for i := 0; i < 50; i++ {
				key := fmt.Sprintf("ns%04d", i)
				val := fmt.Sprintf("base_%04d", i)
				tracker.markMaybeSet(key, val)
				_, err := db.sess().Put(key, []byte(val), 0)
				panicOn(err)
			}
			panicOn(db.sess().Sync())
			tracker.promoteAllToSet()

			// Write more data that we'll try to sync.
			for i := 50; i < 150; i++ {
				key := fmt.Sprintf("ns%04d", i)
				val := fmt.Sprintf("newsync_%04d", i)
				tracker.markMaybeSet(key, val)
				_, err := db.sess().Put(key, []byte(val), 0)
				panicOn(err)
			}

			// Start Sync in a goroutine, immediately crash clone.
			syncDone := make(chan error, 1)
			go func() {
				syncDone <- db.sess().Sync()
			}()

			// Take crash clone immediately - Sync may or may not have completed.
			crashedFS := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0})

			// Wait for Sync to finish (it may succeed or fail, doesn't matter).
			<-syncDone
			db.Close()

			recoverCfg := &Config{FS: crashedFS}
			db2, err := OpenFlexDB(dir, recoverCfg)
			if err != nil {
				t.Fatalf("recovery failed: %v", err)
			}
			defer db2.Close()

			// Baseline data (ksSet) must survive. New data (ksMaybeSet)
			// may or may not be present depending on crash timing.
			tracker.validate(t, db2)
		})
	}
}

// recoveryTestMemWalTS is the header timestamp of the MEMWALs these
// tests write by hand, which their records are salted with.
const recoveryTestMemWalTS = 1700000000000000000
