package yogadb

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"
	"time"
)

// The multi-version memtable of MVCC.md, section 3.2.

// TestKeyStableVersionsAt: an overwrite keeps the version it replaces, and
// a read at snapshot S finds the newest version at or below S.
func TestKeyStableVersionsAt(t *testing.T) {
	s := newTestKeyStable(4)
	put := func(key, val string, h HLC) {
		s.set(KV{Key: key, Value: []byte(val), Hlc: h}, true)
	}
	put("a", "a10", 10)
	put("b", "b15", 15)
	put("a", "a20", 20)
	put("a", "a30", 30)

	cases := []struct {
		key   string
		S     HLC
		want  string
		found bool
	}{
		{"a", 5, "", false},
		{"a", 10, "a10", true},
		{"a", 19, "a10", true},
		{"a", 20, "a20", true},
		{"a", 29, "a20", true},
		{"a", 30, "a30", true},
		{"a", 1 << 40, "a30", true},
		{"b", 14, "", false},
		{"b", 15, "b15", true},
		{"c", 100, "", false},
	}
	for _, c := range cases {
		kv, found := s.getAt(c.key, c.S, true)
		if found != c.found || (found && string(kv.Value) != c.want) {
			t.Fatalf("getAt(%q, %d) = %q, %v; want %q, %v", c.key, c.S, kv.Value, found, c.want, c.found)
		}
	}
	// The newest version is what get returns.
	if kv, _ := s.get("a", true); string(kv.Value) != "a30" {
		t.Fatalf("get(a) = %q", kv.Value)
	}
	// clear forgets the old versions too.
	s.clear(true)
	put("a", "a40", 40)
	if _, found := s.getAt("a", 35, true); found {
		t.Fatal("old version survived clear")
	}
}

// TestGetNotBlockedByKeyLock: a Get does not wait for a writer that holds
// its key's lock, which a Merge holds across its callback and a VLOG fsync.
func TestGetNotBlockedByKeyLock(t *testing.T) {
	db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true})
	panicOn(err)
	defer db.Close()
	db.AllowReads()
	_, err = db.sess().Put("k", []byte("v1"), 0)
	panicOn(err)

	mu := db.mt.keyLock(memHash("k"))
	mu.Lock()
	done := make(chan []byte, 1)
	go func() {
		v, _, _, _, err := db.sess().Get("k")
		panicOn(err)
		done <- v
	}()
	select {
	case v := <-done:
		mu.Unlock()
		if string(v) != "v1" {
			t.Fatalf("Get = %q", v)
		}
	case <-time.After(2 * time.Second):
		mu.Unlock()
		<-done
		t.Fatal("Get waited for the key lock")
	}
}

// TestKeyStableVersionsFloor: when the version an overwrite replaces is at
// or below the floor (every snapshot is at or above it), the older ones are
// dropped and the slot's old-version entry is reused.
func TestKeyStableVersionsFloor(t *testing.T) {
	s := newTestKeyStable(4)
	put := func(val string, h, floor HLC) int {
		_, _, freed := s.setHV(&KV{Key: "a", Value: []byte(val), Hlc: h}, memHash("a"), true, floor)
		return freed
	}
	put("a10", 10, 0)
	put("a20", 20, 0) // floor 0 keeps everything
	if s.liveVers() != 2 {
		t.Fatalf("versions = %d", s.liveVers())
	}
	// A reader below 20 may exist (floor 15): keep a10 too.
	put("a30", 30, 15)
	if s.liveVers() != 3 {
		t.Fatalf("versions = %d", s.liveVers())
	}
	if kv, ok := s.getAt("a", 12, true); !ok || string(kv.Value) != "a10" {
		t.Fatalf("getAt(12) = %q %v", kv.Value, ok)
	}
	// Every snapshot is now at or above 30: a40 replaces a30, which is
	// all any reader can want besides a40.
	// a20 and a10 go, 24+1+3 bytes each.
	if freed := put("a40", 40, 30); freed != 56 {
		t.Fatalf("freed %d, want 56", freed)
	}
	if s.liveVers() != 2 || s.nvers > 4 { // a record is taken before the drop frees one
		t.Fatalf("versions grew to %d (records %d)", s.liveVers(), s.nvers)
	}
	for i := 0; i < 100; i++ {
		// Each drops the version two back: a30 and a40 (28 bytes), then
		// ax (27).
		want := 27
		if i < 2 {
			want = 28
		}
		if freed := put("ax", HLC(50+i), HLC(49+i)); freed != want {
			t.Fatalf("put %d freed %d, want %d", i, freed, want)
		}
	}
	if s.liveVers() != 2 || s.nvers > 4 { // a record is taken before the drop frees one
		t.Fatalf("versions grew to %d (records %d)", s.liveVers(), s.nvers)
	}
	if kv, ok := s.getAt("a", 148, true); !ok || string(kv.Value) != "ax" || kv.Hlc != 148 {
		t.Fatalf("getAt(148) = %q %v %v", kv.Value, kv.Hlc, ok)
	}
	if _, ok := s.getAt("a", 20, true); ok {
		t.Fatal("dropped version still found")
	}
}

// TestKeyStableVersionsModel: random writes of a few keys, with a floor
// that rises now and then, against a model that keeps every version. At
// every snapshot at or above the floor, a read gets what the model has,
// and freed adds up to the versions the chains no longer hold.
func TestKeyStableVersionsModel(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for trial := 0; trial < 50; trial++ {
		s := newTestKeyStable(4)
		var mv mvccState
		mv.init(1, make([]readStripe, 1))
		s.mv = &mv
		type ver struct {
			hlc HLC
			val string
		}
		model := map[string][]ver{}
		keys := []string{"a", "b", "c", "d", "e"}
		var floor HLC
		held := 0 // bytes of the versions the table holds, by setHV's count
		for hlc := HLC(1); hlc < 400; hlc++ {
			if rng.Intn(4) == 0 {
				floor += HLC(rng.Intn(int(hlc - floor)))
			}
			k := keys[rng.Intn(len(keys))]
			v := fmt.Sprintf("%s%d%s", k, hlc, strings.Repeat("x", rng.Intn(9)))
			kv := KV{Key: k, Value: []byte(v), Hlc: hlc}
			_, _, freed := s.setHV(&kv, memHash(k), false, floor)
			held += kvSizeApprox(&kv) - freed
			model[k] = append(model[k], ver{hlc, v})

			inChains := 0
			for _, k := range keys {
				en, slot := s.findEnt(k, memHash(k))
				if en == nil {
					continue
				}
				hd := en.head.Load()
				for e := hd; e > 0; e = s.ver(e).prev.Load() {
					inChains += kvSizeApprox(s.vkv(e))
				}
				for S := floor; S <= hlc; S++ {
					var want *ver
					for i := range model[k] {
						if model[k][i].hlc <= S {
							want = &model[k][i]
						}
					}
					got, ok := s.slotAt(slot, S, true)
					if (want != nil) != ok || (ok && string(got.Value) != want.val) {
						t.Fatalf("trial %d hlc %d key %s S %d (floor %d): got %q %v, want %v", trial, hlc, k, S, floor, got.Value, ok, want)
					}
				}
			}
			if inChains != held {
				t.Fatalf("trial %d hlc %d: chains hold %d bytes, writes minus freed %d", trial, hlc, inChains, held)
			}
		}
	}
}
