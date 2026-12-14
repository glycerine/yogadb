package yogadb

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/cespare/xxhash/v2"
)

func TestKeyStableAddFindAndSortedOrder(t *testing.T) {
	s := newTestKeyStable(16)
	model := make(map[string]int)
	for _, key := range [][]byte{
		[]byte("delta"),
		[]byte("alpha"),
		[]byte("charlie"),
		[]byte("bravo"),
		nil,
		[]byte("bravo\x00"),
		[]byte("apple"),
	} {
		idx := s.addKey(key)
		model[string(key)] = idx
	}

	want := []string{"", "alpha", "apple", "bravo", "bravo\x00", "charlie", "delta"}
	if got := keyStableSortedKeys(s); !slices.Equal(got, want) {
		t.Fatalf("sorted keys = %#v, want %#v", got, want)
	}
	assertKeyStableMatchesModel(t, s, model)

	kvsBefore, sortedBefore := s.nslots, len(s.sorted)
	dup := s.addKey([]byte("charlie"))
	if dup != model["charlie"] {
		t.Fatalf("duplicate add returned kv index %d, want %d", dup, model["charlie"])
	}
	if s.nslots != kvsBefore || len(s.sorted) != sortedBefore {
		t.Fatalf("duplicate add changed lengths: kvs=%d/%d sorted=%d/%d",
			s.nslots, kvsBefore, len(s.sorted), sortedBefore)
	}
	assertKeyStableMatchesModel(t, s, model)

	for _, tc := range []struct {
		needle string
		where  int
	}{
		{needle: "aardvark", where: 1},
		{needle: "bravo\x01", where: 5},
		{needle: "zz", where: len(want)},
	} {
		where, found := s.findKey([]byte(tc.needle))
		if found || where != tc.where {
			t.Fatalf("findKey(%q) = (%d, %v), want (%d, false)", tc.needle, where, found, tc.where)
		}
	}
}

func TestKeyStableConstructorsAndCapHints(t *testing.T) {
	s := makeTestKeyStable(3)
	if s.Len() != 0 {
		t.Fatalf("fresh makeKeyStable Len = %d, want 0", s.Len())
	}
	if cap(s.sorted) < 3 {
		t.Fatalf("makeTestKeyStable(3) capacity sorted=%d, want at least 3", cap(s.sorted))
	}

	defaultSized := makeTestKeyStable(0)
	if got, want := cap(defaultSized.sorted), 256<<10; got < want {
		t.Fatalf("makeTestKeyStable(0) sorted cap = %d, want at least %d", got, want)
	}

	sp := newTestKeyStable(2)
	if sp == nil {
		t.Fatal("newKeyStable returned nil")
	}
	if cap(sp.sorted) < 2 {
		t.Fatalf("newTestKeyStable(2) sorted cap = %d, want at least 2", cap(sp.sorted))
	}
}

func TestKeyStableCopiesInputBytes(t *testing.T) {
	s := newTestKeyStable(1)
	key := []byte("mutable")
	idx := s.addKey(key)
	for i := range key {
		key[i] = 'x'
	}

	if got := string(s.at(idx)); got != "mutable" {
		t.Fatalf("stored key = %q after input mutation, want %q", got, "mutable")
	}
	if _, found := s.findKey([]byte("mutable")); !found {
		t.Fatal("findKey should still find the original copied key")
	}
	if _, found := s.findKey(key); found {
		t.Fatalf("findKey found mutated caller buffer %q", key)
	}
}

func TestKeyStableAppendHelpersAndHashChains(t *testing.T) {
	s := newTestKeyStable(8)

	s.ix.Store(nil)
	h := xxhash.Sum64String("nil-map")
	nilMapIdx := s.appendKeyString("nil-map", h)
	if got, found := s.findSlotByString("nil-map", h); !found || got != nilMapIdx {
		t.Fatalf("appendKeyString with nil headmap find = (%d, %v), want (%d, true)", got, found, nilMapIdx)
	}

	bytesIdx := s.appendKeyBytes([]byte("bytes"), xxhash.Sum64([]byte("bytes")))
	stringIdx := s.appendKeyString("string", xxhash.Sum64String("string"))
	if got := string(s.at(bytesIdx)); got != "bytes" {
		t.Fatalf("appendKeyBytes stored %q, want bytes", got)
	}
	if got := string(s.at(stringIdx)); got != "string" {
		t.Fatalf("appendKeyString stored %q, want string", got)
	}
	if !s.sortedDirty {
		t.Fatal("append helpers should mark sortedDirty")
	}
	h = xxhash.Sum64String("bytes")
	if got, found := s.findSlotByBytes([]byte("bytes"), h); !found || got != bytesIdx {
		t.Fatalf("findSlotByBytes(bytes) = (%d, %v), want (%d, true)", got, found, bytesIdx)
	}
	h = xxhash.Sum64String("string")
	if got, found := s.findSlotByString("string", h); !found || got != stringIdx {
		t.Fatalf("findSlotByString(string) = (%d, %v), want (%d, true)", got, found, stringIdx)
	}

	// Two slots of one key (only a test makes them): the index probes
	// past a removed one to the other.
	h = xxhash.Sum64String("dup")
	first := s.appendKeyString("dup", h)
	second := s.appendKeyString("dup", h)
	if got, found := s.findSlotByString("dup", h); !found || got != first {
		t.Fatalf("findSlotByString(dup) = (%d, %v), want first %d", got, found, first)
	}

	s.removeSlotFromHeadmap(first)
	if got, found := s.findSlotByString("dup", h); !found || got != second {
		t.Fatalf("after first's removal findSlotByString(dup) = (%d, %v), want second %d", got, found, second)
	}

	s.removeSlotFromHeadmap(second)
	if _, found := s.findSlotByString("dup", h); found {
		t.Fatal("after removing both duplicate chain entries, dup should not be found")
	}
}

func TestKeyStableEnsureHeadmapRebuildSkipsDeletedKeys(t *testing.T) {
	s := newTestKeyStable(4)
	oldA := s.addKey([]byte("a"))
	bIdx := s.addKey([]byte("b"))
	if !s.delKey([]byte("a")) {
		t.Fatal("delKey(a) = false, want true")
	}

	s.rebuildIndex(s.nslots, -1, 0)
	ha := xxhash.Sum64String("a")
	hb := xxhash.Sum64String("b")
	if got, found := s.findSlotByBytes([]byte("a"), ha); found {
		t.Fatalf("rebuilt headmap found deleted key a at stable index %d", got)
	}
	if got, found := s.findSlotByString("b", hb); !found || got != bIdx {
		t.Fatalf("rebuilt headmap findSlotByString(b) = (%d, %v), want (%d, true)", got, found, bIdx)
	}

	newA := s.addKey([]byte("a"))
	if newA == oldA {
		t.Fatalf("re-added key reused deleted stable index %d after headmap rebuild", oldA)
	}
}

func TestKeyStableCompareStringBytes(t *testing.T) {
	for _, tc := range []struct {
		a string
		b []byte
	}{
		{a: "", b: nil},
		{a: "", b: []byte{0}},
		{a: "\x00", b: []byte{}},
		{a: "abc", b: []byte("abc")},
		{a: "abc", b: []byte("abd")},
		{a: "abd", b: []byte("abc")},
		{a: "abc", b: []byte("abcd")},
		{a: "abcd", b: []byte("abc")},
		{a: "\x00a", b: []byte("\x00b")},
		{a: "\xff", b: []byte("\x00")},
	} {
		got := cmpSign(compareStringBytes(tc.a, tc.b))
		want := cmpSign(bytes.Compare([]byte(tc.a), tc.b))
		if got != want {
			t.Fatalf("compareStringBytes(%q, %#v) sign = %d, want %d", tc.a, tc.b, got, want)
		}
	}
}

func TestKeyStableSetGetAndReplaceKV(t *testing.T) {
	s := newTestKeyStable(4)
	const x = true
	for _, kv := range []KV{
		{Key: "b", Value: []byte("vb"), Vptr: VPtr{Length: 2}, Hlc: 1},
		{Key: "a", Value: []byte("va"), Vptr: VPtr{Length: 2}, Hlc: 2},
	} {
		if old, replaced := s.set(kv, x); replaced {
			t.Fatalf("set(%q) replaced old KV %#v, want fresh insert", kv.Key, old)
		}
	}

	old, replaced := s.set(KV{Key: "b", Value: []byte("vb2"), Vptr: VPtr{Length: 3, Offset: 99}, Hlc: 3}, x)
	if !replaced {
		t.Fatal("set duplicate did not report replacement")
	}
	if old.Key != "b" || string(old.Value) != "vb" || old.Hlc != 1 {
		t.Fatalf("old KV = %#v, want key b value vb hlc 1", old)
	}
	if s.Len() != 2 {
		t.Fatalf("Len after replacement = %d, want 2", s.Len())
	}

	got, found := s.get("b", x)
	if !found {
		t.Fatal("get(b) was not found")
	}
	if got.Key != "b" || string(got.Value) != "vb2" || got.Vptr.Offset != 99 || got.Hlc != 3 {
		t.Fatalf("get(b) = %#v, want replacement KV", got)
	}
	if got := keyStableSortedKVKeys(s); !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("sorted KV keys = %#v, want %#v", got, []string{"a", "b"})
	}
}

func TestKeyStableSeekEdges(t *testing.T) {
	s := newTestKeyStable(4)
	const x = true

	if _, found := s.seekGE("anything", false, x); found {
		t.Fatal("seekGE on empty keyStable found a key")
	}
	if _, found := s.seekLE("anything", false, x); found {
		t.Fatal("seekLE on empty keyStable found a key")
	}

	for _, key := range []string{"b", "d", "f"} {
		s.set(KV{Key: key, Value: []byte("v-" + key), Vptr: VPtr{Length: 3}, Hlc: 1}, x)
	}
	for _, tc := range []struct {
		target string
		strict bool
		want   string
		found  bool
	}{
		{target: "", want: "b", found: true},
		{target: "b", want: "b", found: true},
		{target: "b", strict: true, want: "d", found: true},
		{target: "c", want: "d", found: true},
		{target: "z"},
	} {
		got, found := s.seekGE(tc.target, tc.strict, x)
		if found != tc.found || (found && got.Key != tc.want) {
			t.Fatalf("seekGE(%q, strict=%v) = (%q, %v), want (%q, %v)",
				tc.target, tc.strict, got.Key, found, tc.want, tc.found)
		}
	}
	for _, tc := range []struct {
		target string
		strict bool
		want   string
		found  bool
	}{
		{target: "", want: "f", found: true},
		{target: "", strict: true, want: "f", found: true},
		{target: "f", want: "f", found: true},
		{target: "f", strict: true, want: "d", found: true},
		{target: "e", want: "d", found: true},
		{target: "a"},
		{target: "b", strict: true},
	} {
		got, found := s.seekLE(tc.target, tc.strict, x)
		if found != tc.found || (found && got.Key != tc.want) {
			t.Fatalf("seekLE(%q, strict=%v) = (%q, %v), want (%q, %v)",
				tc.target, tc.strict, got.Key, found, tc.want, tc.found)
		}
	}
}

func TestKeyStableSeekLEEmptySortsDirtyTable(t *testing.T) {
	s := newTestKeyStable(4)
	const x = true
	for _, key := range []string{"m", "z", "a"} {
		s.set(KV{Key: key, Value: []byte("v-" + key), Vptr: VPtr{Length: 3}, Hlc: 1}, x)
	}
	got, found := s.seekLE("", false, x)
	if !found {
		t.Fatal("seekLE empty on dirty populated table did not find a key")
	}
	if got.Key != "z" {
		t.Fatalf("seekLE empty on dirty table = %q, want z", got.Key)
	}
}

func TestKeyStableIterationMethodsAndEarlyStop(t *testing.T) {
	s := newTestKeyStable(4)
	const x = true
	for _, key := range []string{"c", "a", "d", "b"} {
		s.set(KV{Key: key, Value: []byte("v-" + key), Vptr: VPtr{Length: 3}, Hlc: 1}, x)
	}

	var scan []string
	s.Scan(x, func(kv KV) bool {
		scan = append(scan, kv.Key)
		return true
	})
	if want := []string{"a", "b", "c", "d"}; !slices.Equal(scan, want) {
		t.Fatalf("Scan keys = %#v, want %#v", scan, want)
	}
	var scanStopped []string
	s.Scan(x, func(kv KV) bool {
		scanStopped = append(scanStopped, kv.Key)
		return len(scanStopped) < 2
	})
	if want := []string{"a", "b"}; !slices.Equal(scanStopped, want) {
		t.Fatalf("Scan early stop keys = %#v, want %#v", scanStopped, want)
	}

	var ascend []string
	s.Ascend(x, KV{Key: "b"}, func(kv KV) bool {
		ascend = append(ascend, kv.Key)
		return len(ascend) < 2
	})
	if want := []string{"b", "c"}; !slices.Equal(ascend, want) {
		t.Fatalf("Ascend early stop keys = %#v, want %#v", ascend, want)
	}

	var descendExact []string
	s.Descend(x, KV{Key: "c"}, func(kv KV) bool {
		descendExact = append(descendExact, kv.Key)
		return true
	})
	if want := []string{"c", "b", "a"}; !slices.Equal(descendExact, want) {
		t.Fatalf("Descend exact keys = %#v, want %#v", descendExact, want)
	}
	var descendStopped []string
	s.Descend(x, KV{Key: "d"}, func(kv KV) bool {
		descendStopped = append(descendStopped, kv.Key)
		return len(descendStopped) < 2
	})
	if want := []string{"d", "c"}; !slices.Equal(descendStopped, want) {
		t.Fatalf("Descend early stop keys = %#v, want %#v", descendStopped, want)
	}

	var descendBetween []string
	s.Descend(x, KV{Key: "bb"}, func(kv KV) bool {
		descendBetween = append(descendBetween, kv.Key)
		return true
	})
	if want := []string{"b", "a"}; !slices.Equal(descendBetween, want) {
		t.Fatalf("Descend between keys = %#v, want %#v", descendBetween, want)
	}

	var descendAll []string
	s.Descend(x, KV{}, func(kv KV) bool {
		descendAll = append(descendAll, kv.Key)
		return true
	})
	if want := []string{"d", "c", "b", "a"}; !slices.Equal(descendAll, want) {
		t.Fatalf("Descend all keys = %#v, want %#v", descendAll, want)
	}
	if len(descendAll) != 4 {
		t.Fatalf("Descend with empty pivot visited %#v, want all 4", descendAll)
	}

	var reverse []string
	s.Reverse(x, func(kv KV) bool {
		reverse = append(reverse, kv.Key)
		return len(reverse) < 3
	})
	if want := []string{"d", "c", "b"}; !slices.Equal(reverse, want) {
		t.Fatalf("Reverse early stop keys = %#v, want %#v", reverse, want)
	}
}

func TestKeyStableClearReusesTable(t *testing.T) {
	s := newTestKeyStable(4)
	s.addKey([]byte("b"))
	s.addKey([]byte("a"))
	s.delKey([]byte("a"))
	const x = true
	s.clear(x)
	if s.nslots != 0 || len(s.sorted) != 0 {
		t.Fatalf("clear left lengths kvs=%d sorted=%v",
			s.nslots, len(s.sorted))
	}

	idx := s.addKey([]byte("fresh"))
	if idx != 0 {
		t.Fatalf("kv index after clear = %d, want 0", idx)
	}
	if got := keyStableSortedKeys(s); !slices.Equal(got, []string{"fresh"}) {
		t.Fatalf("sorted keys after clear = %#v, want %#v", got, []string{"fresh"})
	}
}

func TestKeyStableClearZerosRetainedKVSlots(t *testing.T) {
	s := newTestKeyStable(2)
	const x = true

	s.set(KV{Key: "a", Value: []byte("value"), Vptr: VPtr{Length: 5, Offset: 9}, Hlc: 11}, x)
	sl := s.slot(0)
	rec := s.vkv(1)
	s.clear(x)

	if sl.key != "" || sl.hash != 0 {
		t.Fatalf("clear retained stale slot: %q hash %x", sl.key, sl.hash)
	}
	if r := *rec; r.Key != "" || r.Value != nil || r.Vptr != (VPtr{}) || r.Hlc != 0 {
		t.Fatalf("clear retained stale KV record: %#v", r)
	}
	if ix := s.ix.Load(); ix != nil {
		if ix.n != 0 {
			t.Fatalf("clear left %d index entries", ix.n)
		}
		for i := range ix.ents {
			if ix.ents[i].slot1.Load() != 0 {
				t.Fatalf("clear left index entry %d", i)
			}
		}
	}
	if s.sortedDirty {
		t.Fatal("clear left sortedDirty=true")
	}
}

func TestKeyStableSortInterfaceUsesSortedIndexes(t *testing.T) {
	s := newTestKeyStable(4)
	for _, key := range []string{"b", "a", "c"} {
		s.addKey([]byte(key))
	}

	if s.Less(0, 0) {
		t.Fatal("Less(i, i) = true, want false")
	}
	s.sorted = []int{0, 1, 2}
	sort.Sort(s)
	if got, want := keyStableSortedKeys(s), []string{"a", "b", "c"}; !slices.Equal(got, want) {
		t.Fatalf("sort.Sort(keyStable) sorted keys = %#v, want %#v", got, want)
	}
}

func TestKeyStableRandomOperationsAgreeWithMap(t *testing.T) {
	s := newTestKeyStable(64)
	model := make(map[string]int)
	rng := rand.New(rand.NewSource(12345))
	universe := [][]byte{
		nil,
		[]byte("a"),
		[]byte("aa"),
		[]byte("a\x00"),
		[]byte{0, 1, 2},
	}
	for i := 0; i < 64; i++ {
		universe = append(universe, randomKeyStableKey(rng))
	}

	for step := 0; step < 500; step++ {
		key := slices.Clone(universe[rng.Intn(len(universe))])
		if rng.Intn(4) == 0 {
			got := s.delKey(key)
			_, want := model[string(key)]
			if got != want {
				t.Fatalf("step %d: delKey(%q) = %v, want %v", step, key, got, want)
			}
			delete(model, string(key))
		} else {
			got := s.addKey(key)
			if want, found := model[string(key)]; found {
				if got != want {
					t.Fatalf("step %d: addKey duplicate %q = %d, want %d", step, key, got, want)
				}
			} else {
				model[string(key)] = got
			}
		}
		assertKeyStableMatchesModel(t, s, model)
	}
}

func FuzzKeyStableInsertDeleteGet(f *testing.F) {
	for _, seed := range [][]byte{
		nil,
		[]byte{0},
		[]byte("set-a-get-a-del-a"),
		[]byte{0, 1, 'a', 2, 1, 'a', 1, 1, 'a'},
		[]byte{0x80, 3, 'k', 'e', 'y', 2, 3, 'k', 'e', 'y'},
		[]byte{1, 0, 0, 0, 2, 0},
	} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		s := newTestKeyStable(0)
		model := make(map[string]KV)
		const x = false

		for i, step := 0, 0; i < len(data); step++ {
			op := data[i]
			i++
			if i >= len(data) {
				break
			}
			keyLen := int(data[i] & 0x0f)
			i++
			if i+keyLen > len(data) {
				break
			}
			keyBytes := slices.Clone(data[i : i+keyLen])
			i += keyLen
			key := string(keyBytes)

			switch op % 3 {
			case 0:
				kv := keyStableFuzzKV(step, op, keyBytes)
				old, replaced := s.set(kv, x)
				wantOld, hadOld := model[key]
				if replaced != hadOld {
					t.Fatalf("step %d: set(%q) replaced=%v, want %v", step, keyBytes, replaced, hadOld)
				}
				if hadOld {
					assertKeyStableKVEqual(t, "old replacement", old, wantOld)
				}
				model[key] = kv
			case 1:
				got := s.delKey(keyBytes)
				_, want := model[key]
				if got != want {
					t.Fatalf("step %d: delKey(%q) = %v, want %v", step, keyBytes, got, want)
				}
				delete(model, key)
			case 2:
				got, found := s.get(key, x)
				want, wantFound := model[key]
				if found != wantFound {
					t.Fatalf("step %d: get(%q) found=%v, want %v", step, keyBytes, found, wantFound)
				}
				if wantFound {
					assertKeyStableKVEqual(t, "get", got, want)
				}
			}

			if step%17 == 0 {
				assertKeyStableKVModel(t, s, model)
			}
		}
		assertKeyStableKVModel(t, s, model)
	})
}

func BenchmarkKeyStableSet(b *testing.B) {
	keys := benchmarkKeyStableKeys(1 << 16)
	value := []byte("value")
	s := makeTestKeyStable(len(keys))
	const x = true

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i > 0 && i%len(keys) == 0 {
			s.clear(x)
		}
		s.set(KV{
			Key:   keys[i&(len(keys)-1)],
			Value: value,
			Vptr:  VPtr{Length: uint64(len(value))},
			Hlc:   HLC(i + 1),
		}, x)
	}
	keyStableBenchKV, _ = s.get(keys[(b.N-1)&(len(keys)-1)], x)
}

func BenchmarkKeyStableGet(b *testing.B) {
	keys := benchmarkKeyStableKeys(1 << 16)
	value := []byte("value")
	s := makeTestKeyStable(len(keys))
	x := true
	for i, key := range keys {
		s.set(KV{Key: key, Value: value, Vptr: VPtr{Length: uint64(len(value))}, Hlc: HLC(i + 1)}, x)
	}
	x = false

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		kv, found := s.get(keys[i&(len(keys)-1)], x)
		if !found {
			b.Fatalf("get(%q) was not found", keys[i&(len(keys)-1)])
		}
		keyStableBenchKV = kv
	}
}

func BenchmarkKeyStableEnsureSorted(b *testing.B) {
	keys := benchmarkKeyStableKeys(4096)
	value := []byte("value")
	const x = true

	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		s := makeTestKeyStable(len(keys))
		for j, key := range keys {
			s.set(KV{Key: key, Value: value, Vptr: VPtr{Length: uint64(len(value))}, Hlc: HLC(j + 1)}, x)
		}
		b.StartTimer()
		s.ensureSorted()
		keyStableBenchInt = s.Len()
	}
}

func BenchmarkKeyStableScan(b *testing.B) {
	keys := benchmarkKeyStableKeys(4096)
	value := []byte("value")
	s := makeTestKeyStable(len(keys))
	const x = true
	for i, key := range keys {
		s.set(KV{Key: key, Value: value, Vptr: VPtr{Length: uint64(len(value))}, Hlc: HLC(i + 1)}, x)
	}
	s.ensureSorted()

	var total int
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Scan(x, func(kv KV) bool {
			total += len(kv.Key) + len(kv.Value)
			return true
		})
	}
	keyStableBenchInt = total
}

func BenchmarkKeyStableAscendOwnedKeys(b *testing.B) {
	keys := benchmarkKeyStableKeys(4096)
	value := []byte("value")
	s := makeTestKeyStable(len(keys))
	const x = true
	for i, key := range keys {
		s.set(KV{Key: key, Value: value, Vptr: VPtr{Length: uint64(len(value))}, Hlc: HLC(i + 1)}, x)
	}
	s.ensureSorted()

	var total int
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Ascend(x, KV{}, func(kv KV) bool {
			total += len(kv.Key) + len(kv.Value)
			return true
		})
	}
	keyStableBenchInt = total
}

func keyStableSortedKeys(s *keyStable) []string {
	keys := make([]string, len(s.sorted))
	s.ensureSorted()
	for i, slotIdx := range s.sorted {
		keys[i] = string(s.at(slotIdx))
	}
	return keys
}

func keyStableSortedKVKeys(s *keyStable) []string {
	keys := make([]string, 0, len(s.sorted))
	const x = true
	s.Scan(x, func(kv KV) bool {
		keys = append(keys, kv.Key)
		return true
	})
	return keys
}

func assertKeyStableMatchesModel(t *testing.T, s *keyStable, model map[string]int) {
	t.Helper()

	wantKeys := make([]string, 0, len(model))
	for key := range model {
		wantKeys = append(wantKeys, key)
	}
	slices.Sort(wantKeys)

	if got := keyStableSortedKeys(s); !slices.Equal(got, wantKeys) {
		t.Fatalf("sorted keys = %#v, want %#v", got, wantKeys)
	}
	if len(s.sorted) != len(model) {
		t.Fatalf("len(sorted) = %d, want active model size %d", len(s.sorted), len(model))
	}

	for i := 1; i < len(s.sorted); i++ {
		prev := s.at(s.sorted[i-1])
		next := s.at(s.sorted[i])
		if prev >= next {
			t.Fatalf("sorted invariant broken at %d: %q >= %q", i, prev, next)
		}
	}

	for where, key := range wantKeys {
		gotWhere, found := s.findKey([]byte(key))
		if !found {
			t.Fatalf("findKey(%q) was not found", key)
		}
		if gotWhere != where {
			t.Fatalf("findKey(%q) where = %d, want %d", key, gotWhere, where)
		}
		gotIdx := s.sorted[gotWhere]
		if gotIdx != model[key] {
			t.Fatalf("findKey(%q) kv index = %d, want %d", key, gotIdx, model[key])
		}
	}
}

func assertKeyStableKVModel(t *testing.T, s *keyStable, model map[string]KV) {
	t.Helper()
	const x = false

	wantKeys := make([]string, 0, len(model))
	for key := range model {
		wantKeys = append(wantKeys, key)
	}
	slices.Sort(wantKeys)
	if s.Len() != len(model) {
		t.Fatalf("Len = %d, want model size %d", s.Len(), len(model))
	}

	gotKeys := make([]string, 0, len(model))
	s.Scan(x, func(kv KV) bool {
		gotKeys = append(gotKeys, kv.Key)
		want, found := model[kv.Key]
		if !found {
			t.Fatalf("Scan visited unexpected key %q in %#v", kv.Key, kv)
		}
		assertKeyStableKVEqual(t, "Scan", kv, want)
		return true
	})
	if !slices.Equal(gotKeys, wantKeys) {
		t.Fatalf("Scan keys = %#v, want %#v", gotKeys, wantKeys)
	}

	for where, key := range wantKeys {
		got, found := s.get(key, x)
		if !found {
			t.Fatalf("get(%q) was not found", key)
		}
		assertKeyStableKVEqual(t, "get", got, model[key])

		gotWhere, found := s.findKeyString(key)
		if !found || gotWhere != where {
			t.Fatalf("findKeyString(%q) = (%d, %v), want (%d, true)", key, gotWhere, found, where)
		}
	}
}

func assertKeyStableKVEqual(t *testing.T, label string, got, want KV) {
	t.Helper()
	if got.Key != want.Key || !bytes.Equal(got.Value, want.Value) || got.Vptr != want.Vptr || got.Hlc != want.Hlc {
		t.Fatalf("%s KV = %#v, want %#v", label, got, want)
	}
}

func keyStableFuzzKV(step int, op byte, keyBytes []byte) KV {
	key := string(keyBytes)
	value := []byte{byte(step), byte(len(keyBytes)), op}
	if len(keyBytes) > 0 && op&0x80 != 0 {
		value = slices.Clone(keyBytes)
	}

	return KV{
		Key:   key,
		Value: value,
		Vptr:  VPtr{Offset: uint64(op >> 2), Length: uint64(len(value))},
		Hlc:   HLC(step + 1),
	}
}

func benchmarkKeyStableKeys(n int) []string {
	keys := make([]string, n)
	var buf [16]byte
	for i := range keys {
		binary.LittleEndian.PutUint64(buf[:8], uint64(i)*0x9e3779b97f4a7c15)
		binary.LittleEndian.PutUint64(buf[8:], uint64(i))
		keys[i] = string(buf[:])
	}
	return keys
}

func cmpSign(n int) int {
	switch {
	case n < 0:
		return -1
	case n > 0:
		return 1
	default:
		return 0
	}
}

var (
	keyStableBenchKV  KV
	keyStableBenchInt int
)

func randomKeyStableKey(rng *rand.Rand) []byte {
	alphabet := []byte{0, 1, 'a', 'b', 'c', 'd', 0xff}
	key := make([]byte, rng.Intn(5))
	for i := range key {
		key[i] = alphabet[rng.Intn(len(alphabet))]
	}
	return key
}

func TestKeyStable_set_then_set(t *testing.T) {
	s := newTestKeyStable(0)
	const x = true
	s.set(KV{Key: "a", Value: []byte{1}}, x)
	kv, found0 := s.get("a", x)
	if !found0 {
		t.Fatalf("expected to find key 'a'")
	}
	if kv.Key != "a" {
		t.Fatalf("expected kv to have Key 'a' but has '%v'", kv.Key)
	}
	if 0 != bytes.Compare(kv.Value, []byte{1}) {
		t.Fatalf("expected kv to have Value 1, but got: '%v'", string(kv.Value))
	}
	n := s.Len()
	if n != 1 {
		t.Fatalf("expected len of 1, got %v", n)
	}

	//vv("s = '%s'", s)

	oldKV, replaced := s.set(KV{Key: "a", Value: []byte{2}}, x)

	//vv("after set of key 'a' value:2, we have: s = '%s'", s)

	if !replaced {
		t.Fatalf("expected to replace previous key")
	}
	if oldKV.Key != "a" {
		t.Fatalf("expected oldKV.Key to be 'a', was %v", oldKV.Key)
	}
	if 0 != bytes.Compare(oldKV.Value, []byte{1}) {
		t.Fatalf("expected oldKV to have Value 1, but got: '%v'", string(oldKV.Value))
	}
	kv, found3 := s.get("a", x)

	if !found3 {
		t.Fatalf("expected to find key 'a'")
	}
	if kv.Key != "a" {
		t.Fatalf("expected kv to have Key 'a' but has '%v'", kv.Key)
	}
	if 0 != bytes.Compare(kv.Value, []byte{2}) {
		t.Fatalf("expected kv to have Value 2, but got: '%v'", string(kv.Value))
	}
	n3 := s.Len()
	if n3 != 1 {
		t.Fatalf("expected len of 1, got %v", n3)
	}
	nkvs := s.nslots
	if nkvs != 1 {
		t.Fatalf("expected nkvs = 1; got %v", nkvs)
	}
}

// port over the wormhole mixed read/write benchmark to compare keystable against wormhole and pebbleskip

func benchKey(i int) string {
	var buf [10]byte
	buf[0] = 'k'
	for pos := len(buf) - 1; pos > 0; pos-- {
		buf[pos] = byte('0' + i%10)
		i /= 10
	}
	return string(buf[:])
}

func benchValue(i int) []byte {
	var buf [15]byte
	copy(buf[:], "value-")
	for pos := len(buf) - 1; pos >= len("value-"); pos-- {
		buf[pos] = byte('0' + i%10)
		i /= 10
	}
	return buf[:]

}

func benchKV(i int) KV {
	v := benchValue(i)
	return KV{Key: benchKey(i), Value: v, Vptr: VPtr{Length: uint64(len(v))}, Hlc: HLC(i + 1)}
}

func benchKVs(n int, base int) []KV {
	kvs := make([]KV, n)
	for i := range kvs {
		kvs[i] = benchKV(base + i)
	}
	return kvs
}

func benchReadKeys(mask int) []string {
	keys := make([]string, mask+1)
	for i := range keys {
		keys[i] = benchKey(i & mask)
	}
	return keys
}

func BenchmarkKeyStable_Mixed_ReadsWrites(b *testing.B) {

	N := 4096
	m := makeTestKeyStable(N)

	const x = false
	initial := benchKVs(N, 0)
	for i := 0; i < N; i++ {
		m.set(initial[i], x)
	}
	writes := benchKVs((b.N+3)/4, N)
	readKeys := benchReadKeys(N - 1)
	b.ReportAllocs()
	b.ResetTimer()
	writeIdx := 0
	for i := 0; i < b.N; i++ {
		if i%4 == 0 {
			m.set(writes[writeIdx], x)
			writeIdx++
		} else {
			_, _ = m.get(readKeys[i&4095], x)
		}
	}
}

func BenchmarkMemtableInitialLoadThenOrderedScan(b *testing.B) {
	for _, n := range []int{4096, 1 << 16} {
		kvs := benchmarkInitialLoadKVs(n)

		b.Run(fmt.Sprintf("keystable_%d", n), func(b *testing.B) {
			const x = true
			total := 0

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				s := makeTestKeyStable(n)
				for _, kv := range kvs {
					s.set(kv, x)
				}

				count := 0
				s.Scan(x, func(kv KV) bool {
					total += len(kv.Key) + len(kv.Value)
					count++
					return true
				})
				if count != n {
					b.Fatalf("ordered scan count=%d want %d", count, n)
				}
			}
			keyStableBenchInt = total
		})

		b.Run(fmt.Sprintf("wormhole_%d", n), func(b *testing.B) {
			total := 0
			const x = true

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				m := newWormhole(wormConfig{})
				for _, kv := range kvs {
					m.Put(kv, x)
				}

				count := 0
				m.Ascend("", x, func(kv KV) bool {
					total += len(kv.Key) + len(kv.Value)
					count++
					return true
				})
				if count != n {
					b.Fatalf("ordered scan count=%d want %d", count, n)
				}
			}
			keyStableBenchInt = total
		})
	}
}

func benchmarkInitialLoadKVs(n int) []KV {
	keys := benchmarkKeyStableKeys(n)
	order := rand.New(rand.NewSource(0x51f15e5eed)).Perm(n)
	value := []byte("value")
	kvs := make([]KV, n)
	for i, keyIdx := range order {
		kvs[i] = KV{
			Key:   keys[keyIdx],
			Value: value,
			Vptr:  VPtr{Length: uint64(len(value))},
			Hlc:   HLC(keyIdx + 1),
		}
	}
	return kvs
}

/* based on these measurements, we'll pursue wormhole optimization and drop pebbeleskip from further study.
go test -v -run=xxx -bench BenchmarkKeyStable_Mixed_ReadsWrites
goos: linux
goarch: amd64
pkg: github.com/glycerine/yogadb
cpu: AMD Ryzen Threadripper 3960X 24-Core Processor

BenchmarkKeyStable_Mixed_ReadsWrites                          mixed keystable
BenchmarkKeyStable_Mixed_ReadsWrites-48     5967286           170.5 ns/op     150 B/op       0 allocs/op

BenchmarkKeyStableSet                                         write keystable
BenchmarkKeyStableSet-48                   17641639           61.76 ns/op       0 B/op       0 allocs/op

BenchmarkKeyStableGet                                         read keystable
BenchmarkKeyStableGet-48                   21541628           56.64 ns/op       0 B/op       0 allocs/op

BenchmarkPutWormhole                          write wormhole
BenchmarkPutWormhole-48         7389782       140.6 ns/op     150 B/op       0 allocs/op

BenchmarkMixedWormhole                        mixed wormhole
BenchmarkMixedWormhole-48      16627498        71.89 ns/op      37 B/op       0 allocs/op

BenchmarkWormholeGet                          read wormhole
BenchmarkWormholeGet-8   	 3759614	       313.3 ns/op	       0 B/op	       0 allocs/op

BenchmarkScanWormhole
BenchmarkScanWormhole-48           3988    304024 ns/op       0 B/op       0 allocs/op

after addint a fast point lookup hashmap to wormhole, Get() reads are much better at 40 ns/op, but sorted
reads as in full table scan are still a bit painful at 257 ns/op

BenchmarkWormholePut
BenchmarkWormholePut-48                   	11773692	       125.8 ns/op	     150 B/op	       0 allocs/op
BenchmarkWormholeAscendingScan
BenchmarkWormholeAscendingScan-48         	    3886	    298058 ns/op	       0 B/op	       0 allocs/op
BenchmarkWormhole_Mixed_ReadsWrites
BenchmarkWormhole_Mixed_ReadsWrites-48    	16483822	        73.49 ns/op	      37 B/op	       0 allocs/op
BenchmarkWormholeGet
BenchmarkWormholeGet-48                   	27967435	        40.41 ns/op	       0 B/op	       0 allocs/op
BenchmarkWormholeGetOrdered
BenchmarkWormholeGetOrdered-48            	 4521447	       257.2 ns/op	       0 B/op	       0 allocs/op



BenchmarkPutPebbleSkip                        write pebbleskip
BenchmarkPutPebbleSkip-48       4441321       294.0 ns/op       0 B/op       0 allocs/op

BenchmarkMixedPebbleSkip                      mixed pebbleskip
BenchmarkMixedPebbleSkip-48     5240282       244.3 ns/op       0 B/op       0 allocs/op

BenchmarkScanPebbleSkip
BenchmarkScanPebbleSkip-48         2514    465670 ns/op       2 B/op       0 allocs/op

Q: Is there an algorithmic or structural reason that wormhole
is beating pebbleskip so well? I am glad. but also surprised.

Codex 5.5 xhigh: I'd frame it as: wormhole is winning because
this benchmark is exactly where a leaf-oriented structure should
shine, and pebbleskip is paying for general concurrent skiplist
machinery we are not really using in the benchmark.

  Main reasons:

  1. Cache locality
     Wormhole searches inside compact sorted []KV leaves. Once it
     finds a leaf, it is mostly walking contiguous memory.
     Pebbleskip walks pointer/offset links
     across nodes, so every search is more pointer-chase heavy.

  2. The benchmark is append-biased
     BenchmarkMixedWormhole writes increasing keys. Wormhole now
     has a tail-leaf fast path, so those writes often avoid the
     top-level leaf search. Pebbleskip still does a normal skiplist
     insert path with random height, splice finding, and CAS-linked tower updates.

  3. The reads are hot and patterned
     The mixed benchmark reads repeatedly from a 4096-key ring. Wormhole's
     cached leaf plus per-leaf read hint is very effective there. Pebbleskip does a top-
     down skiplist walk for each Get.

  4. Less single-thread overhead
     Pebbleskip is built around atomics/CAS and immutable arena nodes.
     That is good for concurrent insertion semantics, but in a
     single goroutine benchmark it is mostly overhead. Wormhole uses
     ordinary locks, but uncontended locks are cheap, and the fast paths
     avoid global structural changes most of the time.

  5. Fewer comparisons and less decoding
     Wormhole stores KV.Key as a Go string directly. Pebbleskip stores
     key bytes in the arena and turns them into strings for comparisons/returns. That is
     zero-copy, but still more work than direct string fields.

  6. Mutable leaves fit YogaDB better
     Wormhole can replace/delete in-place within leaves. Pebbleskip is
     still closer to Pebble's immutable memtable model: no delete, duplicate Add rejected,
     tombstones represented above the container. That makes pebbleskip robust,
     but less shaped to this exact YogaDB memtable use case.

  The caveat: this does not prove wormhole wins everywhere. The current mixed
  benchmark is single-threaded, append-heavy, and has clustered reads. Pebbleskip
  may look better under heavier concurrent writers/readers, less locality, or
  workloads where avoiding global structural locks matters.

  But the result is not suspicious to me. It is the classic tradeoff: a skiplist
  buys general concurrency and simple incremental ordering, while wormhole's
  sorted leaf layout buys locality and low constant factors. For YogaDB's
  memtable-shaped workload, those constant factors are doing real work.

*/

/*
BenchmarkWormhole_Mixed_ReadsWrites
BenchmarkWormhole_Mixed_ReadsWrites-48        	14524537	        71.08 ns/op	      37 B/op	       0 allocs/op
BenchmarkWormholePut
BenchmarkWormholePut-48                       	 8625784	       116.3 ns/op	     150 B/op	       0 allocs/op
BenchmarkWormholeGet
BenchmarkWormholeGet-48                       	28695087	        40.42 ns/op	       0 B/op	       0 allocs/op
BenchmarkWormholeGetOrdered
BenchmarkWormholeGetOrdered-48                	 4462280	       263.4 ns/op	       0 B/op	       0 allocs/op
BenchmarkWormholeAscendingScan
BenchmarkWormholeAscendingScan-48             	    3944	    305115 ns/op	       0 B/op	       0 allocs/op

BenchmarkTidwallBtree_Mixed_ReadsWrites
BenchmarkTidwallBtree_Mixed_ReadsWrites-48    	 5181943	       256.6 ns/op	      33 B/op	       0 allocs/op
BenchmarkTidwallBtreeGet
BenchmarkTidwallBtreeGet-48                   	 3486928	       326.6 ns/op	       0 B/op	       0 allocs/op
BenchmarkTidwallBtreeGetOrdered
BenchmarkTidwallBtreeGetOrdered-48            	 3376312	       325.4 ns/op	       0 B/op	       0 allocs/op
BenchmarkTidwallBtreePut
BenchmarkTidwallBtreePut-48                   	 3800167	       363.0 ns/op	     134 B/op	       0 allocs/op
BenchmarkTidwallBtreeAscendingScan
BenchmarkTidwallBtreeAscendingScan-48         	    4318	    274293 ns/op	       0 B/op	       0 allocs/op

BenchmarkKeyStable_Mixed_ReadsWrites
BenchmarkKeyStable_Mixed_ReadsWrites-48    	 6736432	       163.7 ns/op	     155 B/op	       0 allocs/op
BenchmarkKeyStableGet
BenchmarkKeyStableGet-48                   	20852252	        56.58 ns/op	       0 B/op	       0 allocs/op
BenchmarkKeyStableSet
BenchmarkKeyStableSet-48                   	17216834	        63.88 ns/op	       0 B/op	       0 allocs/op
BenchmarkKeyStableEnsureSorted
BenchmarkKeyStableEnsureSorted-48          	     975	   1240524 ns/op	      67 B/op	       4 allocs/op
BenchmarkKeyStableScan
BenchmarkKeyStableScan-48                  	   39039	     29752 ns/op	       0 B/op	       0 allocs/op
BenchmarkKeyStableAscendOwnedKeys
BenchmarkKeyStableAscendOwnedKeys-48       	   37836	     30067 ns/op	       0 B/op	       0 allocs/op

PASS
ok  	github.com/glycerine/yogadb	26.378s

Compilation finished at Fri Sep 11 22:20:08

go test -v -run=xxx -bench 'BenchmarkKeyStableSet|BenchmarkWormholePut'
goos: linux
goarch: amd64
pkg: github.com/glycerine/yogadb
cpu: AMD Ryzen Threadripper 3960X 24-Core Processor
BenchmarkKeyStableSet
BenchmarkKeyStableSet-48        33146343                35.76 ns/op            0 B/op          0 allocs/op
BenchmarkWormholePut
BenchmarkWormholePut-48          3456205               351.7 ns/op            96 B/op          0 allocs/op

*/

// ensureSorted must give exact string order for keys whose 8-byte prefixes
// tie, keys that are prefixes of other keys (including trailing 0x00
// bytes), and keys shorter than 8 bytes; and stay exact when keys are
// added between sorts (sorted head + newly appended tail).
func TestKeyStableEnsureSortedPrefixTiesAndIncremental(t *testing.T) {
	var keys []string
	for i := 0; i < 300; i++ {
		keys = append(keys,
			fmt.Sprintf("user:000%05d", i),                    // shared 8-byte prefix
			fmt.Sprintf("%c", 'a'+i%26),                       // 1-byte keys
			fmt.Sprintf("ab%s", strings.Repeat("\x00", i%11)), // prefix / NUL ties
			fmt.Sprintf("%08d%c", i%7, 'A'+i%5),               // prefix tie, differ at byte 9
			string([]byte{0xff, byte(i), 0, byte(i >> 4)}),
		)
	}
	rng := rand.New(rand.NewSource(1))
	rng.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })

	const x = true
	s := makeTestKeyStable(16)
	want := map[string]bool{}
	for i, k := range keys {
		s.set(KV{Key: k, Hlc: HLC(i + 1)}, x)
		want[k] = true
		if i%97 == 0 || i == len(keys)-1 {
			s.ensureSorted()
			sortedWant := make([]string, 0, len(want))
			for k := range want {
				sortedWant = append(sortedWant, k)
			}
			sort.Strings(sortedWant)
			if len(s.sorted) != len(sortedWant) {
				t.Fatalf("after %d sets: %d sorted entries, want %d", i+1, len(s.sorted), len(sortedWant))
			}
			for j, slot := range s.sorted {
				if got := s.at(slot); got != sortedWant[j] {
					t.Fatalf("after %d sets: sorted[%d] = %q, want %q", i+1, j, got, sortedWant[j])
				}
			}
		}
	}
}

func BenchmarkKeyStableEnsureSortedSizes(b *testing.B) {
	for _, n := range []int{4096, 1 << 20} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			keys := benchmarkKeyStableKeys(n)
			const x = true
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				s := makeTestKeyStable(len(keys))
				for j, key := range keys {
					s.set(KV{Key: key, Hlc: HLC(j + 1)}, x)
				}
				b.StartTimer()
				s.ensureSorted()
				keyStableBenchInt = s.Len()
			}
		})
	}
}
