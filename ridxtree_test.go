package yogadb

import (
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"testing"
)

// ridxModel is the reader index tree's model: its keys, sorted.
type ridxModel []string

func (m ridxModel) floor(k string) int { // last index with key <= k, or -1
	return sort.Search(len(m), func(i int) bool { return m[i] > k }) - 1
}
func (m ridxModel) ceil(k string) int { // first index with key >= k
	return sort.Search(len(m), func(i int) bool { return m[i] >= k })
}

// checkRidx compares t, through every reader operation, with model m.
func checkRidx(t *testing.T, tr *ridxTree, m ridxModel, probes []string) {
	t.Helper()
	if tr.Len() != len(m) {
		t.Fatalf("Len %d, model %d", tr.Len(), len(m))
	}
	i := 0
	tr.Scan(func(it ridxItem) bool {
		if i >= len(m) || it.key != m[i] || it.a.key != m[i] {
			t.Fatalf("Scan item %d is %q, model %q", i, it.key, m[i])
		}
		i++
		return true
	})
	if i != len(m) {
		t.Fatalf("Scan saw %d, model %d", i, len(m))
	}
	var it ridxIter
	it.Reset(tr)
	// Forward and backward walks.
	n := 0
	for ok := it.First(); ok; ok = it.Next() {
		if it.Item().key != m[n] {
			t.Fatalf("forward walk item %d is %q, model %q", n, it.Item().key, m[n])
		}
		n++
	}
	if n != len(m) {
		t.Fatalf("forward walk saw %d, model %d", n, len(m))
	}
	n = len(m) - 1
	for ok := it.Last(); ok; ok = it.Prev() {
		if it.Item().key != m[n] {
			t.Fatalf("backward walk item %d is %q, model %q", n, it.Item().key, m[n])
		}
		n--
	}
	if n != -1 {
		t.Fatalf("backward walk stopped at %d", n)
	}
	for _, p := range probes {
		f := m.floor(p)
		ok := it.Floor(p)
		if ok != (f >= 0) || ok && it.Item().key != m[f] {
			t.Fatalf("Floor(%q) = %v %q, model %d", p, ok, it.Item().key, f)
		}
		if a := tr.floor(p); (a != nil) != (f >= 0) || a != nil && a.key != m[f] {
			t.Fatalf("floor(%q) wrong", p)
		}
		// Steps from the floor.
		if ok {
			if nx := it.Next(); nx != (f+1 < len(m)) || nx && it.Item().key != m[f+1] {
				t.Fatalf("Next after Floor(%q) wrong", p)
			}
			it.Floor(p)
			if pv := it.Prev(); pv != (f > 0) || pv && it.Item().key != m[f-1] {
				t.Fatalf("Prev after Floor(%q) wrong", p)
			}
		}
		c := m.ceil(p)
		ok = it.Seek(p)
		if ok != (c < len(m)) || ok && it.Item().key != m[c] {
			t.Fatalf("Seek(%q) = %v, model %d", p, ok, c)
		}
		if a := tr.ceil(p); (a != nil) != (c < len(m)) || a != nil && a.key != m[c] {
			t.Fatalf("ceil(%q) wrong", p)
		}
	}
}

func ridxKeyGen(rng *rand.Rand, style int) string {
	switch style {
	case 0: // short, random
		return fmt.Sprintf("%x", rng.Intn(1<<20))
	case 1: // a long common prefix, then a number
		return strings.Repeat("p", 20) + fmt.Sprintf("%09d", rng.Intn(1e8))
	case 2: // binary, with zero bytes, lengths 0..12
		b := make([]byte, rng.Intn(13))
		for i := range b {
			b[i] = byte(rng.Intn(3))
		}
		return string(b)
	default: // the benchmark's keys
		k := uint64(rng.Intn(1 << 21))
		return fmt.Sprintf("%013x/ns%d/%03x-tail", k>>12, k&7, k&0xfff)
	}
}

// TestRidxTreeModel: random inserts in four key styles; after each batch
// the tree, and every copy published before it, read as their models.
func TestRidxTreeModel(t *testing.T) {
	for style := 0; style < 4; style++ {
		rng := rand.New(rand.NewSource(int64(style) + 1))
		tr := newRidxTree()
		var m ridxModel
		type pub struct {
			tr *ridxTree
			m  ridxModel
		}
		var pubs []pub
		for batch := 0; batch < 30; batch++ {
			nb := 1 + rng.Intn(300)
			if batch < 3 {
				nb = batch // tiny trees
			}
			for i := 0; i < nb; i++ {
				k := ridxKeyGen(rng, style)
				if batch == 0 && i == 0 {
					k = ""
				}
				tr.Set(ridxItem{key: k, a: &dbAnchor{key: k}})
				j := sort.SearchStrings(m, k)
				if j == len(m) || m[j] != k {
					m = append(m, "")
					copy(m[j+1:], m[j:])
					m[j] = k
				}
			}
			probes := []string{"", "\x00", "\xff\xff", strings.Repeat("p", 20), strings.Repeat("p", 30)}
			for i := 0; i < 200; i++ {
				probes = append(probes, ridxKeyGen(rng, style))
				if len(m) > 0 {
					k := m[rng.Intn(len(m))]
					probes = append(probes, k, k+"\x00", k[:rng.Intn(len(k)+1)])
				}
			}
			checkRidx(t, tr, m, probes)
			pubs = append(pubs, pub{tr.IsoCopy(), append(ridxModel(nil), m...)})
		}
		for _, p := range pubs {
			checkRidx(t, p.tr, p.m, []string{"", "q", "\x01"})
		}
	}
}

// TestRidxTreeReplace: Set of a key already present replaces its item.
func TestRidxTreeReplace(t *testing.T) {
	tr := newRidxTree()
	for i := 0; i < 1000; i++ {
		k := fmt.Sprintf("k%04d", i)
		tr.Set(ridxItem{key: k, a: &dbAnchor{key: k}})
	}
	old := tr.IsoCopy()
	a := &dbAnchor{key: "k0500"}
	tr.Set(ridxItem{key: "k0500", a: a})
	if tr.Len() != 1000 || tr.floor("k0500") != a {
		t.Fatalf("replace: Len %d", tr.Len())
	}
	if old.floor("k0500") == a {
		t.Fatalf("replace wrote a published copy")
	}
}

// TestRidxIterNoAlloc: a reader's seek and walk allocate nothing.
func TestRidxIterNoAlloc(t *testing.T) {
	tr := newRidxTree()
	for i := 0; i < 10000; i++ {
		k := fmt.Sprintf("k%05d", i)
		tr.Set(ridxItem{key: k, a: &dbAnchor{key: k}})
	}
	pub := tr.IsoCopy()
	var it ridxIter
	n := testing.AllocsPerRun(100, func() {
		it.Reset(pub)
		it.Floor("k05000x")
		it.Next()
		it.Prev()
		_ = pub.floor("k07000")
	})
	if n != 0 {
		t.Fatalf("%v allocations", n)
	}
}
