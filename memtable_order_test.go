package yogadb

import (
	"fmt"
	"math/rand/v2"
	"sort"
	"testing"
	"time"
)

func memOrderOpen(tb testing.TB) *FlexDB {
	cfg := &Config{DisableBackgroundFlush: true}
	dir := ""
	if t, ok := tb.(*testing.T); ok {
		cfg.FS, dir = newTestFS(t)
	} else {
		dir = tb.TempDir()
	}
	db, err := OpenFlexDB(dir, cfg)
	if err != nil {
		tb.Fatalf("OpenFlexDB: %v", err)
	}
	db.AllowReads()
	return db
}

func memOrderKey(i int) string { return fmt.Sprintf("key%09d", i) }

// Keys put in ascending order are already in order: the first scan after
// them must not sort them. v0.22.2 made 2,000,000 such keys scannable in
// 26ms. The 64 sub-tables of NEW_LOCKING.md lost that and sorted them all
// (511ms), so a scan right after a load was more than ten times slower.
func TestMemtableOrder_AscendingPutsNeedNoSort(t *testing.T) {
	db := memOrderOpen(t)
	defer db.Close()
	const n = 50000
	val := []byte("v")
	for i := 0; i < n; i++ {
		mustPut(t, db, memOrderKey(i), string(val))
	}
	kvc, _, err := db.Find(GTE, memOrderKey(500))
	if err != nil || kvc == nil || kvc.Key != memOrderKey(500) {
		t.Fatalf("Find(GTE) = %v, %v", kvc, err)
	}
	kvc.Close()
	if got := db.mt.ordSorted; got != 0 {
		t.Fatalf("the first ordered read after %d ascending Puts put %d keys through a comparison sort, want 0", n, got)
	}

	// More ascending keys after a scan, twice: still nothing to sort.
	for round := 1; round <= 2; round++ {
		for i := round * n; i < (round+1)*n; i++ {
			mustPut(t, db, memOrderKey(i), string(val))
		}
		kvc, _, err := db.Find(LTE, "zzz")
		if err != nil || kvc == nil || kvc.Key != memOrderKey((round+1)*n-1) {
			t.Fatalf("round %d: Find(LTE) = %v, %v", round, kvc, err)
		}
		kvc.Close()
		if got := db.mt.ordSorted; got != 0 {
			t.Fatalf("round %d: %d keys went through a comparison sort, want 0", round, got)
		}
	}
}

// Whatever order keys are put in, and however the Puts are interleaved
// with scans, a scan returns every live key once, in key order, and seeks
// land where they should.
func TestMemtableOrder_ScansMatchModel(t *testing.T) {
	const n = 20000
	orders := map[string]func(rng *rand.Rand) []int{
		"ascending": func(*rand.Rand) []int {
			p := make([]int, n)
			for i := range p {
				p[i] = i
			}
			return p
		},
		"descending": func(*rand.Rand) []int {
			p := make([]int, n)
			for i := range p {
				p[i] = n - 1 - i
			}
			return p
		},
		"random": func(rng *rand.Rand) []int { return rng.Perm(n) },
		// Two ascending streams, interleaved: each sub-table sees its keys
		// in ascending order within a stream but not overall.
		"two ascending streams": func(*rand.Rand) []int {
			p := make([]int, 0, n)
			for i := 0; i < n/2; i++ {
				p = append(p, i, n/2+i)
			}
			return p
		},
		// Ascending, with a block of earlier keys every so often.
		"ascending with back-fill": func(*rand.Rand) []int {
			p := make([]int, 0, n)
			for i := n / 10; i < n; i++ {
				p = append(p, i)
				if i%1000 == 0 {
					for j := 0; j < n/10/((n-n/10)/1000); j++ {
						p = append(p, (i/1000-n/10000)*(n/10/((n-n/10)/1000))+j)
					}
				}
			}
			return p
		},
	}
	for name, mk := range orders {
		t.Run(name, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(7, 11))
			db := memOrderOpen(t)
			defer db.Close()
			model := map[string]string{}
			check := func(when string) {
				t.Helper()
				want := make([]string, 0, len(model))
				for k := range model {
					want = append(want, k)
				}
				sort.Strings(want)
				var got []string
				panicOn(db.View(func(ro *ReadOnlyTx) error {
					ro.Ascend("", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
						if string(value) != model[key] {
							t.Fatalf("%s: key %s has value %q, want %q", when, key, value, model[key])
						}
						got = append(got, key)
						return true
					})
					return nil
				}))
				if len(got) != len(want) {
					t.Fatalf("%s: scan returned %d keys, want %d", when, len(got), len(want))
				}
				for i := range want {
					if got[i] != want[i] {
						t.Fatalf("%s: scan position %d is %s, want %s", when, i, got[i], want[i])
					}
				}
				for probe := 0; probe < 50 && len(want) > 0; probe++ {
					target := memOrderKey(rng.IntN(n)) + []string{"", "x"}[probe%2]
					i := sort.SearchStrings(want, target)
					kvc, _, err := db.Find(GTE, target)
					panicOn(err)
					switch {
					case i == len(want) && kvc != nil:
						t.Fatalf("%s: Find(GTE, %s) = %s, want nothing", when, target, kvc.Key)
					case i < len(want) && (kvc == nil || kvc.Key != want[i]):
						t.Fatalf("%s: Find(GTE, %s) = %v, want %s", when, target, kvc, want[i])
					}
					kvc.Close()
					j := sort.SearchStrings(want, target) - 1
					kvc, _, err = db.Find(LT, target)
					panicOn(err)
					switch {
					case j < 0 && kvc != nil:
						t.Fatalf("%s: Find(LT, %s) = %s, want nothing", when, target, kvc.Key)
					case j >= 0 && (kvc == nil || kvc.Key != want[j]):
						t.Fatalf("%s: Find(LT, %s) = %v, want %s", when, target, kvc, want[j])
					}
					kvc.Close()
				}
			}
			perm := mk(rng)
			for step, i := range perm {
				k := memOrderKey(i)
				v := fmt.Sprintf("v%d", step)
				mustPut(t, db, k, v)
				model[k] = v
				switch {
				case step%7 == 3: // overwrite an earlier key
					k := memOrderKey(perm[rng.IntN(step+1)])
					if _, ok := model[k]; ok {
						v := fmt.Sprintf("w%d", step)
						mustPut(t, db, k, v)
						model[k] = v
					}
				case step%31 == 5: // delete an earlier key
					k := memOrderKey(perm[rng.IntN(step+1)])
					panicOn(db.Delete(k))
					delete(model, k)
				}
				if step == len(perm)/3 || step == len(perm)/3+1 || step == 2*len(perm)/3 {
					check(fmt.Sprintf("after %d Puts", step+1))
				}
			}
			check("at the end")
			panicOn(db.Sync())
			check("after Sync")
		})
	}
}

// BenchmarkFirstScanAfterPuts reports what it costs, per key, to make the
// keys of a load scannable: the first ordered read after the Puts.
func BenchmarkFirstScanAfterPuts(b *testing.B) {
	const n = 500000
	for _, order := range []string{"ascending", "random"} {
		b.Run(order, func(b *testing.B) {
			keys := make([]string, n)
			for i := range keys {
				keys[i] = memOrderKey(i)
			}
			if order == "random" {
				rand.New(rand.NewPCG(1, 2)).Shuffle(n, func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
			}
			val := make([]byte, 32)
			var total time.Duration
			for i := 0; i < b.N; i++ {
				db := memOrderOpen(b)
				for _, k := range keys {
					if _, err := db.Put(k, val, 0); err != nil {
						b.Fatal(err)
					}
				}
				t0 := time.Now()
				kvc, _, err := db.Find(GTE, memOrderKey(n/2))
				total += time.Since(t0)
				if err != nil || kvc == nil {
					b.Fatalf("Find: %v %v", kvc, err)
				}
				kvc.Close()
				db.Close()
			}
			b.ReportMetric(float64(total.Nanoseconds())/float64(b.N)/n, "first_scan_ns/key")
		})
	}
}
