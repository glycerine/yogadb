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
	kvc, _, err := db.sess().Find(GTE, memOrderKey(500))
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
		kvc, _, err := db.sess().Find(LTE, "zzz")
		if err != nil || kvc == nil || kvc.Key != memOrderKey((round+1)*n-1) {
			t.Fatalf("round %d: Find(LTE) = %v, %v", round, kvc, err)
		}
		kvc.Close()
		if got := db.mt.ordSorted; got != 0 {
			t.Fatalf("round %d: %d keys went through a comparison sort, want 0", round, got)
		}
	}
}

// The same for a load in Batches. A Batch commit has exclusive access and
// adds ascending keys to the end of the index as it goes. When it cannot,
// because Puts came just before it, the keys wait for the next ordered
// read like any others; and since the keys of one Batch share an HLC, the
// HLC alone does not say in what order those arrived.
func TestMemtableOrder_AscendingBatchesNeedNoSort(t *testing.T) {
	for _, putFirst := range []bool{false, true} {
		db := memOrderOpen(t)
		const n, per = 50000, 1000
		want := 0
		for round := 0; round < 2; round++ {
			if putFirst {
				// sorts just before the round's first Batch key
				mustPut(t, db, memOrderKey(round * n)[:11], "v")
				want++
			}
			for i := round * n; i < (round+1)*n; i += per {
				b := db.sess().NewBatch()
				for j := i; j < i+per; j++ {
					panicOn(b.Set(memOrderKey(j), []byte("v"), 0))
				}
				_, err := b.Commit(false)
				panicOn(err)
			}
			// a few single Puts after the Batches, still ascending
			mustPut(t, db, memOrderKey((round+1)*n-1)+"a", "v")
			mustPut(t, db, memOrderKey((round+1)*n-1)+"b", "v")
			want += n + 2
			kvc, _, err := db.sess().Find(GTE, memOrderKey(round*n+500))
			if err != nil || kvc == nil || kvc.Key != memOrderKey(round*n+500) {
				t.Fatalf("putFirst=%v round %d: Find(GTE) = %v, %v", putFirst, round, kvc, err)
			}
			kvc.Close()
			if got := db.mt.ordSorted; got != 0 {
				t.Fatalf("putFirst=%v round %d: %d keys went through a comparison sort, want 0", putFirst, round, got)
			}
		}
		count := 0
		prev := ""
		panicOn(db.sess().View(func(ro *ReadOnlyTx) error {
			ro.Ascend("", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
				if key <= prev {
					t.Fatalf("putFirst=%v: scan returned %s after %s", putFirst, key, prev)
				}
				prev = key
				count++
				return true
			})
			return nil
		}))
		if count != want {
			t.Fatalf("putFirst=%v: scan returned %d keys, want %d", putFirst, count, want)
		}
		db.Close()
	}
}

// A few keys out of place among ascending ones are not a reason to give
// up on the arrival order, and many are: either way the scan is right.
func TestMemtableOrder_SortsWhenOutOfOrder(t *testing.T) {
	for _, late := range []int{1, 2000} {
		db := memOrderOpen(t)
		const n = 20000
		for i := late; i < n; i++ {
			mustPut(t, db, memOrderKey(i), "v")
		}
		for i := late - 1; i >= 0; i-- {
			mustPut(t, db, memOrderKey(i), "v")
		}
		count := 0
		panicOn(db.sess().View(func(ro *ReadOnlyTx) error {
			ro.Ascend("", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
				if key != memOrderKey(count) {
					t.Fatalf("late=%d: scan position %d is %s", late, count, key)
				}
				count++
				return true
			})
			return nil
		}))
		if count != n {
			t.Fatalf("late=%d: scan returned %d keys, want %d", late, count, n)
		}
		if got := db.mt.ordSorted; got != n {
			t.Fatalf("late=%d: %d keys went through a comparison sort, want %d", late, got, n)
		}
		db.Close()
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
				panicOn(db.sess().View(func(ro *ReadOnlyTx) error {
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
					kvc, _, err := db.sess().Find(GTE, target)
					panicOn(err)
					switch {
					case i == len(want) && kvc != nil:
						t.Fatalf("%s: Find(GTE, %s) = %s, want nothing", when, target, kvc.Key)
					case i < len(want) && (kvc == nil || kvc.Key != want[i]):
						t.Fatalf("%s: Find(GTE, %s) = %v, want %s", when, target, kvc, want[i])
					}
					kvc.Close()
					j := sort.SearchStrings(want, target) - 1
					kvc, _, err = db.sess().Find(LT, target)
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
					panicOn(db.sess().Delete(k))
					delete(model, k)
				case step%53 == 7: // a Batch of new keys just after this one
					b := db.sess().NewBatch()
					for j := 0; j < 5; j++ {
						k := fmt.Sprintf("%s~%d", memOrderKey(i), j)
						panicOn(b.Set(k, []byte(v), 0))
						model[k] = v
					}
					_, err := b.Commit(false)
					panicOn(err)
				}
				if step == len(perm)/3 || step == len(perm)/3+1 || step == 2*len(perm)/3 || step%2500 == 60 {
					check(fmt.Sprintf("after %d Puts", step+1))
				}
			}
			check("at the end")
			panicOn(db.sess().Sync())
			check("after Sync")
		})
	}
}

// BenchmarkFirstScanAfterPuts reports what it costs, per key, to make the
// keys of a load scannable: the first ordered read after the Puts.
func BenchmarkFirstScanAfterPuts(b *testing.B) {
	const n = 500000
	for _, order := range []string{"ascending", "ascending batches", "random"} {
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
				if order == "ascending batches" {
					for lo := 0; lo < n; lo += 10000 {
						batch := db.sess().NewBatch()
						for _, k := range keys[lo : lo+10000] {
							panicOn(batch.Set(k, val, 0))
						}
						_, err := batch.Commit(false)
						panicOn(err)
					}
				} else {
					for _, k := range keys {
						if _, err := db.sess().Put(k, val, 0); err != nil {
							b.Fatal(err)
						}
					}
				}
				t0 := time.Now()
				kvc, _, err := db.sess().Find(GTE, memOrderKey(n/2))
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
