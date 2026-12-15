package yogadb

import (
	"fmt"
	"strings"
	"testing"
)

// A scan fills its prefetch spans with at most iterPreFetchKeyCount
// entries at a time. A fill that held only tombstones ended the scan, so
// a run of deleted keys longer than that hid every key after it (before
// it, scanning backward): Brief's op log, whose oldest 900 entries a
// truncation deletes in one batch, read as empty, and replication to a
// peer that needed those ops stopped.
func TestScanPastLongTombstoneRuns(t *testing.T) {
	const n = 3000
	runs := []struct {
		name     string
		from, to int // deleted: [from, to)
	}{
		{"prefix", 0, 900},
		{"middle", 700, 700 + 2*iterPreFetchKeyCount + 1},
		{"suffix", n - 1300, n},
		{"just_one_fill", 100, 100 + iterPreFetchKeyCount},
	}
	for _, r := range runs {
		for _, synced := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/synced=%v", r.name, synced), func(t *testing.T) {
				fs, dir := newTestFS(t)
				db := openTestDBAt(fs, t, dir, &Config{OmitMemWalFsync: true, DisableBackgroundFlush: true})
				defer db.Close()
				sess := db.NewSessionPerGoro()
				defer sess.Close()
				key := func(i int) string { return fmt.Sprintf("o/%016x", i) }
				for i := 0; i < n; i += 100 {
					b := sess.NewBatch()
					for j := i; j < i+100; j++ {
						panicOn(b.Set(key(j), []byte(strings.Repeat("v", 150)), 0))
					}
					panicOn(b.Set("p/other", []byte("x"), 0)) // a key past the range
					_, err := b.Commit(false)
					b.Close()
					panicOn(err)
					panicOn(sess.Sync())
				}
				b := sess.NewBatch()
				for j := r.from; j < r.to; j++ {
					b.Delete(key(j))
				}
				_, err := b.Commit(false)
				b.Close()
				panicOn(err)
				if synced {
					panicOn(sess.Sync()) // the tombstones go to FlexSpace
				}
				var want []string
				for i := 0; i < n; i++ {
					if i < r.from || i >= r.to {
						want = append(want, key(i))
					}
				}
				var up, down []string
				panicOn(sess.View(func(tx *ReadOnlyTx) error {
					tx.AscendRange("o/", "o0", func(k string, _ []byte, _ uint64, _ HLC) bool {
						up = append(up, k)
						return true
					})
					tx.DescendRange("o0", "o/", func(k string, _ []byte, _ uint64, _ HLC) bool {
						down = append(down, k)
						return true
					})
					return nil
				}))
				if !sameKeys(up, want) {
					t.Errorf("ascending: %d keys, want %d", len(up), len(want))
				}
				for i, j := 0, len(down)-1; i < j; i, j = i+1, j-1 {
					down[i], down[j] = down[j], down[i]
				}
				if !sameKeys(down, want) {
					t.Errorf("descending: %d keys, want %d", len(down), len(want))
				}
			})
		}
	}
}

func sameKeys(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
