package yogadb

import (
	"fmt"
	"testing"

	"github.com/glycerine/vfs"
)

// An interval split holds the left half's published view until the next
// publishLower (holdView). EndSnapshot builds a stage engine, which
// splits intervals and never publishes, then installs its tree and
// cache: its held entries had to come with it. Before, they stayed held
// for ever, and a lock-free Get or a View's scan of such an interval
// saw it as the build left it: keys written into it after EndSnapshot
// were found by nothing but a locked read. (Brief's op log, whose keys
// sit between other prefixes, lost every op appended after a file copy
// to the readers that serve them to its replicas.)
func TestSnapshotEndPublishesTheStagesHeldViews(t *testing.T) {
	for _, sync := range []bool{false, true} {
		t.Run(fmt.Sprintf("sync=%v", sync), func(t *testing.T) {
			db := snapOpen(t, vfs.NewMem(), "src")
			sess := db.sess()
			key := func(i int) string { return fmt.Sprintf("o/%016x", i) }
			put := func(k string) {
				t.Helper()
				if _, err := sess.Put(k, []byte("v-"+k), 0); err != nil {
					t.Fatal(err)
				}
			}
			// Keys above the op log, so that its new keys go into an
			// interval in the middle, a split's left half.
			for i := 0; i < 200; i++ {
				put(fmt.Sprintf("q/%06d", i))
			}
			n := 0
			for ; n < 100; n++ {
				put(key(n))
			}
			snapRequire(t, sess.Sync())
			_, err := sess.BeginSnapshot()
			snapRequire(t, err)
			for ; n < 600; n++ { // the build splits their intervals
				put(key(n))
			}
			_, err = sess.EndSnapshot()
			snapRequire(t, err)
			for ; n < 900; n++ {
				put(key(n))
				if sync && n%50 == 0 {
					snapRequire(t, sess.Sync())
				}
			}
			snapRequire(t, sess.Sync())
			for i := 0; i < n; i++ {
				v, ok, _, _, err := sess.Get(key(i))
				snapRequire(t, err)
				if !ok || string(v) != "v-"+key(i) {
					t.Fatalf("Get(%s) = %q, %v after EndSnapshot", key(i), v, ok)
				}
			}
			seen := 0
			snapRequire(t, sess.View(func(tx *ReadOnlyTx) error {
				tx.AscendRange("o/", "o0", func(k string, _ []byte, _ uint64, _ HLC) bool {
					if k != key(seen) {
						t.Fatalf("scan: key %d is %s, want %s", seen, k, key(seen))
					}
					seen++
					return true
				})
				return nil
			}))
			if seen != n {
				t.Fatalf("scan found %d of %d keys", seen, n)
			}
		})
	}
}
