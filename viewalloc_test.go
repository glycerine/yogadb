package yogadb

import (
	"fmt"
	"testing"
)

// TestViewIterAllocs: a View with one iterator, sought into the lower
// layer, costs the transaction, the iterator and the reader index's
// iterator stack: three allocations (the memtables the View loads, and
// its list of iterators, live in the transaction).
func TestViewIterAllocs(t *testing.T) {
	if SessionDebug {
		t.Skip("SessionDebug's owner check allocates")
	}
	db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true})
	panicOn(err)
	defer db.Close()
	db.AllowReads()
	for i := 0; i < 5000; i++ {
		_, err := db.sess().Put(fmt.Sprintf("k%06d", i), []byte("v"), 0)
		panicOn(err)
	}
	panicOn(db.sess().Sync())
	key := "k002500"
	n := testing.AllocsPerRun(1000, func() {
		tx := must(db.sess().BeginView())
		it := tx.NewIter()
		it.Seek(key)
		if !it.Valid() || it.Key() != key {
			panic("not found")
		}
		it.Close()
		tx.Close()
	})
	if n > 3 {
		t.Fatalf("a View with one iterator made %v allocations, want <= 3", n)
	}
}
