package yogadb

import (
	"bytes"
	"fmt"
	"testing"
	"unsafe"
)

// SetBytesView keeps a large value as the caller's slice until Commit
// (no copy), copies the key and an inline value, and nothing refers to
// the caller's memory once Commit returns: the caller may then reuse it.
func TestBatch_SetBytesViewZeroCopyLargeValues(t *testing.T) {
	for _, readsFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("allowReadsFirst=%v", readsFirst), func(t *testing.T) {
			testBatchSetBytesView(t, readsFirst)
		})
	}
}

func testBatchSetBytesView(t *testing.T, readsFirst bool) {
	fs, dir := newTestFS(t)
	db := openTestDBAt(fs, t, dir, &Config{DisableBackgroundFlush: true})
	defer db.Close()
	if readsFirst {
		db.AllowReads()
	}

	const n = 200
	keyBuf := make([]byte, 0, n*16)
	vals := make([][]byte, n)
	want := make([][]byte, n)
	b := db.sess().NewBatch()
	for i := 0; i < n; i++ {
		at := len(keyBuf)
		keyBuf = fmt.Appendf(keyBuf, "view%05d", i)
		key := keyBuf[at:len(keyBuf):len(keyBuf)]
		size := 300 + i
		if i%4 == 0 {
			size = vlogInlineThreshold // inline
		}
		vals[i] = bytes.Repeat([]byte{byte(i)}, size)
		want[i] = bytes.Clone(vals[i])
		panicOn(b.SetBytesView(key, vals[i], 0))

		got := b.puts[len(b.puts)-1].Value
		large := size > vlogInlineThreshold
		if aliases := unsafe.SliceData(got) == unsafe.SliceData(vals[i]); aliases != large {
			t.Fatalf("value %d (%d bytes): batch refers to the caller's slice = %v, want %v", i, size, aliases, large)
		}
	}
	if _, err := b.Commit(true); err != nil {
		t.Fatal(err)
	}
	// The caller reuses its memory.
	for i := range keyBuf {
		keyBuf[i] = 'X'
	}
	for _, v := range vals {
		for j := range v {
			v[j] = 0xee
		}
	}
	if !readsFirst {
		db.AllowReads()
	}
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("view%05d", i)
		got, found, _, _, err := db.sess().Get(key)
		if err != nil || !found {
			t.Fatalf("Get(%q): found=%v err=%v", key, found, err)
		}
		if !bytes.Equal(got, want[i]) {
			t.Fatalf("Get(%q): value changed with the caller's buffer", key)
		}
	}
	if must(db.sess().LenExact()) != n {
		t.Fatalf("Len = %d, want %d", must(db.sess().LenExact()), n)
	}
}
