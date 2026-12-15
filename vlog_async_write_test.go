package yogadb

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/glycerine/vfs"
)

// gatedFile holds every WriteAt until gate is closed: a background write
// that has not landed yet.
type gatedFile struct {
	vfs.File
	gate chan struct{}
}

func (f *gatedFile) WriteAt(p []byte, off int64) (int, error) {
	<-f.gate
	return f.File.WriteAt(p, off)
}

// A batch commit writes its values to the VLOG in the background
// (appendBatchOneHLCAsync) while readers go on; a scan's readahead reads
// a window up to wbufOff, trusting every byte below it to be in the file.
// wbufOff must not pass the batch's entries before they are written:
// it did, and a View's scan over earlier values read past the file's end
// ("vlog readahead: ... EOF"), and stopped short.
func TestVLOGAsyncBatchWriteKeepsReadersInTheFile(t *testing.T) {
	fs, dir := newTestFS(t)
	vl, err := openValueLog(filepath.Join(dir, "LARGE.VLOG"), fs)
	if err != nil {
		t.Fatalf("openValueLog: %v", err)
	}
	defer vl.close()

	value := func(prefix string, i int) []byte {
		return bytes.Repeat([]byte(fmt.Sprintf("%s%04d.", prefix, i)), 300) // ~2.7 KB, not compressed away
	}
	var before [][]byte
	for i := 0; i < 12; i++ {
		before = append(before, value("before", i))
	}
	ptrs0, err := vl.appendBatchOneHLCAndSync(before, 1, true, false)
	if err != nil {
		t.Fatal(err)
	}

	real := vl.fd
	gate := make(chan struct{})
	vl.fd = &gatedFile{File: real, gate: gate}
	var batch [][]byte
	for i := 0; i < 8; i++ {
		batch = append(batch, value("batch", i))
	}
	ptrs1, err := vl.appendBatchOneHLCAsync(batch, 2, false, false)
	if err != nil {
		t.Fatal(err)
	}

	// The batch is not in the file yet: wbufOff must not claim it is.
	st, err := real.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if off := vl.wbufOff.Load(); off > st.Size() {
		t.Errorf("wbufOff %d is past the file's end %d while the batch is still being written", off, st.Size())
	}
	// A scan of the earlier values reads ahead in growing windows: none
	// may reach into the bytes being written.
	ra := &vlogReadahead{}
	for i, p := range ptrs0 {
		got, err := vl.readAheadAppend(nil, p, ra, false)
		if err != nil {
			t.Fatalf("readahead of earlier value %d while a batch is written: %v", i, err)
		}
		if !bytes.Equal(got, before[i]) {
			t.Fatalf("earlier value %d read wrong", i)
		}
	}

	close(gate)
	if err := vl.waitSync(); err != nil {
		t.Fatal(err)
	}
	if off, tail := vl.wbufOff.Load(), vl.tail; off != tail {
		t.Errorf("after the write landed: wbufOff %d, tail %d", off, tail)
	}
	ra = &vlogReadahead{}
	for i, p := range append(append([]VPtr{}, ptrs0...), ptrs1...) {
		want := func() []byte {
			if i < len(before) {
				return before[i]
			}
			return batch[i-len(before)]
		}()
		got, err := vl.readAheadAppend(nil, p, ra, false)
		if err != nil {
			t.Fatalf("value %d after the write: %v", i, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("value %d read wrong after the write", i)
		}
	}
	// An append after the batch lands after it, with wbufOff consistent.
	p, err := vl.append(value("after", 0), 3)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := vl.read(p); err != nil || !bytes.Equal(got, value("after", 0)) {
		t.Fatalf("append after the batch: %v", err)
	}
}

// An append while a batch is still being written waits for it: wbufOff,
// the start of the append buffer, would otherwise pass the batch.
func TestVLOGAppendWaitsForAsyncBatchWrite(t *testing.T) {
	fs, dir := newTestFS(t)
	vl, err := openValueLog(filepath.Join(dir, "LARGE.VLOG"), fs)
	if err != nil {
		t.Fatalf("openValueLog: %v", err)
	}
	defer vl.close()
	real := vl.fd
	gate := make(chan struct{})
	vl.fd = &gatedFile{File: real, gate: gate}
	big := bytes.Repeat([]byte("b"), 4000)
	if _, err := vl.appendBatchOneHLCAsync([][]byte{big, big}, 1, false, false); err != nil {
		t.Fatal(err)
	}
	done := make(chan VPtr)
	go func() {
		p, err := vl.append(bytes.Repeat([]byte("a"), 3000), 2)
		panicOn(err)
		done <- p
	}()
	select {
	case <-done:
		t.Fatal("append finished while the batch before it was still being written")
	default:
	}
	close(gate)
	p := <-done
	if off := vl.wbufOff.Load(); off != int64(p.Offset) {
		t.Fatalf("wbufOff %d, want the buffered append's offset %d", off, p.Offset)
	}
	st, err := real.Stat()
	panicOn(err)
	if st.Size() != int64(p.Offset) {
		t.Fatalf("file size %d, want the batch's end %d", st.Size(), p.Offset)
	}
}
