package main

// load_treedb: a TreeDB (github.com/snissn/gomap/TreeDB) ingestion
// benchmark comparable to ../load_yogadb and ../load_pebble.
//
// Usage:
//   ./load_treedb <file-of-keys>   # ingest one key per line (key duplicated as value)
//   ./load_treedb                  # full ordered scan of bench_treedb.db to stdout
//
// Durability settings are chosen to match the other two benchmarks:
// load_yogadb uses OmitMemWalFsync + Commit(false) + one Sync at the end;
// load_pebble uses Sync:false + Flush at the end. Here we use
// ProfileCommandWALRelaxed (ordinary batch Write() is not fsync-acknowledged)
// and one Checkpoint() at the end to publish a sealed durable root.

import (
	"bufio"
	"fmt"
	"log"
	"os"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
)

var newline = []byte("\n")
var colon = []byte(":")

func main() {
	dbPath := "bench_treedb.db"

	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dbPath)
	db, err := treedb.Open(opts)
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		t2 := time.Now()
		panicOn(db.Close())
		fmt.Fprintf(os.Stderr, "TreeDB Close() took: %v\n", time.Since(t2))
	}()

	if len(os.Args) == 1 {
		justShowAll(db, dbPath)
		return
	}

	dataPath := os.Args[1]
	if !fileExists(dataPath) {
		panicf("could not locate dataPath '%v'", dataPath)
	}

	file, err := os.Open(dataPath)
	if err != nil {
		log.Fatal(err)
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)

	// Configuration for batching (same as load_yogadb).
	const maxBatchCount = 1000
	batch := db.NewBatch()
	currentBatchCount := 0

	const dupKeyToVal = true
	//const dupKeyToVal = false
	if dupKeyToVal {
		vv("note: duplicating key as value too. This will double our logical write!")
	}
	fmt.Fprintf(os.Stderr, "Starting Batched TreeDB ingestion to dbPath: %v ...\n", dbPath)
	t0 := time.Now()

	nkeys := 0
	var logicalBytes int64
	for scanner.Scan() {
		key := scanner.Bytes() // batch.Set copies key and value.

		if dupKeyToVal {
			err = batch.Set(key, key)
			logicalBytes += int64(2 * len(key))
		} else {
			err = batch.Set(key, nil)
			logicalBytes += int64(len(key))
		}
		panicOn(err)
		nkeys++

		currentBatchCount++
		if currentBatchCount >= maxBatchCount {
			panicOn(batch.Write()) // no fsync under ProfileCommandWALRelaxed
			panicOn(batch.Close())
			batch = db.NewBatch()
			currentBatchCount = 0
		}
	}
	if err := scanner.Err(); err != nil {
		log.Fatal(err)
	}

	// Commit any remaining keys that didn't fill up the final batch.
	if currentBatchCount > 0 {
		panicOn(batch.Write())
	}
	panicOn(batch.Close())

	tWrites := time.Since(t0)

	// One durable boundary at the end, analogous to yogadb's db.Sync().
	tcp := time.Now()
	panicOn(db.Checkpoint())
	elapCheckpoint := time.Since(tcp)
	elapsed := time.Since(t0)

	fmt.Fprintf(os.Stderr, "TreeDB ingested %v keys (%v logical bytes)\n", nkeys, logicalBytes)
	fmt.Fprintf(os.Stderr, "TreeDB batch writes took: %v; Checkpoint took: %v\n", tWrites, elapCheckpoint)
	fmt.Fprintf(os.Stderr, "TreeDB ingestion finished in: %s\n", elapsed)
	fmt.Fprintf(os.Stderr, "--------------------------------------------------\n")
}

func justShowAll(db *treedb.DB, dbPath string) {
	t0 := time.Now()
	saw := 0
	buf := make([]byte, 0, 4<<20)

	iter, err := db.Iterator(nil, nil)
	panicOn(err)
	defer iter.Close()
	for ; iter.Valid(); iter.Next() {
		key := iter.Key()
		value := iter.Value()
		need := 2 + len(key) + len(value)
		if len(buf)+need > cap(buf) {
			os.Stdout.Write(buf)
			buf = buf[:0]
		}
		buf = append(buf, key...)
		if len(value) > 0 {
			buf = append(buf, colon...)
			buf = append(buf, value...)
		}
		buf = append(buf, newline...)
		saw++
	}
	panicOn(iter.Error())
	if len(buf) > 0 {
		os.Stdout.Write(buf)
	}
	os.Stdout.Sync()
	fmt.Fprintf(os.Stderr, "TreeDB saw %v presently in the DB ('%v'); full scan took %v\n", saw, dbPath, time.Since(t0))
}
