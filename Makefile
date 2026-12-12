
.PHONY: all fuzz bench

YOGADB_API_FUZZ_RUNS ?= 100000
YOGADB_API_FUZZ_SEED ?= 0x9e3779b97f4a7c15
YOGADB_API_FUZZ_GOROUTINES ?= 1

all: 
	go install
	cd cmd/ymerge_into && go install
	cd cmd/yload && go install
	cd cmd/yview && go install
	cd cmd/yvac && go install
	cd cmd/ydiff && go install
	cd load_yogadb && go install
	cd cmd/yogabench && go install

fuzz:
	#rm -rf ~/anchorfuzz/
	#go test -c -fuzz=FuzzAnchorTreeDrift -tags memfs # for gdb.
	#go test -tags memfs -fuzz FuzzAnchorTreeDrift -fuzztime 30m -run=xxx -timeout 35m
	YOGADB_API_FUZZ_RUNS=$(YOGADB_API_FUZZ_RUNS) YOGADB_API_FUZZ_SEED=$(YOGADB_API_FUZZ_SEED) YOGADB_API_FUZZ_GOROUTINES=$(YOGADB_API_FUZZ_GOROUTINES) go test -run '^TestYogaDBAPI$$' -count=1 -timeout 20h -tags memfs -v || true
	go test -fuzz KeyStable -fuzztime=5m -run=xxx -tags memfs || true
	go test -fuzz FuzzBulkLoadReloadBeforeAllowReads -fuzztime 5m -run=xxx -tags memfs || true
	go test -fuzz FuzzBulkLoadBeforeAllowReads -fuzztime 5m -run=xxx -tags memfs || true
	go test -fuzz FuzzAnchorTreeDrift -fuzztime 5m -run=xxx -tags memfs || true
	go test -fuzz FuzzFlexTree -fuzztime 5m -run=xxx -tags memfs || true
	go test -fuzz FuzzBruteForce -fuzztime 5m -run=xxx -tags memfs || true
	go test -fuzz FuzzIntervalCache_Dedup -fuzztime 5m -run=xxx -tags memfs || true
	go test -fuzz FuzzIntervalCache_FindKey -fuzztime 5m -run=xxx -tags memfs || true
	go test -fuzz FuzzIntervalCache_Mutations -fuzztime 5m -run=xxx -tags memfs || true
	go test -fuzz FuzzSparseIndexTree -fuzztime 5m -run=xxx -tags memfs || true
	go test -fuzz FuzzFlexSpace -fuzztime 30m -run=xxx -timeout 35m -tags memfs || true
	go test -fuzz FuzzRecoveryFlexSpace -fuzztime 30m -run=xxx -timeout 35m -tags memfs || true
	go test -fuzz FuzzFlexDBVtypRoundTrip -fuzztime 1m -run=xxx -timeout 1m -tags memfs || true

rocks:
	# benchmark versus RocksDB and CockroachDB/Pebble. Requires rocksdb source installed locally on linux.
	# note that the benchmem allocations will be off for rocksdb since most are in opqaque C/C++.
	CGO_ENABLED=1 go test -tags rocksdb -run '^$$' \
	-bench 'Benchmark_LoadOnly_RocksDB|Benchmark_Iter_RocksDB_Ascend' \
	-benchtime=10x -count=3
	cd bench && go test -v -run=xxx -bench=Iter

bench:
	cd cmd/yogabench && go install
	rm -rf ycsb.out.dir/; yogabench ycsb -dir ycsb.out.dir -gb 1
