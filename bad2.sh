#!/bin/bash

## idea: full scan poisons the next test.

##cd /home/jaten/go/src/github.com/snissn/gomap/cmd/unified_bench && go install && unified_bench -dbs "treedb,pebble,yogadb" -profile durable -keys 1000000 -valsize 256 -val-pattern repeat_tail64 -test batch_random,batch_write,random_read,prefix_scan,full_scan -isolate-db-processes -compact-after-run -checkpoint-between-tests

cd /home/jaten/go/src/github.com/snissn/gomap/cmd/unified_bench && go install && unified_bench -dbs "pebble,yogadb" -profile durable -keys 1000000 -valsize 256 -val-pattern repeat_tail64 -test prefix_scan -isolate-db-processes -compact-after-run -checkpoint-between-tests
# -compact-after-run -checkpoint-between-tests

## originally: before commenting out replace github.com/minio/minlz => github.com/snissn/minlz v0.1.0-snissn.1 in ~/go/src/github.com/snissn/gomap/go.mod
## 
##         Test     TreeDB     Pebble     YogaDB
## ------------  ---------  ---------  ---------
## Batch Random    540,942    200,479    626,931
##  Batch Write    734,084  1,021,793    586,056
##  Random Read    216,498    204,784  1,596,902
##    Full Scan  1,440,318  1,654,084    495,595
##  Prefix Scan  1,660,839  3,553,194     50,674
## 
## Disk Usage (End of Run)
## TreeDB:
##   maindb/index.db: 48 MiB
##   maindb/wal: total=4 MiB files=2 commit=4 MiB other=11 B
##   maindb/leaf_vlog: total=267 MiB files=21 value=267 MiB other=2 KiB
## 
## Other DBs:
##   Pebble: total=191 MiB files=149
##   YogaDB: total=499 MiB files=7
## 
## Memory Usage Summary
## DB      HeapAlloc  HeapInuse  LiveRSS  PeakRSS  Mode    
## ------  ---------  ---------  -------  -------  --------
## TreeDB    799 MiB    805 MiB  1.9 GiB  1.9 GiB  isolated
## Pebble      7 MiB      9 MiB  673 MiB  673 MiB  isolated
## YogaDB    593 MiB    668 MiB    1 GiB    1 GiB  isolated
## 
## Per-Test Allocations (B/op, allocs/op)
## Test          TreeDB                    Pebble                    YogaDB                    
## ------------  ------------------------  ------------------------  --------------------------
## Batch Random  2363 B/op, 0.1 allocs/op  1219 B/op, 0.1 allocs/op     884 B/op, 0.1 allocs/op
## Batch Write   1672 B/op, 0.0 allocs/op  1173 B/op, 0.0 allocs/op     834 B/op, 0.1 allocs/op
## Random Read    192 B/op, 0.0 allocs/op   215 B/op, 3.1 allocs/op      74 B/op, 1.1 allocs/op
## Full Scan        0 B/op, 0.0 allocs/op     0 B/op, 0.0 allocs/op     364 B/op, 2.0 allocs/op
## Prefix Scan     32 B/op, 0.1 allocs/op     5 B/op, 0.0 allocs/op  20279 B/op, 79.6 allocs/op
## 
