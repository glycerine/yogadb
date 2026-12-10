.PHONY:all read

all:
	rm -rf bench_treedb.db
	rm -f load_treedb
	go build
	./load_treedb ~/all
	du -sh bench_treedb.db

read:
	./load_treedb > /dev/null
