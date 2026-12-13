//go:build !linux

package yogadb

import "errors"

const vlogMmapSupported = false

func mmapFile(fd uintptr, size int64) ([]byte, error) {
	return nil, errors.New("vlog: no mapping on this platform")
}

func munmapFile(b []byte) error { return nil }
