//go:build !unix

package database

import "os"

// dirIdentity reports no identity where the platform has no device and
// inode: a store root that lost its marker is then never taken for the
// create's own (removeStoreRoot, restoreStoreMarker).
func dirIdentity(string) (dev, ino uint64, ok bool, err error) {
	return 0, 0, false, nil
}

// fileIdentity reports no identity where the platform has none.
func fileIdentity(os.FileInfo) (dev, ino uint64, ok bool) {
	return 0, 0, false
}
