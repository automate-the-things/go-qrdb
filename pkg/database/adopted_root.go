package database

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
)

// adoptedRootsFile, in a database's own catalog directory, names each store
// root its create adopted -- an explicit data directory that already existed
// -- with the entries the directory held then. Those entries are not the
// database's: Drop removes from an adopted root only what the store put there,
// and the root itself only when that leaves it empty (go-qrdb#923 r7 P0).
const adoptedRootsFile = "adopted-roots.json"

// noteAdoptedRoot records root as adopted, with the entries it holds now, in
// dbDir's adoptedRootsFile when root already exists. A root that does not
// exist yet is the create's own and is not noted; a root already noted keeps
// the entries noted first.
func (m *Manager) noteAdoptedRoot(dbDir, root string) error {
	root = strings.TrimSpace(root)
	if root == "" {
		return nil
	}
	root = filepath.Clean(root)
	entries, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	adopted, err := readAdoptedRoots(dbDir)
	if err != nil {
		return err
	}
	if _, ok := adopted[root]; ok {
		return nil
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	adopted[root] = names
	data, err := json.Marshal(adopted)
	if err != nil {
		return err
	}
	return writeFileAtomic(dbDir, adoptedRootsFile, data)
}

// readAdoptedRoots reads dbDir's adoptedRootsFile: an empty map when there is
// none.
func readAdoptedRoots(dbDir string) (map[string][]string, error) {
	data, err := os.ReadFile(filepath.Join(dbDir, adoptedRootsFile)) //nolint:gosec // path is the manager's own catalog directory
	if errors.Is(err, os.ErrNotExist) {
		return map[string][]string{}, nil
	}
	if err != nil {
		return nil, err
	}
	adopted := map[string][]string{}
	if err := json.Unmarshal(data, &adopted); err != nil {
		return nil, err
	}
	return adopted, nil
}

// removeStoreRoot removes a dropped database's store root. A root its create
// made is the store's alone and is removed whole. A root its create adopted
// (adoptedRootsFile in dbDir) keeps every entry it held before the create:
// only the other entries -- the store's -- are removed, and the root itself
// only when nothing is left in it.
func removeStoreRoot(dbDir, root string) error {
	adopted, err := readAdoptedRoots(dbDir)
	if err != nil {
		return err
	}
	foreign, ok := adopted[filepath.Clean(root)]
	if !ok {
		return os.RemoveAll(root)
	}
	keep := make(map[string]struct{}, len(foreign))
	for _, name := range foreign {
		keep[name] = struct{}{}
	}
	entries, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	left := 0
	for _, e := range entries {
		if _, theirs := keep[e.Name()]; theirs {
			left++
			continue
		}
		if err := os.RemoveAll(filepath.Join(root, e.Name())); err != nil {
			return err
		}
	}
	if left > 0 {
		return nil
	}
	if err := os.Remove(root); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
