// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package objstore

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"io/fs"
	"maps"
	"path/filepath"

	objcommon "github.com/jeremyhahn/go-objstore/pkg/common"
	objfactory "github.com/jeremyhahn/go-objstore/pkg/factory"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// walkedRoots maps each provider whose List walks a directory tree to the
// setting naming that tree's root. The walk stats every entry it reads, and a
// commit journal is created and removed by every batch, so a journal inside
// the walked tree makes a concurrent List fail with "no such file or
// directory" the moment a commit finishes. Such a provider keeps its journal
// in a sibling tree (rootSetting + journalTreeSuffix) no listing visits;
// every other provider keeps it beside the data.
var walkedRoots = map[string]string{"local": "path"}

// journalTreeSuffix is appended to a walked provider's root to name the
// sibling tree that holds its commit journal.
const journalTreeSuffix = ".journal"

// openStores returns the data store and the store that holds its commit
// journal. For a provider outside walkedRoots both are store itself. For a
// provider in walkedRoots the data store is rooted at the physical directory,
// every symlink in the configured root resolved, and the journal in a store
// rooted beside that directory: the provider's walk does not descend into a
// symlinked root, and every spelling of the root -- a symlink, its target, a
// path through a symlinked parent -- must list one tree and reach the one
// journal recovery has to find. Every store opens through create, the creator
// New resolved for provider. It reports which stores it created
// (keptStores), so New tracks each provider by slot.
func openStores(provider string, create objfactory.StorageCreator, settings map[string]string, store objcommon.Storage, creds objcommon.Credentials) (keptStores, error) {
	rootSetting, walked := walkedRoots[provider]
	if !walked {
		return keptStores{data: store, journal: store}, nil
	}
	data, physical, err := canonicalStore(provider, create, settings, store, creds)
	if err != nil {
		return keptStores{}, err
	}
	kept := keptStores{data: data, dataCreated: physical != settings[rootSetting]}
	if err := refuseInTreeJournal(provider, kept.data); err != nil {
		return keptStores{}, err
	}
	root, err := journalRoot(physical)
	if err != nil {
		return keptStores{}, err
	}
	journalSettings := maps.Clone(settings)
	journalSettings[rootSetting] = root
	if kept.journal, err = create(journalSettings, creds); err != nil {
		return keptStores{}, err
	}
	kept.journalCreated = true
	return kept, nil
}

// keptStores is what openStores keeps: the data store and the journal
// store, and whether openStores created each one (in that order) or kept
// the store it was passed. New tracks the providers by these slots, never
// by comparing provider values (see sameStorage).
type keptStores struct {
	data, journal               objcommon.Storage
	dataCreated, journalCreated bool
}

// canonicalNamespace returns the settings that name the provider's
// namespace canonically, so every spelling of one namespace yields one
// namespaceKey and so one owner lock. A walked provider's root is replaced
// by its absolute, symlink-resolved path: a directory, a symlink to it and an
// unclean spelling of either are one namespace. Any other provider's
// namespace is its settings as given (bucket, prefix, endpoint), which the
// provider addresses verbatim. Call it after the provider has created its
// root, so the root resolves.
func canonicalNamespace(provider string, settings map[string]string) (map[string]string, error) {
	return resolveNamespace(provider, settings, filepath.EvalSymlinks)
}

// resolveNamespace is canonicalNamespace with the symlink resolution of the
// root given: filepath.EvalSymlinks for a root that must exist, physicalPath
// for one the provider may not have created yet.
func resolveNamespace(provider string, settings map[string]string, resolve func(string) (string, error)) (map[string]string, error) {
	rootSetting, walked := walkedRoots[provider]
	if !walked {
		return settings, nil
	}
	if settings[rootSetting] == "" {
		return nil, &MissingRootSettingError{Provider: provider, Setting: rootSetting}
	}
	abs, err := filepath.Abs(settings[rootSetting])
	if err != nil {
		return nil, err
	}
	physical, err := resolve(abs)
	if err != nil {
		return nil, err
	}
	canonical := maps.Clone(settings)
	canonical[rootSetting] = physical
	return canonical, nil
}

// physicalPath resolves the symlinks of abs. A path that does not exist yet
// (a local root the provider creates at its first open) resolves through
// its deepest existing ancestor, the missing tail joined back, so the key
// of a namespace is the same before its root is created and after.
func physicalPath(abs string) (string, error) {
	physical, err := filepath.EvalSymlinks(abs)
	if err == nil || !errors.Is(err, fs.ErrNotExist) {
		return physical, err
	}
	parent := filepath.Dir(abs)
	if parent == abs {
		return "", err
	}
	resolved, err := physicalPath(parent)
	if err != nil {
		return "", err
	}
	return filepath.Join(resolved, filepath.Base(abs)), nil
}

// canonicalStore returns store reopened on its physical root, the root setting
// with every symlink resolved, for a provider whose root the store walks: the
// walk does not follow a root symlink, so a store on a symlinked root lists
// nothing. physical is that root. A provider with no walked root returns store
// and "" unchanged.
func canonicalStore(provider string, create objfactory.StorageCreator, settings map[string]string, store objcommon.Storage, creds objcommon.Credentials) (_ objcommon.Storage, physical string, err error) {
	rootSetting, walked := walkedRoots[provider]
	if !walked {
		return store, "", nil
	}
	// The provider has created its root by now, so it resolves.
	physical, err = filepath.EvalSymlinks(settings[rootSetting])
	if err != nil {
		return nil, "", err
	}
	if physical != settings[rootSetting] {
		dataSettings := maps.Clone(settings)
		dataSettings[rootSetting] = physical
		if store, err = create(dataSettings, creds); err != nil {
			return nil, "", err
		}
	}
	return store, physical, nil
}

// journalRoot names the sibling tree that holds the journal of a store rooted
// at root, which openStores has already resolved to its physical
// directory. The root is made absolute and cleaned first, so "/data/db/." and
// "/data/db/" both yield "/data/db.journal" rather than a path inside the
// data tree.
func journalRoot(root string) (string, error) {
	abs, err := filepath.Abs(root)
	if err != nil {
		return "", err
	}
	return filepath.Clean(abs) + journalTreeSuffix, nil
}

// localRoots returns every path the local provider and openStores occupy for
// a local settings "path": the path made absolute against the process working
// directory (as the local provider opens a relative path), its physical
// directory when the path exists and resolves through a symlink elsewhere, and
// the commit-journal sibling of the physical directory (of the absolute path
// while it does not exist yet). It is the reservation source for callers that
// must never hand these paths to another store or remove them.
func localRoots(path string) ([]string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	abs = filepath.Clean(abs)
	roots := []string{abs}
	physical := abs
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		physical = filepath.Clean(resolved)
		if physical != abs {
			roots = append(roots, physical)
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	journal, err := journalRoot(physical)
	if err != nil {
		return nil, err
	}
	return append(roots, journal), nil
}

// refuseInTreeJournal fails the open of a walked provider's store that still
// holds a commit journal inside its data tree, the layout earlier builds
// used. Such a journal is an interrupted batch this build would never look
// at, so serving the store would serve a half-applied batch. There is no
// recovery path: the store is refused.
func refuseInTreeJournal(provider string, store objcommon.Storage) error {
	rc, err := store.Get(journalName)
	if err != nil {
		if missingIn(context.Background(), store, journalName, err) {
			return nil
		}
		return err
	}
	_ = rc.Close()
	return &InTreeJournalError{Provider: provider}
}

// The commit journal gives the objstore backend atomic (all-or-nothing after
// recovery) batch commits, matching the file backend's contract: go-objstore
// providers offer no native multi-object transaction, so without a journal a
// mid-commit failure or crash could leave an arbitrary subset of a batch's
// operations applied. A batch commit first publishes every buffered
// operation as a single journal object (one atomic Put), then applies the
// operations to their per-key objects, and finally deletes the journal
// object. A crash before the journal Put is observed as durable leaves only
// an absent object (the batch never happened); a crash after leaves a
// present journal object that Open-time recovery replays in full (operations
// are absolute Set/Delete, so replay is idempotent).
//
// journalName lies outside both the "k/" (direct) and "h/" (hashed) key
// prefixes, exactly like formatMarkerName, so no key's encoded name can ever
// collide with it.

const (
	// journalName is the committed journal object.
	journalName = "qrdb-objstore-journal"

	// journalMagic identifies journal format version 1. Distinct from the
	// file backend's magic so the two formats are never confused if a
	// journal image is ever inspected out of context.
	journalMagic = "QRDBOJ1\x00"

	// journalOpSet and journalOpDelete tag each journal record.
	journalOpSet    = byte(0)
	journalOpDelete = byte(1)
)

// castagnoli is the CRC-32C table used to detect a torn or corrupt journal
// object.
var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// encodeJournal renders the buffered operations as a self-verifying journal
// image: magic, records, and a trailing CRC-32C over everything before it.
func encodeJournal(ops []storage.BufferedOp) []byte {
	var b bytes.Buffer
	b.WriteString(journalMagic)
	var n [4]byte
	for _, op := range ops {
		if op.Deleted {
			b.WriteByte(journalOpDelete)
		} else {
			b.WriteByte(journalOpSet)
		}
		binary.BigEndian.PutUint32(n[:], uint32(len(op.Key)))
		b.Write(n[:])
		b.Write(op.Key)
		if op.Deleted {
			continue
		}
		binary.BigEndian.PutUint32(n[:], uint32(len(op.Value)))
		b.Write(n[:])
		b.Write(op.Value)
	}
	binary.BigEndian.PutUint32(n[:], crc32.Checksum(b.Bytes(), castagnoli))
	b.Write(n[:])
	return b.Bytes()
}

// decodeJournal parses and verifies a journal image. A short, unmagiced, or
// checksum-failing image returns JournalCorruptError.
func decodeJournal(data []byte) ([]storage.BufferedOp, error) {
	if len(data) < len(journalMagic)+4 || string(data[:len(journalMagic)]) != journalMagic {
		return nil, &JournalCorruptError{Reason: "missing or unknown journal header"}
	}
	body, sum := data[:len(data)-4], binary.BigEndian.Uint32(data[len(data)-4:])
	if crc32.Checksum(body, castagnoli) != sum {
		return nil, &JournalCorruptError{Reason: "checksum mismatch"}
	}

	ops := []storage.BufferedOp{}
	rest := body[len(journalMagic):]
	readN := func(n int) ([]byte, bool) {
		if len(rest) < n {
			return nil, false
		}
		out := rest[:n]
		rest = rest[n:]
		return out, true
	}
	for len(rest) > 0 {
		tag, ok := readN(1)
		if !ok {
			return nil, &JournalCorruptError{Reason: "truncated record tag"}
		}
		klenB, ok := readN(4)
		if !ok {
			return nil, &JournalCorruptError{Reason: "truncated key length"}
		}
		key, ok := readN(int(binary.BigEndian.Uint32(klenB)))
		if !ok {
			return nil, &JournalCorruptError{Reason: "truncated key"}
		}
		op := storage.BufferedOp{Key: append([]byte{}, key...)}
		switch tag[0] {
		case journalOpDelete:
			op.Deleted = true
		case journalOpSet:
			vlenB, vok := readN(4)
			if !vok {
				return nil, &JournalCorruptError{Reason: "truncated value length"}
			}
			val, vok2 := readN(int(binary.BigEndian.Uint32(vlenB)))
			if !vok2 {
				return nil, &JournalCorruptError{Reason: "truncated value"}
			}
			op.Value = append([]byte{}, val...)
		default:
			return nil, &JournalCorruptError{Reason: "unknown record tag"}
		}
		ops = append(ops, op)
	}
	return ops, nil
}

// writeJournal durably publishes the journal image as a single object Put.
// After it returns nil the batch WILL be applied -- by the caller now, or by
// recovery after a crash.
func (e *Engine) writeJournal(image []byte) error {
	if err := e.journal.Put(journalName, bytes.NewReader(image)); err != nil {
		return &JournalWriteError{Err: err}
	}
	return nil
}

// clearJournal removes the committed journal object after its operations
// have been fully applied, making the commit final.
func (e *Engine) clearJournal() error {
	if err := e.journal.Delete(journalName); err != nil && !missingIn(context.Background(), e.journal, journalName, err) {
		return &JournalWriteError{Err: err}
	}
	return nil
}

// recoverJournal completes an interrupted batch commit at Open time: a
// present journal object is decoded, fully re-applied (idempotent absolute
// operations), and removed. A corrupt journal fails the open -- the store's
// last batch is in an unknown state and silently serving it would break the
// state machine determinism contract.
func (e *Engine) recoverJournal() error {
	rc, err := e.journal.Get(journalName)
	if err != nil {
		if missingIn(context.Background(), e.journal, journalName, err) {
			return nil
		}
		return err
	}
	data, err := io.ReadAll(rc)
	_ = rc.Close()
	if err != nil {
		return err
	}
	ops, err := decodeJournal(data)
	if err != nil {
		return err
	}
	if err := e.applyBufferedOps(ops); err != nil {
		return err
	}
	return e.clearJournal()
}

// resolvePendingJournal completes a commit an earlier failure left
// journaled (see journalPending), so the caller's write is decided against,
// and lands after, the whole batch. While the provider still cannot apply it
// the journal stays pending and the caller's write is refused. The caller
// holds journalMu; the replay takes writeMu exclusive.
func (e *Engine) resolvePendingJournal() error {
	if !e.journalPending.Load() {
		return nil
	}
	e.writeMu.Lock()
	defer e.writeMu.Unlock()
	if err := e.recoverJournal(); err != nil {
		return err
	}
	e.journalPending.Store(false)
	return nil
}

// settlePendingJournal is resolvePendingJournal for a writer that does not
// hold journalMu. The common case, nothing pending, costs one atomic load.
func (e *Engine) settlePendingJournal() error {
	if !e.journalPending.Load() {
		return nil
	}
	e.journalMu.Lock()
	defer e.journalMu.Unlock()
	return e.resolvePendingJournal()
}

// SettlePending implements storage.PendingSettler: it applies the commit a
// failed batch left pending in the journal, if any, so a caller that reads
// guards next reads the state its own write will land on. Lock order is
// journalMu then writeMu, as for every write.
func (e *Engine) SettlePending() error {
	leave, err := e.enter()
	if err != nil {
		return err
	}
	defer leave()
	return e.settlePendingJournal()
}

// enterWrite takes writeMu shared for a Set or Delete with no commit
// pending, resolving a pending one first. journalPending changes only under
// writeMu held exclusive, so the check made here holds until the caller's
// write is done: no write lands where the next write's replay would apply a
// failed batch over it. On success the caller releases writeMu with RUnlock.
func (e *Engine) enterWrite() error {
	for {
		e.writeMu.RLock()
		if e.reclaimed {
			e.writeMu.RUnlock()
			return &storage.ClosedError{}
		}
		if !e.journalPending.Load() {
			return nil
		}
		e.writeMu.RUnlock()
		if err := e.settlePendingJournal(); err != nil {
			return err
		}
	}
}
