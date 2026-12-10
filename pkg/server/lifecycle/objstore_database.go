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

package lifecycle

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/localengine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
	"github.com/jeremyhahn/go-qrdb/pkg/util/securefile"
)

// objstoreInstanceFile is the file in a database's data directory naming
// the instance of its objstore store: 16 random bytes in hex, generated at
// the first open. The store's objects live under the bucket prefix
// objstoreDatabasePrefix + instance.
const objstoreInstanceFile = "QRDB-OBJSTORE-INSTANCE"

// objstoreDatabasePrefix starts the bucket prefix of every database store.
// The node store's prefix, localengine.ObjstoreLSMPrefix, never starts with it.
const objstoreDatabasePrefix = "db-"

// objstoreInstanceBytes is the length of an instance id before hex encoding.
const objstoreInstanceBytes = 16

// errObjstoreDataDirRequired is the cause of the ObjstoreInstanceError for
// a store named without a data directory.
var errObjstoreDataDirRequired = errors.New("the database has no data directory")

// errObjstoreInstanceMalformed is the cause of the ObjstoreInstanceError
// for an instance marker that does not hold one hex instance id.
var errObjstoreInstanceMalformed = errors.New("the instance marker does not hold a 32-character lowercase hex instance id")

// errObjstoreInstanceMissing is the cause of the ObjstoreInstanceError for
// a store whose local Pebble state exists without its instance marker.
var errObjstoreInstanceMissing = errors.New("the instance marker is missing but the store's local state exists")

// ObjstoreInstanceError reports a database objstore store whose instance
// marker cannot be read or written, or does not name a valid instance. The
// open fails closed: the store's bucket prefix is unknown, so no object is
// read or written.
type ObjstoreInstanceError struct {
	// Path is the instance marker's path.
	Path string
	// Err is the cause.
	Err error
}

// Error returns a human-readable description of the refusal.
func (e *ObjstoreInstanceError) Error() string {
	return fmt.Sprintf("lifecycle: objstore database store instance marker %s: %v", e.Path, e.Err)
}

// Unwrap returns the cause.
func (e *ObjstoreInstanceError) Unwrap() error { return e.Err }

// DatabaseObjstoreOpener opens and reclaims the store of a database created
// with backend objstore (storage-engines, object-storage-provider). Each
// store is the Pebble engine over the node's configured go-objstore backend,
// as the node's own objstore store is, under a bucket prefix of its own:
// "db-<instance>", the instance read from <DataDir>/QRDB-OBJSTORE-INSTANCE.
// Its WAL and MANIFEST stay in <DataDir>/objstore-lsm and its object cache
// in <DataDir>/objstore-lsm-cache. When the node barrier is on, objects and
// local files are sealed by it; a sealed barrier fails the open closed.
//
// No tenant id, database name or key is part of any object name.
type DatabaseObjstoreOpener struct {
	nodeDataDir string
	storageCfg  qrdbconfig.StorageConfig
	enc         func() *atrest.Encryptor
}

var _ database.ObjstoreOpener = (*DatabaseObjstoreOpener)(nil)

// NewDatabaseObjstoreOpener returns the opener of the node whose data
// directory is nodeDataDir (the local provider's bucket defaults under it,
// as for the node store) and whose storage section is storageCfg. enc
// resolves the node's at-rest encryptor at each open, not here: a database
// Manager is built before the node's store. A nil enc, or one returning nil,
// means the barrier is off.
func NewDatabaseObjstoreOpener(nodeDataDir string, storageCfg qrdbconfig.StorageConfig, enc func() *atrest.Encryptor) *DatabaseObjstoreOpener {
	return &DatabaseObjstoreOpener{nodeDataDir: nodeDataDir, storageCfg: storageCfg, enc: enc}
}

// Open opens the store of s, creating its instance on the first open.
func (o *DatabaseObjstoreOpener) Open(s database.ObjstoreStore) (storage.Storage, error) {
	enc := o.encryptor()
	// Fail closed before the instance marker or any directory is created.
	if enc.Enabled() && enc.Barrier().IsSealed() {
		return nil, &localengine.ObjstoreBarrierSealedError{}
	}
	instance, err := ensureObjstoreInstance(s.DataDir)
	if err != nil {
		return nil, err
	}
	return localengine.OpenObjstoreLSM(localengine.ObjstoreLSMLayout{
		Prefix:      objstoreDatabasePrefix + instance,
		LocalDir:    s.DataDir,
		ProviderDir: o.nodeDataDir,
	}, enc, o.storageCfg)
}

// Destroy deletes every bucket object of the store of s, then its local
// state (the Pebble directory and the object cache), then its instance
// marker, in that order so an interrupted Destroy is resumed by the next.
// The store must be closed. A store with no marker and no local state is
// already destroyed; one with local state but no marker has no known
// prefix, so only its local state is removed. A provider error is returned
// with the local state kept for the retry.
func (o *DatabaseObjstoreOpener) Destroy(ctx context.Context, s database.ObjstoreStore) error {
	if s.DataDir == "" {
		return &ObjstoreInstanceError{Err: errObjstoreDataDirRequired}
	}
	marker := filepath.Join(s.DataDir, objstoreInstanceFile)
	instance, err := readObjstoreInstance(marker)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return removeObjstoreLocalState(s.DataDir)
	case err != nil:
		return err
	}
	store, err := localengine.OpenObjstoreStore(o.storageCfg, o.nodeDataDir)
	if err != nil {
		return err
	}
	if _, err := objstore.DeletePrefix(ctx, store, objstoreDatabasePrefix+instance); err != nil {
		return err
	}
	if err := removeObjstoreLocalState(s.DataDir); err != nil {
		return err
	}
	if err := os.Remove(marker); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// encryptor resolves the node encryptor; nil means the barrier is off.
func (o *DatabaseObjstoreOpener) encryptor() *atrest.Encryptor {
	if o.enc == nil {
		return nil
	}
	return o.enc()
}

// ensureObjstoreInstance returns the instance id recorded in dataDir,
// generating and recording a fresh one when there is no marker and no local
// store state. A store whose local directory was lost therefore opens empty
// under a new prefix; its old objects stay in the bucket (plan #1862 Q5 a).
func ensureObjstoreInstance(dataDir string) (string, error) {
	if dataDir == "" {
		return "", &ObjstoreInstanceError{Err: errObjstoreDataDirRequired}
	}
	marker := filepath.Join(dataDir, objstoreInstanceFile)
	instance, err := readObjstoreInstance(marker)
	if err == nil {
		return instance, nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return "", err
	}
	// Local Pebble state without a marker names objects under an unknown
	// prefix: a fresh prefix would not find them, so refuse.
	if _, statErr := os.Stat(filepath.Join(dataDir, localengine.ObjstoreLSMDir)); statErr == nil {
		return "", &ObjstoreInstanceError{Path: marker, Err: errObjstoreInstanceMissing}
	} else if !errors.Is(statErr, fs.ErrNotExist) {
		return "", &ObjstoreInstanceError{Path: marker, Err: statErr}
	}
	raw := make([]byte, objstoreInstanceBytes)
	if _, err := rand.Read(raw); err != nil {
		return "", &ObjstoreInstanceError{Path: marker, Err: err}
	}
	instance = hex.EncodeToString(raw)
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return "", &ObjstoreInstanceError{Path: marker, Err: err}
	}
	if err := securefile.WriteFileAtomic(marker, []byte(instance), 0o600); err != nil {
		return "", &ObjstoreInstanceError{Path: marker, Err: err}
	}
	return instance, nil
}

// readObjstoreInstance reads and validates the instance marker. A missing
// marker returns an error matching fs.ErrNotExist; any other failure an
// *ObjstoreInstanceError.
func readObjstoreInstance(marker string) (string, error) {
	raw, err := os.ReadFile(marker)
	if errors.Is(err, fs.ErrNotExist) {
		return "", err
	}
	if err != nil {
		return "", &ObjstoreInstanceError{Path: marker, Err: err}
	}
	instance := string(raw)
	if !validObjstoreInstance(instance) {
		return "", &ObjstoreInstanceError{Path: marker, Err: errObjstoreInstanceMalformed}
	}
	return instance, nil
}

// validObjstoreInstance reports whether s is a hex-encoded instance id.
func validObjstoreInstance(s string) bool {
	if len(s) != 2*objstoreInstanceBytes {
		return false
	}
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// removeObjstoreLocalState removes the store's local Pebble directory and
// its object cache under dataDir. Missing directories are success.
func removeObjstoreLocalState(dataDir string) error {
	for _, dir := range []string{localengine.ObjstoreLSMDir, localengine.ObjstoreLSMCacheDir} {
		if err := os.RemoveAll(filepath.Join(dataDir, dir)); err != nil {
			return err
		}
	}
	return nil
}
