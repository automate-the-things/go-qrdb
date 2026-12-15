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
	"errors"
	"strconv"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
)

// Configuration sections CheckObjstoreConfig is run on.
const (
	// ObjstoreStorageField is the node's objstore store section.
	ObjstoreStorageField = "storage.objstore"
	// ObjstoreBackupDestinationField is the node's backup destination section.
	ObjstoreBackupDestinationField = "backup.destination"
)

// objstoreCredentialOption is the one conversion from a configuration
// section's credential references to the objstore option: the load-time
// check and both openers use it, so they see the same references.
func objstoreCredentialOption(cfg qrdbconfig.ObjstoreConfig) objstore.Option {
	return objstore.WithCredentialFiles(objstore.CredentialFiles{
		KeyFile:    cfg.Credentials.KeyFile,
		SecretFile: cfg.Credentials.SecretFile,
	})
}

// CheckObjstoreConfig runs objstore.CheckProvider on one objstore
// configuration section, field ("storage.objstore" or "backup.destination"),
// and returns a *config.ValidationError naming the offending key under field.
// An empty provider is checked as defaultProvider; an empty defaultProvider
// leaves it refused. The typed refusal stays reachable through
// ValidationError.Err, and it is the refusal the open of the same section
// gives: both run the objstore package's one preflight. A nil result does not
// say the credential files exist or the backend accepts the settings; those
// stay open-time refusals. It reads no file and opens nothing.
func CheckObjstoreConfig(field string, cfg qrdbconfig.ObjstoreConfig, defaultProvider string) error {
	provider := cfg.Provider
	if provider == "" {
		provider = defaultProvider
	}
	err := objstore.CheckProvider(provider, cfg.Settings, objstoreCredentialOption(cfg))
	if err == nil {
		return nil
	}
	var (
		archive     *objstore.ArchiveTierUnsupportedError
		unsupported *objstore.UnsupportedProviderError
		setting     *objstore.CredentialSettingError
		ignored     *objstore.CredentialIgnoredError
	)
	verr := &qrdbconfig.ValidationError{Field: field, Reason: err.Error(), Err: err}
	switch {
	case errors.Is(err, storage.ErrInvalidPath) && provider == "":
		verr.Field = field + ".provider"
		verr.Reason = "names no provider"
	case errors.As(err, &archive):
		verr.Field = field + ".provider"
		verr.Reason = "names archive tier " + strconv.Quote(provider) + ", which cannot hold a store"
	case errors.As(err, &setting):
		verr.Field = field + ".settings"
		verr.Reason = "carries a credential inline; reference it by file under " + field + ".credentials"
	case errors.As(err, &unsupported):
		verr.Field = field + ".provider"
		verr.Reason = "names provider " + strconv.Quote(provider) + ", which this binary does not open"
	case errors.As(err, &ignored):
		verr.Field = field + ".credentials.secret_file"
		if ignored.Credential == objstore.CredentialKey {
			verr.Field = field + ".credentials.key_file"
		}
		// The typed message names the provider, the credential and the
		// file; it never carries a credential value.
		verr.Reason = err.Error()
	case errors.Is(err, objstore.ErrCredentialKeyWithoutSecret):
		verr.Field = field + ".credentials.secret_file"
		verr.Reason = "is required when " + field + ".credentials.key_file is set"
	}
	return verr
}
