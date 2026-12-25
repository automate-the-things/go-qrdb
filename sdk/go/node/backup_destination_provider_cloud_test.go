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

//go:build awss3 && gcpstorage && azureblob

package node

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
)

// TestBackupDestination_CloudProviderResolves: under the cloud tags s3, azure
// and gcs pass the node's load-time check with the credential references
// each reads, in both sections and both run modes. The check reads no file
// and opens nothing, so no network is reached; a reference the provider does
// not read is still refused.
func TestBackupDestination_CloudProviderResolves(t *testing.T) {
	dir := t.TempDir()
	key, secret := filepath.Join(dir, "absent-key"), filepath.Join(dir, "absent-secret")
	sections := map[string]qrdbconfig.ObjstoreConfig{
		"s3": {Provider: "s3", Settings: map[string]string{"bucket": "qrdb-backup", "region": "us-east-1"},
			Credentials: qrdbconfig.ObjstoreCredentialsConfig{KeyFile: key, SecretFile: secret}},
		"azure": {Provider: "azure", Settings: map[string]string{"container": "qrdb-backup", "accountName": "qrdb"},
			Credentials: qrdbconfig.ObjstoreCredentialsConfig{SecretFile: secret}},
		"gcs": {Provider: "gcs", Settings: map[string]string{"bucket": "qrdb-backup"}},
	}
	for name, section := range sections {
		t.Run(name, func(t *testing.T) {
			for _, standalone := range []bool{true, false} {
				cfg := &qrdbconfig.Config{}
				dest := section
				cfg.Backup.Destination = &dest
				cfg.Storage.Backend = string(database.BackendObjstore)
				cfg.Storage.Objstore = section
				require.NoError(t, checkNodeObjstoreConfig(cfg, standalone), "standalone=%v", standalone)
			}
		})
	}

	t.Run("gcs_refuses_a_secret_reference", func(t *testing.T) {
		cfg := &qrdbconfig.Config{}
		cfg.Backup.Destination = &qrdbconfig.ObjstoreConfig{Provider: "gcs",
			Credentials: qrdbconfig.ObjstoreCredentialsConfig{SecretFile: secret}}
		err := checkNodeObjstoreConfig(cfg, false)
		var verr *qrdbconfig.ValidationError
		require.True(t, errors.As(err, &verr), "err = %v", err)
		require.Equal(t, "backup.destination.credentials.secret_file", verr.Field)
		var ignored *objstore.CredentialIgnoredError
		require.True(t, errors.As(err, &ignored), "err = %v", err)
	})
}
