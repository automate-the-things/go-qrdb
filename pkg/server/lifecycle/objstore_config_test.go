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

package lifecycle_test

import (
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore/objstoretest"
)

// objstoreConfigCase is one refused configuration section and the key and
// typed error the refusal must carry.
type objstoreConfigCase struct {
	name   string
	cfg    qrdbconfig.ObjstoreConfig
	suffix string
	is     func(error) bool
}

func asType[T error](err error) bool {
	var target T
	return errors.As(err, &target)
}

func objstoreConfigRefusals(t *testing.T) []objstoreConfigCase {
	t.Helper()
	dir := t.TempDir()
	keyFile := filepath.Join(dir, "absent-key")
	secretFile := filepath.Join(dir, "absent-secret")
	both := objstoretest.NewProvider(t)
	return []objstoreConfigCase{
		{
			name:   "archive_tier",
			cfg:    qrdbconfig.ObjstoreConfig{Provider: "glacier"},
			suffix: ".provider",
			is:     asType[*objstore.ArchiveTierUnsupportedError],
		},
		{
			name:   "unknown_provider",
			cfg:    qrdbconfig.ObjstoreConfig{Provider: "qrdb-no-such-provider"},
			suffix: ".provider",
			is:     asType[*objstore.UnsupportedProviderError],
		},
		{
			name:   "inline_credential",
			cfg:    qrdbconfig.ObjstoreConfig{Provider: "memory", Settings: map[string]string{"secret_key": "s3cr3t-value"}},
			suffix: ".settings",
			is:     asType[*objstore.CredentialSettingError],
		},
		{
			name:   "ignored_key_file",
			cfg:    qrdbconfig.ObjstoreConfig{Provider: "memory", Credentials: qrdbconfig.ObjstoreCredentialsConfig{KeyFile: keyFile}},
			suffix: ".credentials.key_file",
			is:     asType[*objstore.CredentialIgnoredError],
		},
		{
			name:   "ignored_secret_file",
			cfg:    qrdbconfig.ObjstoreConfig{Provider: "memory", Credentials: qrdbconfig.ObjstoreCredentialsConfig{SecretFile: secretFile}},
			suffix: ".credentials.secret_file",
			is:     asType[*objstore.CredentialIgnoredError],
		},
		{
			name:   "key_without_secret",
			cfg:    qrdbconfig.ObjstoreConfig{Provider: both.Name(), Credentials: qrdbconfig.ObjstoreCredentialsConfig{KeyFile: keyFile}},
			suffix: ".credentials.secret_file",
			is:     func(err error) bool { return errors.Is(err, objstore.ErrCredentialKeyWithoutSecret) },
		},
	}
}

// TestCheckObjstoreConfig_FieldPerRefusal: each refusal lands on the key the
// design names, under either section, and errors.As reaches the typed refusal
// under ValidationError.Err. No message carries a setting value.
func TestCheckObjstoreConfig_FieldPerRefusal(t *testing.T) {
	for _, field := range []string{lifecycle.ObjstoreStorageField, lifecycle.ObjstoreBackupDestinationField} {
		for _, tc := range objstoreConfigRefusals(t) {
			t.Run(field+"/"+tc.name, func(t *testing.T) {
				err := lifecycle.CheckObjstoreConfig(field, tc.cfg, "local")
				var verr *qrdbconfig.ValidationError
				if !errors.As(err, &verr) {
					t.Fatalf("err = %v, want *config.ValidationError", err)
				}
				if want := field + tc.suffix; verr.Field != want {
					t.Fatalf("Field = %q, want %q", verr.Field, want)
				}
				if !tc.is(verr.Err) || !tc.is(err) {
					t.Fatalf("Err = %v: the typed refusal is not reachable", verr.Err)
				}
				if strings.Contains(err.Error(), "s3cr3t-value") {
					t.Fatalf("message carries a setting value: %v", err)
				}
			})
		}
	}
}

func TestCheckObjstoreConfig_Passes(t *testing.T) {
	both := objstoretest.NewProvider(t)
	dir := t.TempDir()
	for _, cfg := range []qrdbconfig.ObjstoreConfig{
		{Provider: "memory"},
		{Provider: "local", Settings: map[string]string{"path": dir}},
		// The check reads no file: references that do not exist pass.
		{Provider: both.Name(), Credentials: qrdbconfig.ObjstoreCredentialsConfig{
			KeyFile: filepath.Join(dir, "absent-key"), SecretFile: filepath.Join(dir, "absent-secret"),
		}},
	} {
		if err := lifecycle.CheckObjstoreConfig(lifecycle.ObjstoreBackupDestinationField, cfg, ""); err != nil {
			t.Fatalf("CheckObjstoreConfig(%+v) = %v, want nil", cfg, err)
		}
	}
	if len(both.Deliveries()) != 0 {
		t.Fatal("the check opened the provider")
	}
}

// TestCheckObjstoreConfig_DefaultProvider: storage.objstore without a
// provider checks as local; backup.destination without one is refused on
// backup.destination.provider.
func TestCheckObjstoreConfig_DefaultProvider(t *testing.T) {
	if err := lifecycle.CheckObjstoreConfig(lifecycle.ObjstoreStorageField, qrdbconfig.ObjstoreConfig{}, "local"); err != nil {
		t.Fatalf("storage.objstore without a provider: %v, want nil (local)", err)
	}
	// local reads no credential: the default is really checked, not skipped.
	err := lifecycle.CheckObjstoreConfig(lifecycle.ObjstoreStorageField, qrdbconfig.ObjstoreConfig{
		Credentials: qrdbconfig.ObjstoreCredentialsConfig{SecretFile: filepath.Join(t.TempDir(), "s")},
	}, "local")
	var verr *qrdbconfig.ValidationError
	if !errors.As(err, &verr) || verr.Field != "storage.objstore.credentials.secret_file" {
		t.Fatalf("err = %v, want a refusal on storage.objstore.credentials.secret_file", err)
	}

	err = lifecycle.CheckObjstoreConfig(lifecycle.ObjstoreBackupDestinationField, qrdbconfig.ObjstoreConfig{}, "")
	if !errors.As(err, &verr) || verr.Field != "backup.destination.provider" {
		t.Fatalf("err = %v, want a refusal on backup.destination.provider", err)
	}
	if !errors.Is(err, storage.ErrInvalidPath) {
		t.Fatalf("err = %v, want storage.ErrInvalidPath under it", err)
	}
}

// TestCheckObjstoreConfig_AgreesWithOpeners: a section the check refuses,
// the node store opener and OpenBackupDestination refuse with the same typed
// error; one it passes, they open.
func TestCheckObjstoreConfig_AgreesWithOpeners(t *testing.T) {
	for _, tc := range objstoreConfigRefusals(t) {
		t.Run(tc.name, func(t *testing.T) {
			checkErr := lifecycle.CheckObjstoreConfig(lifecycle.ObjstoreBackupDestinationField, tc.cfg, "")
			var verr *qrdbconfig.ValidationError
			if !errors.As(checkErr, &verr) {
				t.Fatalf("check: %v", checkErr)
			}
			want := reflect.TypeOf(verr.Err)

			engine, backupErr := lifecycle.OpenBackupDestination(tc.cfg)
			if engine != nil {
				_ = engine.Close()
			}
			if !tc.is(backupErr) || !sameRefusal(backupErr, verr.Err) {
				t.Fatalf("OpenBackupDestination = %v, want %v", backupErr, want)
			}

			dataDir := t.TempDir()
			stg, storeErr := lifecycle.NewLocalStorage(database.BackendObjstore, dataDir, nil, qrdbconfig.StorageConfig{Objstore: tc.cfg})
			if stg != nil {
				_ = stg.Close()
			}
			if !tc.is(storeErr) || !sameRefusal(storeErr, verr.Err) {
				t.Fatalf("NewLocalStorage = %v, want %v", storeErr, want)
			}
		})
	}

	t.Run("passes_and_opens", func(t *testing.T) {
		cfg := qrdbconfig.ObjstoreConfig{Provider: "local", Settings: map[string]string{"path": filepath.Join(t.TempDir(), "repo")}}
		if err := lifecycle.CheckObjstoreConfig(lifecycle.ObjstoreBackupDestinationField, cfg, ""); err != nil {
			t.Fatalf("check: %v", err)
		}
		engine, err := lifecycle.OpenBackupDestination(cfg)
		if err != nil {
			t.Fatalf("OpenBackupDestination: %v", err)
		}
		_ = engine.Close()

		// A separate bucket: the node store's layout differs from a backup
		// destination's, and one path cannot hold both.
		cfg.Settings = map[string]string{"path": filepath.Join(t.TempDir(), "bucket")}
		if err := lifecycle.CheckObjstoreConfig(lifecycle.ObjstoreStorageField, cfg, "local"); err != nil {
			t.Fatalf("check: %v", err)
		}
		stg, err := lifecycle.NewLocalStorage(database.BackendObjstore, t.TempDir(), nil, qrdbconfig.StorageConfig{Objstore: cfg})
		if err != nil {
			t.Fatalf("NewLocalStorage: %v", err)
		}
		_ = stg.Close()
	})
}

// sameRefusal reports whether got carries a refusal of the same type as
// want (or is the same sentinel).
func sameRefusal(got, want error) bool {
	if errors.Is(got, want) {
		return true
	}
	for err := got; err != nil; {
		if reflect.TypeOf(err) == reflect.TypeOf(want) {
			return true
		}
		switch u := err.(type) {
		case interface{ Unwrap() error }:
			err = u.Unwrap()
		case interface{ Unwrap() []error }:
			for _, e := range u.Unwrap() {
				if sameRefusal(e, want) {
					return true
				}
			}
			return false
		default:
			return false
		}
	}
	return false
}
