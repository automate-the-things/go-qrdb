// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package objstore

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	objcommon "github.com/jeremyhahn/go-objstore/pkg/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// Providers the check tests register once per process: the registry has no
// removal, so every test shares them.
const (
	checkReadsBoth = "check-test-reads-both"
	checkReadsNone = "check-test-reads-none"
)

var (
	checkRegisterOnce sync.Once
	checkCalls        int
	checkCallsMu      sync.Mutex
)

// checkProviders registers the two check-test providers and returns a func
// reporting how many times either creator ran.
func checkProviders(t *testing.T) func() int {
	t.Helper()
	checkRegisterOnce.Do(func() {
		var calls int
		creator := memoryCreator(&calls)
		wrapped := func(settings map[string]string, creds objcommon.Credentials) (objcommon.Storage, error) {
			checkCallsMu.Lock()
			checkCalls++
			checkCallsMu.Unlock()
			return creator(settings, creds)
		}
		require.NoError(t, RegisterProvider(checkReadsBoth, ProviderCredentials{Key: true, Secret: true}, wrapped))
		require.NoError(t, RegisterProvider(checkReadsNone, ProviderCredentials{}, wrapped))
	})
	return func() int {
		checkCallsMu.Lock()
		defer checkCallsMu.Unlock()
		return checkCalls
	}
}

// refusalCase is one configuration and the refusal every opener gives it.
type refusalCase struct {
	name     string
	provider string
	settings map[string]string
	files    CredentialFiles
	// want reports whether err is the expected refusal.
	want func(err error) bool
	// names is text the message must carry.
	names string
}

func isType[T error](err error) bool {
	var target T
	return errors.As(err, &target)
}

func refusalCases(t *testing.T) []refusalCase {
	t.Helper()
	dir := t.TempDir()
	key := filepath.Join(dir, "key")
	secret := filepath.Join(dir, "secret")
	cases := []refusalCase{
		{name: "empty provider", provider: "", want: func(err error) bool { return errors.Is(err, storage.ErrInvalidPath) }},
		{name: "glacier", provider: "glacier", want: isType[*ArchiveTierUnsupportedError], names: "glacier"},
		{name: "azurearchive", provider: "azurearchive", want: isType[*ArchiveTierUnsupportedError], names: "azurearchive"},
		{name: "secret in settings", provider: "local", settings: map[string]string{"secret_key": fakeSecret}, want: isType[*CredentialSettingError], names: "secret_key"},
		{name: "unknown provider", provider: "check-test-nosuch", want: isType[*UnsupportedProviderError], names: "check-test-nosuch"},
		{name: "key on azure", provider: "azure", files: CredentialFiles{KeyFile: key, SecretFile: secret}, want: func(err error) bool {
			// azure is compiled in only under its build tag: either refusal
			// is the preflight's, never a file read.
			return isType[*CredentialIgnoredError](err) || isType[*UnsupportedProviderError](err)
		}, names: "azure"},
		{name: "key without secret", provider: checkReadsBoth, files: CredentialFiles{KeyFile: key}, want: func(err error) bool { return errors.Is(err, ErrCredentialKeyWithoutSecret) }},
		{name: "key on registered reads none", provider: checkReadsNone, files: CredentialFiles{KeyFile: key}, want: isType[*CredentialIgnoredError], names: key},
		{name: "secret on registered reads none", provider: checkReadsNone, files: CredentialFiles{SecretFile: secret}, want: isType[*CredentialIgnoredError], names: secret},
	}
	if !isCompiledIn("s3") {
		cases = append(cases, refusalCase{name: "s3 not compiled in", provider: "s3", want: isType[*UnsupportedProviderError], names: "s3"})
	}
	for _, p := range []string{"local", "memory", "gcs"} {
		if !isCompiledIn(p) {
			continue
		}
		cases = append(cases,
			refusalCase{name: "key on " + p, provider: p, files: CredentialFiles{KeyFile: key}, want: isType[*CredentialIgnoredError], names: p},
			refusalCase{name: "secret on " + p, provider: p, files: CredentialFiles{SecretFile: secret}, want: isType[*CredentialIgnoredError], names: p},
		)
	}
	return cases
}

func isCompiledIn(provider string) bool {
	_, ok := resolveProvider(provider)
	return ok
}

func TestCheckProvider_Refusals(t *testing.T) {
	calls := checkProviders(t)
	before := calls()
	for _, tc := range refusalCases(t) {
		err := CheckProvider(tc.provider, tc.settings, WithCredentialFiles(tc.files))
		require.Error(t, err, tc.name)
		assert.True(t, tc.want(err), "%s: unexpected refusal %T %v", tc.name, err, err)
		assert.Contains(t, err.Error(), tc.names, tc.name)
		assert.NotContains(t, err.Error(), fakeSecret, tc.name)
	}
	assert.Equal(t, before, calls(), "CheckProvider ran a creator")
}

func TestCheckProvider_SameAnswerAsOpen(t *testing.T) {
	calls := checkProviders(t)
	before := calls()
	for _, tc := range refusalCases(t) {
		opt := WithCredentialFiles(tc.files)
		checkErr := CheckProvider(tc.provider, tc.settings, opt)
		_, newErr := New(tc.provider, tc.settings, opt)
		_, openErr := OpenStore(tc.provider, tc.settings, opt)
		for opener, err := range map[string]error{"CheckProvider": checkErr, "New": newErr, "OpenStore": openErr} {
			require.Error(t, err, "%s via %s", tc.name, opener)
			assert.True(t, tc.want(err), "%s via %s: %T %v", tc.name, opener, err, err)
		}
		assert.Equal(t, checkErr.Error(), newErr.Error(), tc.name)
		assert.Equal(t, checkErr.Error(), openErr.Error(), tc.name)
	}
	assert.Equal(t, before, calls(), "a refused configuration reached a creator")
}

func TestCheckProvider_RefusalOrder(t *testing.T) {
	checkProviders(t)
	key := filepath.Join(t.TempDir(), "key")
	secretSettings := map[string]string{"secret_key": fakeSecret}

	err := CheckProvider("glacier", secretSettings)
	assert.True(t, isType[*ArchiveTierUnsupportedError](err), "archive with inline credential: %v", err)

	err = CheckProvider("check-test-nosuch", secretSettings)
	assert.True(t, isType[*CredentialSettingError](err), "unknown with inline credential: %v", err)

	err = CheckProvider(checkReadsNone, nil, WithCredentialFiles(CredentialFiles{KeyFile: key}))
	assert.True(t, isType[*CredentialIgnoredError](err), "key alone on a no-key provider: %v", err)
	assert.False(t, errors.Is(err, ErrCredentialKeyWithoutSecret), "key alone on a no-key provider: %v", err)

	err = CheckProvider("", secretSettings)
	assert.ErrorIs(t, err, storage.ErrInvalidPath)
}

func TestCheckProvider_ReadsNoFile(t *testing.T) {
	calls := checkProviders(t)
	before := calls()
	dir := t.TempDir()
	files := CredentialFiles{KeyFile: filepath.Join(dir, "absent-key"), SecretFile: filepath.Join(dir, "absent-secret")}
	require.NoError(t, CheckProvider(checkReadsBoth, map[string]string{}, WithCredentialFiles(files)))
	assert.Equal(t, before, calls(), "CheckProvider ran a creator")

	// The open does read them, and refuses the missing file.
	_, err := New(checkReadsBoth, map[string]string{}, WithCredentialFiles(files))
	assert.True(t, isType[*CredentialFileError](err), "New on missing files: %v", err)

	// A FIFO at each credential path: opening one for read blocks until a
	// writer comes, so a check that opened it would never return.
	t.Run("fifo does not block", func(t *testing.T) {
		fifoDir := t.TempDir()
		fifos := CredentialFiles{KeyFile: filepath.Join(fifoDir, "fifo-key"), SecretFile: filepath.Join(fifoDir, "fifo-secret")}
		makeFIFO(t, fifos.KeyFile)
		makeFIFO(t, fifos.SecretFile)

		done := make(chan error, 1)
		go func() {
			done <- CheckProvider(checkReadsBoth, map[string]string{}, WithCredentialFiles(fifos))
		}()
		timer := time.NewTimer(5 * time.Second)
		defer timer.Stop()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-timer.C:
			t.Fatal("CheckProvider blocked on a FIFO credential path: it opened the file")
		}
		assert.Equal(t, before, calls(), "CheckProvider ran a creator")
	})
}

func TestCheckProvider_RegisteredProvider(t *testing.T) {
	checkProviders(t)
	require.NoError(t, CheckProvider(checkReadsBoth, nil, WithCredentialFiles(fakeFiles(t))))
	require.NoError(t, CheckProvider(checkReadsNone, nil))

	err := CheckProvider(checkReadsNone, nil, WithCredentialFiles(fakeFiles(t)))
	var ignored *CredentialIgnoredError
	require.ErrorAs(t, err, &ignored)
	assert.Equal(t, checkReadsNone, ignored.Provider)
	assert.Equal(t, CredentialKey, ignored.Credential)
}

func TestCheckProvider_CompiledInDefaults(t *testing.T) {
	for _, p := range []string{"local", "memory"} {
		if !isCompiledIn(p) {
			continue
		}
		assert.NoError(t, CheckProvider(p, map[string]string{}), p)
	}
}

func TestNew_ArchiveTierRefused(t *testing.T) {
	for _, provider := range []string{"glacier", "azurearchive"} {
		_, err := New(provider, map[string]string{})
		var archive *ArchiveTierUnsupportedError
		require.ErrorAs(t, err, &archive, provider)
		assert.Equal(t, provider, archive.Provider)
	}
}
