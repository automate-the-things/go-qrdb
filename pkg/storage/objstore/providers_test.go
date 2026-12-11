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
	"errors"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	objcommon "github.com/jeremyhahn/go-objstore/pkg/common"
	objfactory "github.com/jeremyhahn/go-objstore/pkg/factory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func providersByName(t *testing.T) map[string]ProviderInfo {
	t.Helper()
	out := make(map[string]ProviderInfo)
	for _, info := range Providers() {
		out[info.Name] = info
	}
	return out
}

// TestProviders_DefaultBuild pins the catalog of a build without cloud tags:
// local and memory, reading no credential; no cloud backend, no archive tier.
func TestProviders_DefaultBuild(t *testing.T) {
	listed := providersByName(t)
	for _, name := range []string{"local", "memory"} {
		info, ok := listed[name]
		require.True(t, ok, "%s must be listed", name)
		assert.False(t, info.Registered, name)
		assert.Equal(t, ProviderCredentials{}, info.Credentials, name)
	}
	for _, name := range []string{"glacier", "azurearchive"} {
		_, ok := listed[name]
		assert.False(t, ok, "archive tier %s must never be listed", name)
	}
	for _, name := range []string{"s3", "azure", "gcs"} {
		if isCompiledIn(name) {
			continue // a cloud-tagged run: TestProviders_CloudTags covers it
		}
		_, ok := listed[name]
		assert.False(t, ok, "%s is not compiled in and must not be listed", name)
	}
}

// TestProviders_ListsRegistered: a RegisterProvider name appears with the
// reads it declared and Registered true. The registry is process-wide and
// has no removal, so the test asserts containment.
func TestProviders_ListsRegistered(t *testing.T) {
	checkProviders(t)
	listed := providersByName(t)

	both, ok := listed[checkReadsBoth]
	require.True(t, ok)
	assert.True(t, both.Registered)
	assert.Equal(t, ProviderCredentials{Key: true, Secret: true}, both.Credentials)

	none, ok := listed[checkReadsNone]
	require.True(t, ok)
	assert.True(t, none.Registered)
	assert.Equal(t, ProviderCredentials{}, none.Credentials)
}

func TestProviders_SortedAndUnique(t *testing.T) {
	checkProviders(t)
	list := Providers()
	require.NotEmpty(t, list)
	assert.True(t, sort.SliceIsSorted(list, func(i, j int) bool { return list[i].Name < list[j].Name }))
	seen := make(map[string]struct{}, len(list))
	for _, info := range list {
		require.NotEmpty(t, info.Name)
		_, dup := seen[info.Name]
		assert.False(t, dup, "%s listed twice", info.Name)
		seen[info.Name] = struct{}{}
	}
}

// TestProviders_EveryListedNameResolves: the catalog and CheckProvider agree.
// Every listed name checks nil; every shipped name not listed is refused as
// unsupported or as an archive tier.
func TestProviders_EveryListedNameResolves(t *testing.T) {
	checkProviders(t)
	listed := providersByName(t)
	for name := range listed {
		assert.NoError(t, CheckProvider(name, nil), name)
	}
	for name := range shippedProviders {
		if _, ok := listed[name]; ok {
			continue
		}
		err := CheckProvider(name, nil)
		var unsupported *UnsupportedProviderError
		var archive *ArchiveTierUnsupportedError
		assert.True(t, errors.As(err, &unsupported) || errors.As(err, &archive),
			"%s: unlisted shipped name must be refused, got %v", name, err)
	}
}

// TestProviders_EveryCompiledBackendIsPinned: a go-objstore bump that adds a
// backend fails here until its providerCredentials entry is reviewed and the
// name is added to shippedProviders.
func TestProviders_EveryCompiledBackendIsPinned(t *testing.T) {
	for _, name := range objfactory.ListStorageBackends() {
		_, shipped := shippedProviders[name]
		assert.True(t, shipped, "go-objstore backend %q is not in shippedProviders", name)
	}
}

// TestProviders_ConcurrentWithRegisterProvider: listing while providers
// register is race-free (run under -race).
func TestProviders_ConcurrentWithRegisterProvider(t *testing.T) {
	var calls int
	creator := memoryCreator(&calls)
	var seq atomic.Uint64
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				name := "qrdb-providers-race-" + strconv.FormatUint(seq.Add(1), 10)
				assert.NoError(t, RegisterProvider(name, ProviderCredentials{Secret: true},
					func(settings map[string]string, creds objcommon.Credentials) (objcommon.Storage, error) {
						return creator(settings, creds)
					}))
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				assert.NotEmpty(t, Providers())
			}
		}()
	}
	wg.Wait()
	listed := providersByName(t)
	for i := uint64(1); i <= seq.Load(); i++ {
		info, ok := listed["qrdb-providers-race-"+strconv.FormatUint(i, 10)]
		require.True(t, ok)
		assert.Equal(t, ProviderCredentials{Secret: true}, info.Credentials)
	}
}
