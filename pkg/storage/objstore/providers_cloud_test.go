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

//go:build awss3 && gcpstorage && azureblob

package objstore

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestProviders_CloudTags: with every cloud tag set, s3 reads key and
// secret, azure the secret only, gcs neither; none is a registration.
func TestProviders_CloudTags(t *testing.T) {
	listed := providersByName(t)
	want := map[string]ProviderCredentials{
		"s3":    {Key: true, Secret: true},
		"azure": {Secret: true},
		"gcs":   {},
	}
	for name, reads := range want {
		info, ok := listed[name]
		require.True(t, ok, "%s must be listed under the cloud tags", name)
		assert.False(t, info.Registered, name)
		assert.Equal(t, reads, info.Credentials, name)
	}
}
