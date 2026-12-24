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
