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
	"sort"

	objfactory "github.com/jeremyhahn/go-objstore/pkg/factory"
)

// ProviderInfo describes one provider this binary opens: its name, the
// credential references it reads, and whether it was added through
// RegisterProvider (true) or is a go-objstore backend compiled into the
// binary (false). It carries no setting, path or credential.
type ProviderInfo struct {
	Name        string
	Credentials ProviderCredentials
	Registered  bool
}

// Providers lists, sorted by name, every provider CheckProvider resolves in
// this binary: the go-objstore storage backends its build tags compiled in,
// and every provider RegisterProvider added. An archive tier is never listed:
// it is refused at check and at open. It is safe for concurrent use with
// RegisterProvider.
func Providers() []ProviderInfo {
	byName := make(map[string]ProviderInfo)
	// go-objstore's factory map is written only by its package init, so
	// reading it here races nothing.
	for _, name := range objfactory.ListStorageBackends() {
		if _, archive := archiveProviders[name]; archive {
			continue
		}
		reads := providerCredentials[name]
		byName[name] = ProviderInfo{
			Name:        name,
			Credentials: ProviderCredentials{Key: reads.key, Secret: reads.secret},
		}
	}
	registeredProviders.Range(func(key, value any) bool {
		name, ok := key.(string)
		if !ok {
			return true
		}
		registered, ok := value.(registeredProvider)
		if !ok {
			return true
		}
		// resolveProvider looks a registered name up first, so the
		// registration is what CheckProvider resolves under it.
		byName[name] = ProviderInfo{
			Name:        name,
			Credentials: ProviderCredentials{Key: registered.reads.key, Secret: registered.reads.secret},
			Registered:  true,
		}
		return true
	})
	out := make([]ProviderInfo, 0, len(byName))
	for _, info := range byName {
		out = append(out, info)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}
