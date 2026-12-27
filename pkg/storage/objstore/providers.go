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
