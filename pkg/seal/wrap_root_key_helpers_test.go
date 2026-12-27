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

package seal

// wrapRootKey wraps rootKey under key for domain, binding the given roster, and
// returns the serialized blob with the roster digest. It builds the AEAD from
// key and defers to wrapRootKeyWith, the form production uses once the key is
// held in protected memory. Neither key slice is wiped; the caller owns both.
func (b *StorageBarrier) wrapRootKey(domain QuorumDomain, key, rootKey []byte, roster *HolderRoster) ([]byte, []byte, error) {
	if roster == nil || roster.Domain != domain {
		return nil, nil, &InvalidRosterError{Reason: "roster belongs to another domain"}
	}
	aead, err := b.unsealKeyAEAD(key)
	if err != nil {
		return nil, nil, err
	}
	return b.wrapRootKeyWith(domain, aead, rootKey, roster)
}
