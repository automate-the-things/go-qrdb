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

package trustanchor

import "context"

// Observe returns r with onChange called after every Add or Remove that
// succeeds. A composer uses it to invalidate a trust pool's cached widening
// the moment a tenant's anchors change on this node, whatever Registry
// implementation it was given. (Other nodes see the change through the
// replicated store when their own cache lapses; the issuer-tenant binding
// reads anchors fresh on every authentication, so a withdrawn anchor stops
// vouching everywhere at once.)
func Observe(r Registry, onChange func()) Registry {
	if r == nil || onChange == nil {
		return r
	}
	return &observed{Registry: r, onChange: onChange}
}

type observed struct {
	Registry
	onChange func()
}

func (o *observed) Add(ctx context.Context, tenantID string, bundlePEM []byte) ([]Anchor, error) {
	out, err := o.Registry.Add(ctx, tenantID, bundlePEM)
	if err == nil {
		o.onChange()
	}
	return out, err
}

func (o *observed) Remove(ctx context.Context, tenantID, fingerprint string) error {
	err := o.Registry.Remove(ctx, tenantID, fingerprint)
	if err == nil {
		o.onChange()
	}
	return err
}
