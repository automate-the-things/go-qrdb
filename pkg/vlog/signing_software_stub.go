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

//go:build !qrdb_vlog

package vlog

import "context"

// SoftwareHeadSignerProvider is the stub of the software HeadSignerProvider in
// a build without qrdb_vlog: every signer it is asked for is refused.
type SoftwareHeadSignerProvider struct{}

var _ HeadSignerProvider = (*SoftwareHeadSignerProvider)(nil)

// NewSoftwareHeadSignerProvider returns the stub provider; keys is unused.
func NewSoftwareHeadSignerProvider(keys SigningKeyReader) *SoftwareHeadSignerProvider {
	return &SoftwareHeadSignerProvider{}
}

// CreateKey refuses: head signing is not compiled in.
func (p *SoftwareHeadSignerProvider) CreateKey(ctx context.Context, req CreateKeyRequest) (CreatedKey, error) {
	return CreatedKey{}, &NotCompiledError{}
}

// HeadSigner refuses: head signing is not compiled in.
func (p *SoftwareHeadSignerProvider) HeadSigner(ctx context.Context, req HeadSignerRequest) (HeadSigner, error) {
	return nil, &NotCompiledError{}
}

// NewSoftwareHeadSigner refuses: head signing is not compiled in.
func NewSoftwareHeadSigner(name string, k SigningKey) (HeadSigner, error) {
	return nil, &NotCompiledError{}
}
