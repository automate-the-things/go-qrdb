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

package service

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/authfactors/mtls"
)

// VerifiedClientCertThumbprint returns the thumbprint of the request's
// verified client certificate, the certificate a share claim binds to: the
// leaf auth.VerifiedPeerCertificate resolves from the TLS state and the
// listener's verifier the transport bound into ctx. A certificate the
// connection presented but no one verified binds nothing and is refused as
// *ClientCertRequiredError, as no certificate at all is. A trust-state
// failure while verifying is returned as it is, so the caller retries.
func VerifiedClientCertThumbprint(ctx context.Context) (string, error) {
	leaf, err := auth.VerifiedPeerCertificate(ctx)
	if err != nil {
		if errors.As(err, new(*auth.TrustStateUnavailableError)) {
			return "", err
		}
		return "", &ClientCertRequiredError{}
	}
	return mtls.Thumbprint(leaf.Raw), nil
}
