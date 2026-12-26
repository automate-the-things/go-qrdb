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

package ceremony

import (
	"context"
	"crypto/x509"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/pin/pintest"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// issueCountingCA counts every certificate the ceremony asks it for.
type issueCountingCA struct {
	CeremonyCA
	issued atomic.Int32
}

func (c *issueCountingCA) SignCSR(ctx context.Context, csrPEM []byte, opts *SignCSROptions) (*x509.Certificate, error) {
	c.issued.Add(1)
	return c.CeremonyCA.SignCSR(ctx, csrPEM, opts)
}

func (c *issueCountingCA) IssueCertificate(ctx context.Context, req *IssueCertRequest) (*IssuedCert, error) {
	c.issued.Add(1)
	return c.CeremonyCA.IssueCertificate(ctx, req)
}

// TestInitialize_EmptyOrDestroyedPINRefusedBeforeAnything pins that both PINs
// must open and hold at least one byte before Initialize issues any
// certificate or provisions either PIN: an empty or destroyed Secret is
// refused as an invalid PIN with no certificate issued and no SO PIN
// persisted, and the same service then initializes with valid PINs.
func TestInitialize_EmptyOrDestroyedPINRefusedBeforeAnything(t *testing.T) {
	ctx := context.Background()
	destroyed := func(t *testing.T) *secure.Secret {
		p := pintest.Seal(t, "user-pin-1234")
		p.Destroy()
		return p
	}
	cases := map[string]struct {
		set  func(t *testing.T, o *InitializeOptions)
		want error
	}{
		"empty user PIN":     {func(_ *testing.T, o *InitializeOptions) { o.UserPin = secure.NewEmptySecret() }, ErrInvalidUserPIN},
		"empty SO PIN":       {func(_ *testing.T, o *InitializeOptions) { o.SOPin = secure.NewEmptySecret() }, ErrInvalidSOPIN},
		"destroyed user PIN": {func(t *testing.T, o *InitializeOptions) { o.UserPin = destroyed(t) }, ErrInvalidUserPIN},
		"destroyed SO PIN":   {func(t *testing.T, o *InitializeOptions) { o.SOPin = destroyed(t) }, ErrInvalidSOPIN},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			svc, err := NewCeremonyService(&CeremonyConfig{DataDir: t.TempDir()}, noneStrategyBarrier(t), testLogger())
			require.NoError(t, err)
			pins := pintest.NewBackend(t)
			svc.SetPINBackend(pins)
			svc.SetTrustDomain(testTrustDomain)
			ca := &issueCountingCA{CeremonyCA: testCA(t)}

			opts := initOpts(t, 0)
			tc.set(t, opts)
			res, err := svc.Initialize(ctx, ca, opts)
			assert.ErrorIs(t, err, tc.want)
			assert.Nil(t, res)
			assert.Zero(t, ca.issued.Load(), "a refused init issued a certificate")
			assert.False(t, pins.SOPINSet(), "a refused init persisted the SO PIN")
			assert.False(t, pins.UserPINSet(), "a refused init persisted the user PIN")
			assert.Equal(t, StateAwaitingInit, svc.State())

			_, err = svc.Initialize(ctx, ca, initOpts(t, 0))
			require.NoError(t, err, "the refusal left the ceremony unable to initialize")
		})
	}
}
