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

import (
	"bytes"
	"testing"

	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
)

// TestAEADIdentifier_MatchesEpochBarrier holds the identifier an algorithm
// header records to the algorithm the EpochBarrier seals with: one name means
// one cipher in both, and each opens what the other sealed.
func TestAEADIdentifier_MatchesEpochBarrier(t *testing.T) {
	if got := AlgAES256GCM.String(); got != algparams.AES256GCM {
		t.Errorf("the barrier calls its AES-256-GCM %q, an algorithm header %q", got, algparams.AES256GCM)
	}

	key := bytes.Repeat([]byte{7}, AlgAES256GCM.KeySize())
	barrier, err := quicraftseal.NewSoftwareAEADProvider().NewAEAD(AlgAES256GCM, key)
	if err != nil {
		t.Fatalf("barrier AEAD: %v", err)
	}
	header, err := algparams.Header{AEAD: algparams.AES256GCM}.NewAEAD(key)
	if err != nil {
		t.Fatalf("header AEAD: %v", err)
	}
	plain, aad := []byte("secret"), []byte("context")
	if got, err := header.Open(nil, nil, barrier.Seal(nil, nil, plain, aad), aad); err != nil || !bytes.Equal(got, plain) {
		t.Errorf("the header's AEAD opens the barrier's data as %q, %v", got, err)
	}
	if got, err := barrier.Open(nil, nil, header.Seal(nil, nil, plain, aad), aad); err != nil || !bytes.Equal(got, plain) {
		t.Errorf("the barrier's AEAD opens the header's data as %q, %v", got, err)
	}
}
