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
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// keyWatchingDistributor is the capture distributor, remembering the domain
// key buffer each distribution was handed.
type keyWatchingDistributor struct {
	*captureDistributor
	handed []*secure.Buffer
}

func (k *keyWatchingDistributor) Distribute(ctx context.Context, secret *secure.Buffer, roster *HolderRoster, digest []byte) (int, error) {
	if secret.Size() != unsealKeySize {
		k.handed = append(k.handed, nil)
	} else {
		k.handed = append(k.handed, secret)
	}
	return k.captureDistributor.Distribute(ctx, secret, roster, digest)
}

// TestRedistribute_DomainKeyLivesInProtectedMemory: the domain key a
// distribution splits is generated into protected memory, handed to the
// distributor as that buffer -- never as an ordinary slice -- and destroyed
// as soon as the distribution returns, so neither side keeps a copy.
func TestRedistribute_DomainKeyLivesInProtectedMemory(t *testing.T) {
	ctx := context.Background()
	f := newHolderFixture(t, 2, 3)
	watch := &keyWatchingDistributor{captureDistributor: f.dist}
	f.b.SetCeremonyDistributor(watch)

	if _, err := f.b.StartRekey(ctx, DomainUnseal, RekeyParams{Threshold: 2}); err != nil {
		t.Fatal(err)
	}
	if o := f.quorum(DomainUnseal, OpRekey, "h1", "h2"); !o.Complete {
		t.Fatalf("rekey incomplete: %+v", o)
	}
	if len(watch.handed) != 1 || watch.handed[0] == nil {
		t.Fatalf("the distributor was not handed a %d-byte protected key: %v", unsealKeySize, watch.handed)
	}
	if size := watch.handed[0].Size(); size != 0 {
		t.Fatalf("the domain key buffer outlived the distribution (size %d)", size)
	}
	// The redistributed shares still open the blob: seal and unseal.
	f.sealWith("h2", "h3")
	if o := f.quorum(DomainUnseal, OpUnseal, "h1", "h3"); !o.Complete || f.b.IsSealed() {
		t.Fatalf("unseal with the new shares: %+v", o)
	}
}
