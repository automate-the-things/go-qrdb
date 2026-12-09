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

package servicetest_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

func TestNewRealRegistration_OpenRegistersAndTheRestAreClosed(t *testing.T) {
	reg := servicetest.NewRealRegistration(t, tenant.RegistrationModeInviteOnly)
	ctx := context.Background()

	res, err := reg.Service.Register(ctx, &service.RegistrationRequest{
		TenantID: servicetest.RegistrationOpenTenant, Username: "alice", CSRPEM: []byte(servicetest.RegistrationCSR(t)),
	})
	if err != nil {
		t.Fatalf("Register on the open tenant: %v", err)
	}
	if res.Pending || res.Certificate == nil || len(res.Certificate.CertPEM) == 0 {
		t.Fatalf("Register = %+v, want an active account with a certificate", res)
	}
	u, err := reg.Users.GetUserByUsername(tenant.WithTenantID(ctx, servicetest.RegistrationOpenTenant), servicetest.RegistrationOpenTenant, "alice")
	if err != nil || u.ID != res.UserID || !u.CanAuthenticate() {
		t.Fatalf("account = %+v, %v; want the registered, active account", u, err)
	}

	for _, tid := range []string{servicetest.RegistrationInviteOnlyTenant, servicetest.RegistrationUnknownTenant, servicetest.RegistrationSystemTenant} {
		_, err := reg.Service.Register(ctx, &service.RegistrationRequest{
			TenantID: tid, Username: "bob", CSRPEM: []byte(servicetest.RegistrationCSR(t)),
		})
		if !errors.Is(err, service.ErrRegistrationClosed) {
			t.Fatalf("Register on %q = %v, want ErrRegistrationClosed", tid, err)
		}
	}
}
