package server

import (
	"strings"
	"testing"
)

func TestTenantPostureUnknownError_NamesTheTenantAndTheCause(t *testing.T) {
	for _, tc := range []struct {
		err  *TenantPostureUnknownError
		want string
	}{
		{&TenantPostureUnknownError{TenantID: "acme"}, "no catalog record names its barrier posture"},
		{&TenantPostureUnknownError{TenantID: "acme", SelfManaged: true}, "self-managed"},
	} {
		msg := tc.err.Error()
		if !strings.Contains(msg, "tenant acme") || !strings.Contains(msg, tc.want) {
			t.Fatalf("Error() = %q; want the tenant and %q", msg, tc.want)
		}
	}
}
