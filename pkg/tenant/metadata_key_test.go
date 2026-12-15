package tenant

import "testing"

// TestMetadataKey proves the exported key is the one the service stores a
// tenant's metadata record under, so a reader outside the package (the host
// role seeder's record guard) reads the same key GetTenant does.
func TestMetadataKey(t *testing.T) {
	if got, want := MetadataKey("acme"), metadataPrefix+"acme"; got != want {
		t.Fatalf("MetadataKey(acme) = %q, want %q", got, want)
	}
	if got := MetadataKey("acme"); got != "__sys:tenants/acme" {
		t.Fatalf("MetadataKey(acme) = %q, want __sys:tenants/acme", got)
	}
}
