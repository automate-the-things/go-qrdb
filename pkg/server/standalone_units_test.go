package server

import "testing"

// A tenant registered after the boot restore began is one the restore
// creates, never an existing target tenant.
func TestStandaloneUnits_BeginBootRestoreRecordsPresentTenants(t *testing.T) {
	units := NewStandaloneUnits(nil)
	units.BeginBootRestore([]string{"acme"})
	if _, ok := units.restoring["acme"]; !ok {
		t.Fatal("a tenant present at the start was not recorded")
	}
	if _, ok := units.restoring["globex"]; ok {
		t.Fatal("an absent tenant was recorded as present")
	}
	units.EndBootRestore()
	if units.restoring != nil {
		t.Fatal("EndBootRestore kept the record")
	}
}
