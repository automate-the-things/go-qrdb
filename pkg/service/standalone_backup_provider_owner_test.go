package service

import (
	"bytes"
	"testing"
)

// renamingShard is a shard whose WriteKeys renames lease ownership records.
type renamingShard struct{ *memShardUnit }

func (renamingShard) RenamesLeaseOwners() bool { return true }

// TestStandaloneBackup_ShardSelectionCarriesLeaseOwners: a database
// selection of a shard that renames lease ownership records reads and
// restores the selected databases' records with them, so a restored lease
// still belongs to its database (#1777); a shard that does not rename them
// is never given them.
func TestStandaloneBackup_ShardSelectionCarriesLeaseOwners(t *testing.T) {
	src := StandaloneUnitSource{
		Unit:           BackupUnit{Databases: []string{"sales"}},
		DatabasePrefix: func(db string) [][]byte { return [][]byte{[]byte("t1/" + db + "/")} },
	}
	owner := []byte(LeaseOwnerKeyPrefix + "t1/sales/")
	other := []byte(LeaseOwnerKeyPrefix + "t1/hr/")

	src.Shard = renamingShard{&memShardUnit{}}
	got := shardPrefixes(src)
	if !hasAnyKeyPrefix(append(bytes.Clone(owner), '7'), got) {
		t.Fatalf("the selection %q leaves out the database's lease ownership records", got)
	}
	if hasAnyKeyPrefix(append(bytes.Clone(other), '7'), got) {
		t.Fatalf("the selection %q carries another database's lease ownership records", got)
	}

	src.Shard = &memShardUnit{}
	if got := shardPrefixes(src); hasAnyKeyPrefix(append(bytes.Clone(owner), '7'), got) {
		t.Fatalf("a shard that does not rename ownership records is given them: %q", got)
	}
}
