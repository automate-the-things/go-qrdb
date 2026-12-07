package tenanttest

import (
	"bufio"
	"bytes"
	"os/exec"
	"strings"
	"testing"
)

// thisPackage is the import path of tenanttest, which ships a binder that
// binds no admin and must never reach a production binary.
const thisPackage = "github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"

// productionBinaries are the binaries the project ships.
var productionBinaries = []string{
	"github.com/jeremyhahn/go-qrdb/cmd/qrdbd",
	"github.com/jeremyhahn/go-qrdb/cmd/qrdb",
}

// productionTagSets are the Makefile's tag sets: REQUIRED_TAGS alone (every
// WITH_* flag off) and every feature and cloud tag on. qrdbd_webui is left
// out: it embeds webui_dist, which only a web UI build produces.
var productionTagSets = []string{
	"codec_json,raft",
	"codec_json,raft,qrdb_ts,qrdb_vector,qrdb_vlog,qrdb_sql,qrdb_mysql,qrdb_pgsql,qrdb_etcd,qrdb_fts,gpu,qrdb_embedded,awss3,gcpstorage,azureblob,glacier,azurearchive",
}

func TestTenanttest_NotInAProductionBinary(t *testing.T) {
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Fatalf("the go tool is needed to list the production binaries' dependencies: %v", err)
	}
	for _, tags := range productionTagSets {
		args := append([]string{"list", "-deps", "-tags", tags, "-f", "{{.ImportPath}}"}, productionBinaries...)
		cmd := exec.Command(goBin, args...)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		if err != nil {
			t.Fatalf("go list -deps -tags %s: %v\n%s", tags, err, stderr.String())
		}
		var listed int
		sc := bufio.NewScanner(bytes.NewReader(out))
		for sc.Scan() {
			listed++
			if strings.TrimSpace(sc.Text()) == thisPackage {
				t.Errorf("a production binary (%s) depends on %s with tags %s; import it from tests and test helpers only",
					strings.Join(productionBinaries, ", "), thisPackage, tags)
			}
		}
		if listed == 0 {
			t.Fatalf("go list -deps -tags %s listed no packages", tags)
		}
	}
}
