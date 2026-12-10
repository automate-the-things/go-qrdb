package servertest

import (
	"bufio"
	"bytes"
	"os/exec"
	"strings"
	"testing"
)

// thisPackage is the import path of servertest, which builds node
// components over throwaway barriers and temp-dir homes and must never
// reach a production binary.
const thisPackage = "github.com/jeremyhahn/go-qrdb/pkg/server/servertest"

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

func TestServertest_NotInAProductionBinary(t *testing.T) {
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

// guardedModules are the module roots, relative to this package, whose
// packages a Go composer can import: go-qrdb itself and its Go SDK.
var guardedModules = []string{"../../..", "../../../sdk/go"}

// TestServertest_NoProductionPackageDependsOnIt widens the binaries check
// to every importable package: a library consumer of go-qrdb or its SDK (a
// Go composer) never builds cmd/qrdbd, so a production package that pulled
// servertest in would ship its throwaway barriers to them unseen. Only
// another test helper package (one whose name ends in "test") may depend
// on it.
func TestServertest_NoProductionPackageDependsOnIt(t *testing.T) {
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Fatalf("the go tool is needed to list the packages' dependencies: %v", err)
	}
	for _, dir := range guardedModules {
		for _, tags := range productionTagSets {
			cmd := exec.Command(goBin, "list", "-tags", tags, "-f", "{{.ImportPath}} {{join .Deps \" \"}}", "./...")
			cmd.Dir = dir
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			out, err := cmd.Output()
			if err != nil {
				t.Fatalf("go list -tags %s ./... in %s: %v\n%s", tags, dir, err, stderr.String())
			}
			offenders, listed := productionDependents(out)
			if listed == 0 {
				t.Fatalf("go list -tags %s ./... in %s listed no packages", tags, dir)
			}
			for _, p := range offenders {
				t.Errorf("production package %s depends on %s with tags %s; import it from tests and test helpers only", p, thisPackage, tags)
			}
		}
	}
}

// productionDependents reads `go list -f '{{.ImportPath}} {{join .Deps " "}}'`
// output and returns every package that is not a test helper and depends,
// directly or not, on servertest, with the number of packages listed.
func productionDependents(listing []byte) (offenders []string, listed int) {
	sc := bufio.NewScanner(bytes.NewReader(listing))
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) == 0 {
			continue
		}
		listed++
		pkg := fields[0]
		if isTestHelper(pkg) {
			continue
		}
		for _, dep := range fields[1:] {
			if dep == thisPackage {
				offenders = append(offenders, pkg)
				break
			}
		}
	}
	return offenders, listed
}

// isTestHelper reports whether pkg is a test helper package by the
// repository's convention: its last path element ends in "test" (authtest,
// tenanttest, servertest).
func isTestHelper(pkg string) bool {
	return strings.HasSuffix(pkg[strings.LastIndex(pkg, "/")+1:], "test")
}

func TestProductionDependents_FlagsAProductionImport(t *testing.T) {
	listing := []byte(strings.Join([]string{
		"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest github.com/jeremyhahn/go-qrdb/pkg/server " + thisPackage,
		"github.com/jeremyhahn/go-qrdb/pkg/api/rest github.com/jeremyhahn/go-qrdb/pkg/server " + thisPackage,
		"github.com/jeremyhahn/go-qrdb/sdk/go github.com/jeremyhahn/go-qrdb/pkg/server",
	}, "\n"))
	offenders, listed := productionDependents(listing)
	if listed != 3 {
		t.Errorf("listed = %d, want 3", listed)
	}
	if len(offenders) != 1 || offenders[0] != "github.com/jeremyhahn/go-qrdb/pkg/api/rest" {
		t.Errorf("offenders = %v, want only pkg/api/rest", offenders)
	}
}
