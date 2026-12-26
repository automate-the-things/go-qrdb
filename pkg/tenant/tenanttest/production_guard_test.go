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

package tenanttest

import (
	"bufio"
	"bytes"
	"fmt"
	"os/exec"
	"slices"
	"strings"
	"testing"
)

// thisPackage is the import path of tenanttest, which ships a binder that
// binds no admin and must never reach a production binary.
const thisPackage = "github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"

// The binaries the project ships.
const (
	qrdbdBinary = "github.com/jeremyhahn/go-qrdb/cmd/qrdbd"
	qrdbBinary  = "github.com/jeremyhahn/go-qrdb/cmd/qrdb"
)

// productionBinaries are the binaries the project ships.
var productionBinaries = []string{qrdbdBinary, qrdbBinary}

// productionTagSets are the Makefile's tag sets: REQUIRED_TAGS alone (every
// WITH_* flag off) and every feature and cloud tag on. qrdbd_webui is left
// out: it embeds webui_dist, which only a web UI build produces.
var productionTagSets = []string{requiredTags, allFeatureTags}

const (
	requiredTags   = "codec_json,raft"
	allFeatureTags = "codec_json,raft,qrdb_ts,qrdb_vector,qrdb_vlog,qrdb_sql,qrdb_mysql,qrdb_pgsql,qrdb_etcd,qrdb_fts,gpu,qrdb_embedded,awss3,gcpstorage,azureblob,glacier,azurearchive"
)

// The go list -f templates: an import path per line, and an import path
// followed by its dependencies.
const (
	binaryDepsFormat  = "{{.ImportPath}}"
	packageDepsFormat = "{{.ImportPath}} {{join .Deps \" \"}}"
)

func TestTenanttest_NotInAProductionBinary(t *testing.T) {
	if _, err := exec.LookPath("go"); err != nil {
		t.Fatalf("the go tool is needed to list the production binaries' dependencies: %v", err)
	}
	for _, tags := range productionTagSets {
		out, err := listBinaryDeps(tags)
		if err != nil {
			t.Fatalf("go list -deps -tags %s: %v", tags, err)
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

// listBinaryDeps runs `go list -deps` over both production binaries with one
// of productionTagSets and returns its standard output; a failure carries
// the go tool's standard error. Any other tag set is refused unrun, so each
// command line is built from constants only.
func listBinaryDeps(tags string) ([]byte, error) {
	var cmd *exec.Cmd
	switch tags {
	case requiredTags:
		cmd = exec.Command("go", "list", "-deps", "-tags", requiredTags, "-f", binaryDepsFormat, qrdbdBinary, qrdbBinary)
	case allFeatureTags:
		cmd = exec.Command("go", "list", "-deps", "-tags", allFeatureTags, "-f", binaryDepsFormat, qrdbdBinary, qrdbBinary)
	default:
		return nil, fmt.Errorf("tag set %q is not one of productionTagSets", tags)
	}
	return runGoList(cmd)
}

// listModuleDeps runs `go list ./...` in one of guardedModules with one of
// productionTagSets, printing each package's import path and its
// dependencies, and returns its standard output; a failure carries the go
// tool's standard error. Any other module or tag set is refused unrun, so
// each command line is built from constants only.
func listModuleDeps(dir, tags string) ([]byte, error) {
	if !slices.Contains(guardedModules, dir) {
		return nil, fmt.Errorf("module %q is not one of guardedModules", dir)
	}
	var cmd *exec.Cmd
	switch tags {
	case requiredTags:
		cmd = exec.Command("go", "list", "-tags", requiredTags, "-f", packageDepsFormat, "./...")
	case allFeatureTags:
		cmd = exec.Command("go", "list", "-tags", allFeatureTags, "-f", packageDepsFormat, "./...")
	default:
		return nil, fmt.Errorf("tag set %q is not one of productionTagSets", tags)
	}
	cmd.Dir = dir
	return runGoList(cmd)
}

// runGoList runs cmd and returns its standard output, or an error that ends
// with the command's standard error.
func runGoList(cmd *exec.Cmd) ([]byte, error) {
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("%w\n%s", err, stderr.String())
	}
	return out, nil
}

// guardedModules are the module roots, relative to this package, whose
// packages a Go composer can import: go-qrdb itself and its Go SDK.
var guardedModules = []string{"../../..", "../../../sdk/go"}

// TestTenanttest_NoProductionPackageDependsOnIt widens the binaries check to
// every importable package: a library consumer of go-qrdb or its SDK (a Go
// composer) never builds cmd/qrdbd, so a production package that pulled
// tenanttest in would ship its no-op binder to them unseen. Only another
// test helper package (one whose name ends in "test") may depend on it.
func TestTenanttest_NoProductionPackageDependsOnIt(t *testing.T) {
	if _, err := exec.LookPath("go"); err != nil {
		t.Fatalf("the go tool is needed to list the packages' dependencies: %v", err)
	}
	for _, dir := range guardedModules {
		for _, tags := range productionTagSets {
			out, err := listModuleDeps(dir, tags)
			if err != nil {
				t.Fatalf("go list -tags %s ./... in %s: %v", tags, dir, err)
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
// directly or not, on tenanttest, with the number of packages listed.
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
// servicetest, grpctest). Such a package is itself kept out of production
// by its own guard and the coverage exclusions.
func isTestHelper(pkg string) bool {
	return strings.HasSuffix(pkg[strings.LastIndex(pkg, "/")+1:], "test")
}

func TestProductionDependents_FlagsAProductionImport(t *testing.T) {
	listing := []byte(strings.Join([]string{
		"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest github.com/jeremyhahn/go-qrdb/pkg/tenant " + thisPackage,
		"github.com/jeremyhahn/go-qrdb/pkg/service github.com/jeremyhahn/go-qrdb/pkg/tenant " + thisPackage,
		"github.com/jeremyhahn/go-qrdb/sdk/go github.com/jeremyhahn/go-qrdb/pkg/tenant",
	}, "\n"))
	offenders, listed := productionDependents(listing)
	if listed != 3 {
		t.Errorf("listed = %d, want 3", listed)
	}
	if len(offenders) != 1 || offenders[0] != "github.com/jeremyhahn/go-qrdb/pkg/service" {
		t.Errorf("offenders = %v, want only pkg/service", offenders)
	}
}
