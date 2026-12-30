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

package buildgates

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/testutil/command"
)

// #2419: the integration image compiles its dependency packages in a stage of
// their own, integration-deps, keyed on the dependency lists
// integration-deps-list writes (scripts/itdeps), so a
// tree whose dependency set is unchanged takes that stage, and the /gocache it
// fills, from the registry cache docker-build-base-cache publishes; the
// integration stage then compiles the repository's own packages alone. These
// gates hold the layout: every go vet, go test -c and go build the integration
// stage runs has a dependency list with its tags (with -test for vet and test
// builds) and a warm-up in integration-deps with its verb, flags and tags, and
// the integration stage is built FROM integration-deps.

// goWords splits a shell command into words, joining double- and single-quoted
// runs; the Dockerfile's build commands quote their -tags and -o values.
func goWords(cmd string) []string {
	var words []string
	var cur strings.Builder
	in, quote := false, rune(0)
	for _, r := range cmd {
		switch {
		case quote != 0 && r == quote:
			quote = 0
		case quote != 0:
			cur.WriteRune(r)
		case r == '"' || r == '\'':
			quote, in = r, true
		case r == ' ' || r == '\t':
			if in {
				words = append(words, cur.String())
				cur.Reset()
				in = false
			}
		default:
			cur.WriteRune(r)
			in = true
		}
	}
	if in {
		words = append(words, cur.String())
	}
	return words
}

// goBuildCommand is one go vet, go test or go build command: its verb, its
// flags other than -tags and -o, its tags and its packages.
type goBuildCommand struct {
	verb  string
	flags []string
	tags  string
	pkgs  []string
}

func (c goBuildCommand) String() string {
	return "go " + c.verb + " " + strings.Join(c.flags, " ") + ` -tags "` + c.tags + `" ` + strings.Join(c.pkgs, " ")
}

// stageGoBuilds returns the go vet, go test and go build commands of the
// named stage's own RUN instructions.
func stageGoBuilds(src, stage string) []goBuildCommand {
	var out []goBuildCommand
	for _, c := range stageRunCommands(src, stage) {
		w := goWords(c)
		if len(w) < 2 || w[0] != "go" || !slices.Contains([]string{"vet", "test", "build"}, w[1]) {
			continue
		}
		b := goBuildCommand{verb: w[1]}
		for i := 2; i < len(w); i++ {
			switch {
			case w[i] == "-tags" && i+1 < len(w):
				i++
				b.tags = strings.Join(strings.Fields(w[i]), " ")
			case w[i] == "-o" && i+1 < len(w):
				i++
			case strings.HasPrefix(w[i], "-"):
				b.flags = append(b.flags, w[i])
			default:
				b.pkgs = append(b.pkgs, w[i])
			}
		}
		out = append(out, b)
	}
	return out
}

// itdepsList is one `itdeps <set> [-test] -tags "<tags>" <pkgs>` call of the
// integration-deps-list stage: it lists the dependencies of pkgs under tags
// (their tests' too with -test) into /itdeps/<set>.
type itdepsList struct {
	set  string
	test bool
	tags string
	pkgs []string
}

func stageItdepsLists(src, stage string) []itdepsList {
	var out []itdepsList
	for _, c := range stageRunCommands(src, stage) {
		w := goWords(c)
		if len(w) < 2 || w[0] != "itdeps" {
			continue
		}
		l := itdepsList{set: w[1]}
		for i := 2; i < len(w); i++ {
			switch {
			case w[i] == "-test":
				l.test = true
			case w[i] == "-tags" && i+1 < len(w):
				i++
				l.tags = strings.Join(strings.Fields(w[i]), " ")
			case strings.HasPrefix(w[i], "-"):
			default:
				l.pkgs = append(l.pkgs, w[i])
			}
		}
		out = append(out, l)
	}
	return out
}

// stageCopiesFrom reports whether the named stage has a COPY --from=<from>.
func stageCopiesFrom(src, stage, from string) bool {
	cur := ""
	for _, ins := range dockerInstructions(src) {
		fields := strings.Fields(ins)
		switch strings.ToUpper(fields[0]) {
		case "FROM":
			args := slices.DeleteFunc(fields[1:], func(f string) bool { return strings.HasPrefix(f, "--") })
			cur = ""
			if len(args) == 3 && strings.EqualFold(args[1], "AS") {
				cur = args[2]
			}
		case "COPY":
			if cur == stage && slices.Contains(fields[1:], "--from="+from) {
				return true
			}
		}
	}
	return false
}

// stageSetsUmask reports whether a RUN of the named stage sets the umask: it
// applies to everything the RUN writes, not to /gocache alone, so the stages
// open /gocache with find instead.
func stageSetsUmask(src, stage string) bool {
	cur := ""
	for _, ins := range dockerInstructions(src) {
		fields := strings.Fields(ins)
		switch strings.ToUpper(fields[0]) {
		case "FROM":
			args := slices.DeleteFunc(fields[1:], func(f string) bool { return strings.HasPrefix(f, "--") })
			cur = ""
			if len(args) == 3 && strings.EqualFold(args[1], "AS") {
				cur = args[2]
			}
		case "RUN":
			if cur == stage && slices.ContainsFunc(goWords(ins), func(w string) bool { return strings.Trim(w, ";") == "umask" }) {
				return true
			}
		}
	}
	return false
}

func integrationDepsDefects(src string) []string {
	var defects []string
	stages := dockerStages(src)
	for _, chain := range [][2]string{
		{"integration", "integration-deps"},
		{"integration-deps", "base"},
		{"integration-deps-list", "base"},
	} {
		if _, ok := stages[chain[0]]; !ok {
			defects = append(defects, "no "+chain[0]+" stage")
			continue
		}
		if !descendsFrom(stages, chain[0], chain[1]) {
			defects = append(defects, "the "+chain[0]+" stage does not descend from "+chain[1])
		}
	}
	if !stageCopiesFrom(src, "integration-deps", "integration-deps-list") {
		defects = append(defects, "the integration-deps stage does not COPY --from=integration-deps-list")
	}
	for _, stage := range []string{"integration-deps", "integration"} {
		if stageSetsUmask(src, stage) {
			defects = append(defects, "a RUN of the "+stage+" stage sets the umask")
		}
	}
	builds := stageGoBuilds(src, "integration")
	if len(builds) == 0 {
		defects = append(defects, "the integration stage runs no go vet, go test or go build")
	}
	lists := stageItdepsLists(src, "integration-deps-list")
	warms := stageGoBuilds(src, "integration-deps")
	for _, b := range builds {
		for _, pkg := range b.pkgs {
			listed, warmed := false, false
			for _, l := range lists {
				if l.tags != b.tags || !slices.Contains(l.pkgs, pkg) || (b.verb != "build" && !l.test) {
					continue
				}
				listed = true
				for _, w := range warms {
					if w.verb == b.verb && w.tags == b.tags && slices.Equal(w.flags, b.flags) && slices.Contains(w.pkgs, "./"+l.set) {
						warmed = true
					}
				}
			}
			switch {
			case !listed:
				defects = append(defects, "integration stage `"+b.String()+"`: no itdeps call in integration-deps-list lists "+pkg+` with -tags "`+b.tags+`"`+map[bool]string{true: " and -test", false: ""}[b.verb != "build"])
			case !warmed:
				defects = append(defects, "integration stage `"+b.String()+"`: integration-deps runs no go "+b.verb+" with its flags and tags on the dependency list of "+pkg)
			}
		}
	}
	return defects
}

func TestIntegrationImageCompilesDependenciesInTheirOwnStage(t *testing.T) {
	root := repoRoot(t)
	data, err := os.ReadFile(filepath.Join(root, ciImageDockerfile))
	if err != nil {
		t.Fatalf("read %s: %v", ciImageDockerfile, err)
	}
	for _, d := range integrationDepsDefects(string(data)) {
		t.Errorf("%s: %s", ciImageDockerfile, d)
	}
	// The registry cache main publishes must hold the dependency stage, built
	// with the build arguments docker-build-it builds it with.
	it := makeOutput(t, root, "-n", "docker-build-it", "IT_IMAGE=qrdb-ci-it:test")
	cache := makeOutput(t, root, "-n", "docker-build-base-cache", "BASE_CACHE_TO=type=registry,ref=example.invalid/cache:x")
	for _, d := range baseCacheBuildDefects(it, cache) {
		t.Error(d)
	}
}

// baseCacheBuildArgs are the build arguments the dependency stages read: the
// stages' cache keys hold their values, so docker-build-base-cache must pass
// each with docker-build-it's value, or docker-build-it never hits the cache.
var baseCacheBuildArgs = []string{"GO_IMAGE", "APK_INDEX_SUM", "IT_TAGS", "IT_HARNESS_TAGS"}

// buildArgs returns the --build-arg NAME=VALUE pairs of a shell command, with
// the value's quotes removed.
func buildArgs(cmd string) map[string]string {
	args := map[string]string{}
	words := goWords(cmd)
	for i := 0; i+1 < len(words); i++ {
		if words[i] != "--build-arg" {
			continue
		}
		if name, value, ok := strings.Cut(words[i+1], "="); ok {
			args[name] = value
		}
	}
	return args
}

// baseCacheBuildDefects compares the dry-run commands of docker-build-it and
// docker-build-base-cache: the cache build targets integration-deps and passes
// every argument of baseCacheBuildArgs with docker-build-it's value, and the
// tag sets, which integration-deps-list refuses empty, are set.
func baseCacheBuildDefects(itCmd, cacheCmd string) []string {
	var defects []string
	if !strings.Contains(cacheCmd, "--target integration-deps ") {
		defects = append(defects, "docker-build-base-cache does not build --target integration-deps")
	}
	it, cache := buildArgs(itCmd), buildArgs(cacheCmd)
	for _, name := range baseCacheBuildArgs {
		want, inIt := it[name]
		got, inCache := cache[name]
		switch {
		case !inIt:
			defects = append(defects, "docker-build-it passes no --build-arg "+name)
		case !inCache:
			defects = append(defects, "docker-build-base-cache passes no --build-arg "+name)
		case got != want:
			defects = append(defects, "docker-build-base-cache passes "+name+"="+got+", docker-build-it "+name+"="+want)
		case want == "" && (name == "IT_TAGS" || name == "IT_HARNESS_TAGS"):
			defects = append(defects, "docker-build-it passes an empty "+name)
		}
	}
	return defects
}

func TestBaseCacheBuildDefectsFixtures(t *testing.T) {
	const it = `docker buildx build --load --build-arg GO_IMAGE=golang:1 --build-arg IT_TAGS="a,integration" --build-arg IT_HARNESS_TAGS="a b" --build-arg APK_INDEX_SUM='x' --target integration -t img .`
	const cache = `docker buildx build --build-arg GO_IMAGE=golang:1 --build-arg IT_TAGS="a,integration" --build-arg IT_HARNESS_TAGS="a b" --build-arg APK_INDEX_SUM='x' --cache-to 'type=registry,ref=r' --target integration-deps .`
	if d := baseCacheBuildDefects(it, cache); len(d) != 0 {
		t.Fatalf("fixture: unexpected defects %q", d)
	}
	for _, tc := range []struct {
		name, it, cache, want string
	}{
		{"cache build without IT_TAGS", it, strings.Replace(cache, `--build-arg IT_TAGS="a,integration" `, "", 1), "docker-build-base-cache passes no --build-arg IT_TAGS"},
		{"cache build without IT_HARNESS_TAGS", it, strings.Replace(cache, `--build-arg IT_HARNESS_TAGS="a b" `, "", 1), "docker-build-base-cache passes no --build-arg IT_HARNESS_TAGS"},
		{"cache build without APK_INDEX_SUM", it, strings.Replace(cache, `--build-arg APK_INDEX_SUM='x' `, "", 1), "docker-build-base-cache passes no --build-arg APK_INDEX_SUM"},
		{"cache IT_TAGS differ", it, strings.Replace(cache, `IT_TAGS="a,integration"`, `IT_TAGS="a"`, 1), "docker-build-base-cache passes IT_TAGS=a, docker-build-it IT_TAGS=a,integration"},
		{"cache IT_HARNESS_TAGS differ", it, strings.Replace(cache, `IT_HARNESS_TAGS="a b"`, `IT_HARNESS_TAGS="a"`, 1), "docker-build-base-cache passes IT_HARNESS_TAGS=a, docker-build-it IT_HARNESS_TAGS=a b"},
		{"cache GO_IMAGE differ", it, strings.Replace(cache, "GO_IMAGE=golang:1", "GO_IMAGE=golang:2", 1), "docker-build-base-cache passes GO_IMAGE=golang:2"},
		{"empty tags", strings.Replace(it, `IT_TAGS="a,integration"`, `IT_TAGS=""`, 1), strings.Replace(cache, `IT_TAGS="a,integration"`, `IT_TAGS=""`, 1), "docker-build-it passes an empty IT_TAGS"},
		{"it build without IT_HARNESS_TAGS", strings.Replace(it, `--build-arg IT_HARNESS_TAGS="a b" `, "", 1), cache, "docker-build-it passes no --build-arg IT_HARNESS_TAGS"},
		{"cache of another stage", it, strings.Replace(cache, "--target integration-deps .", "--target base .", 1), "does not build --target integration-deps"},
	} {
		if tc.it == it && tc.cache == cache {
			t.Fatalf("%s: fixture edit matched nothing", tc.name)
		}
		defects := baseCacheBuildDefects(tc.it, tc.cache)
		if !slices.ContainsFunc(defects, func(d string) bool { return strings.Contains(d, tc.want) }) {
			t.Errorf("%s: defects %q, want one containing %q", tc.name, defects, tc.want)
		}
	}
}

// TestBaseCacheHashFollowsTheBuildsTagSets holds base-cache-hash to the tag
// sets the dependency stages are built under: a change of IT_TAGS or
// IT_HARNESS_TAGS, the values docker-build-base-cache passes, names a new hash.
func TestBaseCacheHashFollowsTheBuildsTagSets(t *testing.T) {
	root := repoRoot(t)
	base := makeOutput(t, root, "base-cache-hash")
	if base == "" {
		t.Fatal("make base-cache-hash printed nothing")
	}
	for _, name := range []string{"IT_TAGS", "IT_HARNESS_TAGS"} {
		cache := makeOutput(t, root, "-n", "docker-build-base-cache", "BASE_CACHE_TO=type=registry,ref=example.invalid/cache:x", name+"=changed_tag")
		if got := buildArgs(cache)[name]; got != "changed_tag" {
			t.Errorf("make docker-build-base-cache %s=changed_tag passes %s=%q", name, name, got)
		}
		if got := makeOutput(t, root, "base-cache-hash", name+"=changed_tag"); got == base {
			t.Errorf("make base-cache-hash %s=changed_tag prints %s, the hash of the default %s", name, got, name)
		}
	}
}

const integrationDepsFixture = `FROM golang AS modules
FROM modules AS base
FROM base AS integration-deps-list
RUN --mount=type=bind,target=/src set -eu; \
    itdeps() { set_dir=$1; shift; go list -deps -json "$@" > "$list"; go run ./scripts/itdeps "/itdeps/$set_dir" < "$list"; }; \
    itdeps it -test -tags "${IT_TAGS}" ./test/integration; \
    itdeps harness -tags "${IT_HARNESS_TAGS}" ./cmd/qrdbd ./cmd/qrdb; \
    itdeps etcd -tags "${IT_HARNESS_TAGS} qrdb_etcd" ./cmd/qrdbd
FROM base AS integration-deps
COPY --from=integration-deps-list /itdeps/ /itdeps/
RUN set -eu; cd /itdeps; \
    go vet -tags "${IT_TAGS}" ./it; \
    go test -c -tags "${IT_TAGS}" -o "$out/it.test" ./it; \
    go build -buildvcs=false -tags "${IT_HARNESS_TAGS}" ./harness; \
    go build -buildvcs=false -tags "${IT_HARNESS_TAGS} qrdb_etcd" ./etcd
FROM base AS toolchain
FROM integration-deps AS integration
COPY . ./
RUN set -eu; \
    go vet -tags "${IT_TAGS}" ./test/integration; \
    go test -c -tags "${IT_TAGS}" -o "$out/integration.test" ./test/integration; \
    go build -buildvcs=false -tags "${IT_HARNESS_TAGS}" -o "$out/qrdbd" ./cmd/qrdbd; \
    go build -buildvcs=false -tags "${IT_HARNESS_TAGS}" -o "$out/qrdb" ./cmd/qrdb; \
    go build -buildvcs=false -tags "${IT_HARNESS_TAGS} qrdb_etcd" -o "$out/qrdbd-etcd" ./cmd/qrdbd
`

func TestIntegrationDepsDefectsFixtures(t *testing.T) {
	if d := integrationDepsDefects(integrationDepsFixture); len(d) != 0 {
		t.Fatalf("fixture: unexpected defects %q", d)
	}
	for _, tc := range []struct {
		name, old, new, want string
	}{
		{"integration built FROM base", "FROM integration-deps AS integration", "FROM base AS integration", "the integration stage does not descend from integration-deps"},
		{"no deps stage", "FROM base AS integration-deps\n", "FROM base AS other\n", "no integration-deps stage"},
		{"deps stage not FROM base", "FROM base AS integration-deps\n", "FROM golang AS integration-deps\n", "the integration-deps stage does not descend from base"},
		{"list stage not FROM base", "FROM base AS integration-deps-list", "FROM golang AS integration-deps-list", "the integration-deps-list stage does not descend from base"},
		{"lists not copied", "COPY --from=integration-deps-list /itdeps/ /itdeps/", "COPY --from=modules /itdeps/ /itdeps/", "does not COPY --from=integration-deps-list"},
		{"no build in integration", "FROM integration-deps AS integration\nCOPY . ./\n", "FROM integration-deps AS integration\nRUN true\nFROM base AS other\n", "the integration stage runs no go vet, go test or go build"},
		{"package not listed", ` ./cmd/qrdbd ./cmd/qrdb;`, ` ./cmd/qrdbd;`, `lists ./cmd/qrdb with -tags "${IT_HARNESS_TAGS}"`},
		{"list tags differ", `itdeps etcd -tags "${IT_HARNESS_TAGS} qrdb_etcd"`, `itdeps etcd -tags "${IT_HARNESS_TAGS}"`, `lists ./cmd/qrdbd with -tags "${IT_HARNESS_TAGS} qrdb_etcd"`},
		{"test list without -test", `itdeps it -test -tags`, `itdeps it -tags`, `with -tags "${IT_TAGS}" and -test`},
		{"vet not warmed", `go vet -tags "${IT_TAGS}" ./it;`, `true;`, "integration-deps runs no go vet"},
		{"test build not warmed", `go test -c -tags "${IT_TAGS}" -o "$out/it.test" ./it;`, `true;`, "integration-deps runs no go test"},
		{"warm tags differ", `go build -buildvcs=false -tags "${IT_HARNESS_TAGS} qrdb_etcd" ./etcd`, `go build -buildvcs=false -tags "${IT_HARNESS_TAGS}" ./etcd`, "integration-deps runs no go build with its flags and tags on the dependency list of ./cmd/qrdbd"},
		{"warm flags differ", `go build -buildvcs=false -tags "${IT_HARNESS_TAGS}" ./harness`, `go build -tags "${IT_HARNESS_TAGS}" ./harness`, "on the dependency list of ./cmd/qrdb"},
		{"warm of another set", `./etcd`, `./harness`, "on the dependency list of ./cmd/qrdbd"},
		{"umask in integration-deps", "RUN set -eu; cd /itdeps;", "RUN set -eu; umask 0000; cd /itdeps;", "a RUN of the integration-deps stage sets the umask"},
		{"umask in integration", "COPY . ./\nRUN set -eu; \\\n", "COPY . ./\nRUN set -eu; \\\n    umask 0000; \\\n", "a RUN of the integration stage sets the umask"},
	} {
		src := strings.Replace(integrationDepsFixture, tc.old, tc.new, 1)
		if src == integrationDepsFixture {
			t.Fatalf("%s: fixture edit %q matched nothing", tc.name, tc.old)
		}
		defects := integrationDepsDefects(src)
		if !slices.ContainsFunc(defects, func(d string) bool { return strings.Contains(d, tc.want) }) {
			t.Errorf("%s: defects %q, want one containing %q", tc.name, defects, tc.want)
		}
	}
}

func TestGoWords(t *testing.T) {
	got := goWords(`go build -buildvcs=false -tags "${IT_HARNESS_TAGS} qrdb_etcd" -o '$out/a b' ./cmd/qrdbd`)
	want := []string{"go", "build", "-buildvcs=false", "-tags", "${IT_HARNESS_TAGS} qrdb_etcd", "-o", "$out/a b", "./cmd/qrdbd"}
	if !slices.Equal(got, want) {
		t.Errorf("goWords = %q, want %q", got, want)
	}
}

// itdepsListing is a go list -deps -json stream: two repository packages
// (one in the main module, one in a module replaced by a directory), the
// external packages they import, an external package that imports a
// repository package, standard-library packages (one internal), a test
// variant and the cgo pseudo-import "C", which go list does not list.
const itdepsListing = `{"ImportPath": "fmt", "Standard": true}
{"ImportPath": "example.com/dep/a", "Module": {"Path": "example.com/dep", "Version": "v1.0.0"}, "Imports": ["fmt"], "Deps": ["fmt"]}
{"ImportPath": "example.com/dep/b", "Module": {"Path": "example.com/dep", "Version": "v1.0.0"}, "Deps": ["fmt"]}
{"ImportPath": "example.com/hook", "Module": {"Path": "example.com/hook", "Version": "v0.1.0"}, "Imports": ["github.com/jeremyhahn/go-qrdb/sdk/go/client"], "Deps": ["github.com/jeremyhahn/go-qrdb/sdk/go/client"]}
{"ImportPath": "github.com/jeremyhahn/go-qrdb/sdk/go/client", "Module": {"Path": "github.com/jeremyhahn/go-qrdb/sdk/go", "Version": "v0.0.0", "Replace": {"Path": "./sdk/go"}}, "Imports": ["example.com/dep/b", "fmt"], "Deps": ["example.com/dep/b", "fmt"]}
{"ImportPath": "net/http/internal/testcert", "Standard": true}
{"ImportPath": "github.com/jeremyhahn/go-qrdb/cmd/qrdbd", "Module": {"Path": "github.com/jeremyhahn/go-qrdb", "Main": true}, "Imports": ["C", "example.com/dep/a", "example.com/hook", "fmt", "github.com/jeremyhahn/go-qrdb/sdk/go/client", "net/http/internal/testcert"], "Deps": ["example.com/dep/a", "example.com/dep/b", "example.com/hook", "fmt", "github.com/jeremyhahn/go-qrdb/sdk/go/client", "net/http/internal/testcert"]}
{"ImportPath": "github.com/jeremyhahn/go-qrdb/cmd/qrdbd [github.com/jeremyhahn/go-qrdb/cmd/qrdbd.test]", "Module": {"Path": "github.com/jeremyhahn/go-qrdb", "Main": true}, "Imports": ["fmt [github.com/jeremyhahn/go-qrdb/cmd/qrdbd.test]"], "Deps": ["fmt"]}
`

// runItdeps runs scripts/itdeps on listing, writing into a scratch out
// directory, and returns that directory's files and the exit error.
func runItdeps(t *testing.T, root, listing string) (map[string]string, error) {
	t.Helper()
	out := filepath.Join(t.TempDir(), "out")
	cmd := command.Go("run", "./scripts/itdeps", out)
	cmd.Dir = root
	cmd.Env = append(os.Environ(), "GOFLAGS=", "GOWORK=off")
	cmd.Stdin = strings.NewReader(listing)
	runErr := cmd.Run()
	files := map[string]string{}
	entries, _ := os.ReadDir(out)
	for _, e := range entries {
		b, err := os.ReadFile(filepath.Join(out, e.Name()))
		if err != nil {
			t.Fatalf("read %s: %v", e.Name(), err)
		}
		files[e.Name()] = string(b)
	}
	return files, runErr
}

func TestItdepsImportsTheRepositorysExternalDependencies(t *testing.T) {
	root := repoRoot(t)
	files, err := runItdeps(t, root, itdepsListing)
	if err != nil {
		t.Fatalf("itdeps: %v", err)
	}
	want := "// Code generated by scripts/itdeps. DO NOT EDIT.\n\npackage itdeps\n\nimport (\n\t_ \"example.com/dep/a\"\n\t_ \"example.com/dep/b\"\n\t_ \"fmt\"\n)\n"
	if got := files["deps.go"]; got != want {
		t.Errorf("deps.go =\n%s\nwant\n%s", got, want)
	}
	if got := files["deps_test.go"]; got != "package itdeps\n" {
		t.Errorf("deps_test.go = %q, want %q", got, "package itdeps\n")
	}
	if len(files) != 2 {
		t.Errorf("out holds %d files, want deps.go and deps_test.go", len(files))
	}
}

func TestItdepsRefusesAListingWithNoDependency(t *testing.T) {
	root := repoRoot(t)
	listing := `{"ImportPath": "fmt", "Standard": true}
{"ImportPath": "internal/abi", "Standard": true}
{"ImportPath": "github.com/jeremyhahn/go-qrdb/cmd/qrdbd", "Module": {"Path": "github.com/jeremyhahn/go-qrdb", "Main": true}, "Imports": ["C", "github.com/jeremyhahn/go-qrdb/internal/x", "internal/abi"], "Deps": ["github.com/jeremyhahn/go-qrdb/internal/x", "internal/abi"]}
{"ImportPath": "github.com/jeremyhahn/go-qrdb/internal/x", "Module": {"Path": "github.com/jeremyhahn/go-qrdb", "Main": true}, "Deps": ["internal/abi"]}
`
	if files, err := runItdeps(t, root, listing); err == nil {
		t.Errorf("itdeps accepted a listing whose repository packages import no external package; wrote %d files", len(files))
	}
}
