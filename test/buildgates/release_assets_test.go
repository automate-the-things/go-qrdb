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

// The release's assets (owner ruling 2015, handbook gui-projects.md §4): a
// GUI repository downloads go-qrdb-server-<version>-linux-<arch>.tar.gz and
// go-qrdb-sdk-<version>.tgz by name, so those names, and the pre-release flag
// an -alpha tag publishes under, are a contract. scripts/release-assets.sh
// owns both; `make release-assets-check` runs its check over dist/ before
// release.yml attaches a file.

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"
)

// releaseAssetNames is the asset set of 1.2.3-alpha on both platforms, less
// its SBOMs, which releaseSBOMNames lists.
var releaseAssetNames = []string{
	"SHA256SUMS",
	"go-qrdb-sdk-1.2.3-alpha.tgz",
	"go-qrdb-sdk-1.2.3-alpha.tgz.sha256",
	"go-qrdb-server-1.2.3-alpha-linux-amd64.tar.gz",
	"go-qrdb-server-1.2.3-alpha-linux-amd64.tar.gz.sha256",
	"go-qrdb-server-1.2.3-alpha-linux-arm64.tar.gz",
	"go-qrdb-server-1.2.3-alpha-linux-arm64.tar.gz.sha256",
	"qrdb-1.2.3-alpha-linux-amd64",
	"qrdb-1.2.3-alpha-linux-amd64-fips",
	"qrdb-1.2.3-alpha-linux-amd64-fips.sha256",
	"qrdb-1.2.3-alpha-linux-amd64.sha256",
	"qrdb-1.2.3-alpha-linux-arm64",
	"qrdb-1.2.3-alpha-linux-arm64-fips",
	"qrdb-1.2.3-alpha-linux-arm64-fips.sha256",
	"qrdb-1.2.3-alpha-linux-arm64.sha256",
	"qrdbd-1.2.3-alpha-linux-amd64",
	"qrdbd-1.2.3-alpha-linux-amd64-fips",
	"qrdbd-1.2.3-alpha-linux-amd64-fips.sha256",
	"qrdbd-1.2.3-alpha-linux-amd64.sha256",
	"qrdbd-1.2.3-alpha-linux-arm64",
	"qrdbd-1.2.3-alpha-linux-arm64-fips",
	"qrdbd-1.2.3-alpha-linux-arm64-fips.sha256",
	"qrdbd-1.2.3-alpha-linux-arm64.sha256",
}

// releaseAssets runs scripts/release-assets.sh and returns its stdout,
// stderr and whether it exited 0.
// releaseSBOMNames is the SBOM set of 1.2.3-alpha on both platforms: one for
// each binary and tarball, each of the nine Go modules and the image.
var releaseSBOMNames = []string{
	"go-qrdb-sdk-1.2.3-alpha.tgz.cdx.json",
	"go-qrdb-server-1.2.3-alpha-linux-amd64.tar.gz.cdx.json",
	"go-qrdb-server-1.2.3-alpha-linux-arm64.tar.gz.cdx.json",
	"qrdb-1.2.3-alpha-linux-amd64.cdx.json",
	"qrdb-1.2.3-alpha-linux-amd64-fips.cdx.json",
	"qrdb-1.2.3-alpha-linux-arm64.cdx.json",
	"qrdb-1.2.3-alpha-linux-arm64-fips.cdx.json",
	"qrdbd-1.2.3-alpha-linux-amd64.cdx.json",
	"qrdbd-1.2.3-alpha-linux-amd64-fips.cdx.json",
	"qrdbd-1.2.3-alpha-linux-arm64.cdx.json",
	"qrdbd-1.2.3-alpha-linux-arm64-fips.cdx.json",
	"go-qrdb-image-1.2.3-alpha.cdx.json",
	"go-qrdb-module-1.2.3-alpha.cdx.json",
	"go-qrdb-module-sdk-go-1.2.3-alpha.cdx.json",
	"go-qrdb-module-sdk-go-gorm-conformance-1.2.3-alpha.cdx.json",
	"go-qrdb-module-test-clusterproof-1.2.3-alpha.cdx.json",
	"go-qrdb-module-test-performance-cmd-kvcompare-1.2.3-alpha.cdx.json",
	"go-qrdb-module-test-performance-etcd-benchmark-1.2.3-alpha.cdx.json",
	"go-qrdb-module-test-performance-qrdb-1.2.3-alpha.cdx.json",
	"go-qrdb-module-test-performance-tikv-1.2.3-alpha.cdx.json",
	"go-qrdb-module-test-vanguardprobe-1.2.3-alpha.cdx.json",
}

func releaseAssets(t *testing.T, args ...string) (string, string, bool) {
	t.Helper()
	script := filepath.Join(repoRoot(t), "scripts", "release-assets.sh")
	cmd := exec.Command("sh", append([]string{script}, args...)...) // #2376: fixed script, test-chosen args
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	err := cmd.Run()
	if err != nil {
		if _, ok := err.(*exec.ExitError); !ok {
			t.Fatalf("run release-assets.sh %v: %v", args, err)
		}
	}
	return out.String(), errb.String(), err == nil
}

func TestTheReleaseAssetNamesAreTheContract(t *testing.T) {
	out, errOut, ok := releaseAssets(t, "names", "1.2.3-alpha", "linux/amd64", "linux/arm64")
	if !ok {
		t.Fatalf("names failed: %s", errOut)
	}
	want := slices.Clone(releaseAssetNames)
	for _, n := range releaseSBOMNames {
		want = append(want, n, n+".sha256")
	}
	slices.Sort(want)
	if got := strings.Fields(out); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("release asset names:\n got %q\nwant %q", got, want)
	}
}

func TestTheReleaseAssetNamesRefuseAMalformedVersion(t *testing.T) {
	for _, v := range []string{"v1.2.3", "1.2", "1.2.3-beta1", "01.2.3", "1.2.3-alpha.1"} {
		if _, _, ok := releaseAssets(t, "names", v, "linux/amd64"); ok {
			t.Errorf("names accepted the malformed version %q", v)
		}
	}
}

func TestAnAlphaTagPublishesAPreRelease(t *testing.T) {
	for tag, want := range map[string]string{
		"v0.58.4-alpha": "true",
		"v1.2.3-alpha":  "true",
		"v1.2.3-beta":   "true",
		"v1.2.3-rc.2":   "true",
		"v1.2.3":        "false",
		"v0.59.0":       "false",
	} {
		out, errOut, ok := releaseAssets(t, "prerelease", tag)
		if !ok {
			t.Errorf("prerelease %s failed: %s", tag, errOut)
			continue
		}
		if got := strings.TrimSpace(out); got != want {
			t.Errorf("prerelease %s = %q, want %q", tag, got, want)
		}
	}
	for _, tag := range []string{"0.58.4-alpha", "v0.58", "vx.y.z", "v1.2.3-nightly"} {
		if _, _, ok := releaseAssets(t, "prerelease", tag); ok {
			t.Errorf("prerelease accepted the malformed tag %q", tag)
		}
	}
}

// writeReleaseFixture fills dir with the asset set of version on platforms:
// stand-in binaries and SDK tarball, real server tarballs under their top
// directory, an SBOM for each artifact, and a correct .sha256 beside each asset
// that has one.
func writeReleaseFixture(t *testing.T, dir, version string, platforms ...string) {
	t.Helper()
	out, errOut, ok := releaseAssets(t, append([]string{"names", version}, platforms...)...)
	if !ok {
		t.Fatalf("names failed: %s", errOut)
	}
	names := strings.Fields(out)
	for _, n := range names {
		var body []byte
		switch {
		case strings.HasSuffix(n, ".sha256"), strings.HasSuffix(n, ".cdx.json"):
			continue
		case strings.HasSuffix(n, ".tar.gz"):
			top := strings.TrimSuffix(n, ".tar.gz")
			body = serverTarball(t, top, serverTarballFiles(top))
		default:
			body = []byte("stand-in " + n + "\n")
		}
		if err := os.WriteFile(filepath.Join(dir, n), body, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, n := range names {
		if strings.HasSuffix(n, ".cdx.json") {
			writeSBOM(t, dir, strings.TrimSuffix(n, ".cdx.json"))
		}
	}
	for _, n := range names {
		if strings.HasSuffix(n, ".sha256") {
			writeSHA256(t, dir, strings.TrimSuffix(n, ".sha256"))
		}
	}
}

// writeSBOM writes the SBOM of the file name in dir, or of a module or the
// image when there is no such file.
func writeSBOM(t *testing.T, dir, name string) {
	t.Helper()
	sum := ""
	if body, err := os.ReadFile(filepath.Join(dir, name)); err == nil {
		h := sha256.Sum256(body)
		sum = hex.EncodeToString(h[:])
	}
	text := "{\n  \"bomFormat\": \"CycloneDX\",\n  \"content\": \"" + sum + "\"\n}\n"
	if err := os.WriteFile(filepath.Join(dir, name+".cdx.json"), []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
}

func writeSHA256(t *testing.T, dir, name string) {
	t.Helper()
	body, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(body)
	line := hex.EncodeToString(sum[:]) + "  " + name + "\n"
	if err := os.WriteFile(filepath.Join(dir, name+".sha256"), []byte(line), 0o600); err != nil {
		t.Fatal(err)
	}
}

// serverTarballFiles are the files a server tarball of the fixture holds
// under top/.
func serverTarballFiles(top string) []string {
	return []string{top + "/qrdbd", top + "/qrdb.yaml", top + "/LICENSE", top + "/LICENSE-COMMERCIAL.md", top + "/NOTICE"}
}

// serverTarball is a gzipped tar of the directory top/ and the named files.
func serverTarball(t *testing.T, top string, files []string) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	if err := tw.WriteHeader(&tar.Header{Name: top + "/", Typeflag: tar.TypeDir, Mode: 0o755}); err != nil {
		t.Fatal(err)
	}
	for _, name := range files {
		body := []byte("stand-in\n")
		if err := tw.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeReg, Mode: 0o755, Size: int64(len(body))}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(body); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestTheReleaseAssetCheckPassesTheExactSet(t *testing.T) {
	dir := t.TempDir()
	writeReleaseFixture(t, dir, "1.2.3-alpha", "linux/amd64", "linux/arm64")
	if _, errOut, ok := releaseAssets(t, "check", dir, "1.2.3-alpha", "linux/amd64", "linux/arm64"); !ok {
		t.Fatalf("check refused the exact asset set: %s", errOut)
	}
}

func TestTheReleaseAssetCheckSeesEachWayDistCanDrift(t *testing.T) {
	const ver = "1.2.3-alpha"
	const top = "go-qrdb-server-" + ver + "-linux-amd64"
	packServer := func(t *testing.T, dir string, files []string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, top+".tar.gz"), serverTarball(t, top, files), 0o600); err != nil {
			t.Fatal(err)
		}
		writeSHA256(t, dir, top+".tar.gz")
	}
	// without returns a mutation that packs the server tarball without name.
	without := func(name string) func(t *testing.T, dir string) {
		return func(t *testing.T, dir string) {
			t.Helper()
			var files []string
			for _, f := range serverTarballFiles(top) {
				if f != top+"/"+name {
					files = append(files, f)
				}
			}
			packServer(t, dir, files)
		}
	}
	for name, tc := range map[string]struct {
		mutate func(t *testing.T, dir string)
		want   string
	}{
		"the server tarball has no LICENSE":               {without("LICENSE"), "no " + top + "/LICENSE\n"},
		"the server tarball has no LICENSE-COMMERCIAL.md": {without("LICENSE-COMMERCIAL.md"), "no " + top + "/LICENSE-COMMERCIAL.md\n"},
		"the server tarball has no NOTICE":                {without("NOTICE"), "no " + top + "/NOTICE\n"},
		"an asset is missing": {
			func(t *testing.T, dir string) {
				if err := os.Remove(filepath.Join(dir, "go-qrdb-sdk-"+ver+".tgz")); err != nil {
					t.Fatal(err)
				}
			},
			"go-qrdb-sdk-" + ver + ".tgz: missing",
		},
		"a stray file is in dist": {
			func(t *testing.T, dir string) {
				if err := os.WriteFile(filepath.Join(dir, "qrdbd-"+ver+"-darwin-arm64"), []byte("x"), 0o600); err != nil {
					t.Fatal(err)
				}
			},
			"not a release asset",
		},
		"a checksum does not match": {
			func(t *testing.T, dir string) {
				if err := os.WriteFile(filepath.Join(dir, "qrdbd-"+ver+"-linux-amd64"), []byte("changed\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			},
			"checksum does not match",
		},
		"a .sha256 names another file": {
			func(t *testing.T, dir string) {
				body, err := os.ReadFile(filepath.Join(dir, "qrdb-"+ver+"-linux-amd64.sha256"))
				if err != nil {
					t.Fatal(err)
				}
				wrong := strings.Replace(string(body), "qrdb-", "qrdbd-", 1)
				if err := os.WriteFile(filepath.Join(dir, "qrdb-"+ver+"-linux-amd64.sha256"), []byte(wrong), 0o600); err != nil {
					t.Fatal(err)
				}
			},
			"names 'qrdbd-",
		},
		"the server tarball has an entry outside its top directory": {
			func(t *testing.T, dir string) {
				packServer(t, dir, append(serverTarballFiles(top), "LICENSE"))
			},
			"is outside the top directory",
		},
		"an artifact has no SBOM": {
			func(t *testing.T, dir string) {
				for _, n := range []string{"", ".sha256"} {
					if err := os.Remove(filepath.Join(dir, "qrdbd-"+ver+"-linux-amd64.cdx.json"+n)); err != nil {
						t.Fatal(err)
					}
				}
			},
			"qrdbd-" + ver + "-linux-amd64.cdx.json: missing",
		},
		"an SBOM is not CycloneDX": {
			func(t *testing.T, dir string) {
				name := "go-qrdb-image-" + ver + ".cdx.json"
				if err := os.WriteFile(filepath.Join(dir, name), []byte("{}\n"), 0o600); err != nil {
					t.Fatal(err)
				}
				writeSHA256(t, dir, name)
			},
			"not a CycloneDX SBOM",
		},
		"an SBOM describes another build of the file": {
			func(t *testing.T, dir string) {
				name := "qrdb-" + ver + "-linux-amd64"
				if err := os.WriteFile(filepath.Join(dir, name), []byte("rebuilt\n"), 0o600); err != nil {
					t.Fatal(err)
				}
				writeSHA256(t, dir, name)
			},
			"does not record the checksum of qrdb-" + ver + "-linux-amd64",
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			writeReleaseFixture(t, dir, ver, "linux/amd64")
			tc.mutate(t, dir)
			_, errOut, ok := releaseAssets(t, "check", dir, ver, "linux/amd64")
			if ok {
				t.Fatal("check passed a drifted dist")
			}
			if !strings.Contains(errOut, tc.want) {
				t.Fatalf("check's findings miss %q:\n%s", tc.want, errOut)
			}
		})
	}
}

// fakeNpm stands in for npm in release-assets.sh sdk: pack builds dist/ under
// the caller's umask, as the SDK's prepack does, and packs it with the licence
// files the script copied in, keeping each file's mode, as npm pack does.
const fakeNpm = `#!/bin/sh
set -eu
[ "$1" = pack ] || exit 0
mkdir -p dist
echo built >dist/index.js
tar --sort=name --owner=0 --group=0 --numeric-owner --mtime=@0 \
	--transform='s|^|package/|' -cf - \
	dist/index.js LICENSE LICENSE-COMMERCIAL.md NOTICE | gzip -n >"$3/sdk.tgz"
echo sdk.tgz
`

// TestTheSDKPackageDoesNotDependOnTheUmask packs the SDK as the two
// reproducible legs do, under umask 022 and 027 (#2783): the bytes must be the
// same.
func TestTheSDKPackageDoesNotDependOnTheUmask(t *testing.T) {
	script := filepath.Join(repoRoot(t), "scripts", "release-assets.sh")
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "npm"), []byte(fakeNpm), 0o755); err != nil {
		t.Fatal(err)
	}
	pack := func(umask string) []byte {
		t.Helper()
		dir, sdk := t.TempDir(), t.TempDir()
		if err := os.WriteFile(filepath.Join(sdk, "package.json"), []byte("{}\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command("sh", "-c", `umask "$1"; shift; exec sh "$@"`, "sh", umask, script, "sdk", dir, "1.2.3-alpha", sdk)
		cmd.Dir = repoRoot(t) // the script reads the licence texts from the root
		cmd.Env = append(os.Environ(), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"))
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("sdk under umask %s: %v\n%s", umask, err, out)
		}
		raw, err := os.ReadFile(filepath.Join(dir, "go-qrdb-sdk-1.2.3-alpha.tgz"))
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	if !bytes.Equal(pack("022"), pack("027")) {
		t.Fatal("the SDK package differs between umask 022 and 027")
	}
}

// TestTheMakefileChecksTheReleaseAssetNames pins the make target release.yml
// relies on: release-assets ends in release-assets-check, which runs the
// script's check.
func TestTheMakefileChecksTheReleaseAssetNames(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), "Makefile"))
	if err != nil {
		t.Fatal(err)
	}
	mk := string(raw)
	if !regexp.MustCompile(`(?m)^release-assets-check:`).MatchString(mk) {
		t.Fatal("the Makefile has no release-assets-check target")
	}
	if !strings.Contains(mk, "$(RELEASE_ASSETS_SH) check $(RELEASE_DIR) $(BUILD_VERSION) $(RELEASE_PLATFORMS)") {
		t.Fatal("release-assets-check does not run release-assets.sh check over $(RELEASE_DIR)")
	}
	m := regexp.MustCompile(`(?m)^release-assets:[^\n]*\n((?:\t[^\n]*\n)+)`).FindStringSubmatch(mk)
	if m == nil || !strings.Contains(m[1], "release-assets-check") {
		t.Fatal("make release-assets does not end in release-assets-check")
	}
	// The SBOMs are read from the finished files, and summed with them.
	at := -1
	for _, target := range []string{"release-artifacts", "release-server-tarballs", "release-sdk-pack", "sbom", "release-sums", "release-assets-check"} {
		i := strings.Index(m[1], "--no-print-directory "+target+"\n")
		if i <= at {
			t.Fatalf("make release-assets does not run %s, or runs it too early", target)
		}
		at = i
	}
}

// TestTheReleaseRecipesPassEveryArgument runs the recipes that take the
// commit's time, with a stand-in for release-assets.sh that prints its
// arguments. An undefined variable in a recipe expands to nothing and shifts
// the arguments after it, which failed every release run (#3179).
func TestTheReleaseRecipesPassEveryArgument(t *testing.T) {
	stub := filepath.Join(t.TempDir(), "release-assets-args")
	if err := os.WriteFile(stub, []byte("#!/bin/sh\nprintf 'arg:%s\\n' \"$@\"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	const version, epoch = "1.2.3-alpha", "1700000000"
	for target, want := range map[string][]string{
		"release-server-tarballs": {"server", "out", version, epoch, "linux/amd64", "linux/arm64"},
		"sbom":                    {"sbom", "out", version, epoch, "images", "linux/amd64", "linux/arm64"},
		"sbom-image":              {"image-sbom", "images", version, epoch, "qrdbd:" + version},
		"release-image-version":   {"image-version", version, "qrdbd:" + version},
	} {
		t.Run(target, func(t *testing.T) {
			cmd := exec.Command("make", "-s", "--no-print-directory", target,
				"RELEASE_ASSETS_SH="+stub, "BUILD_VERSION="+version, "RELEASE_DIR=out",
				"IMAGE_SBOM_DIR=images", "RELEASE_PLATFORMS=linux/amd64 linux/arm64")
			cmd.Dir = repoRoot(t)
			cmd.Env = append(os.Environ(), "SOURCE_DATE_EPOCH="+epoch)
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("make %s: %v\n%s", target, err, out)
			}
			var got []string
			for line := range strings.Lines(string(out)) {
				if arg, ok := strings.CutPrefix(line, "arg:"); ok {
					got = append(got, strings.TrimSuffix(arg, "\n"))
				}
			}
			if !slices.Equal(got, want) {
				t.Fatalf("make %s runs release-assets.sh with %q, want %q", target, got, want)
			}
		})
	}
}

// TestTheReleaseImagePrintsItsStamps: the image published has to name the
// release's version, the full commit and the commit's time in UTC, as
// `qrdbd version` prints them.
func TestTheReleaseImagePrintsItsStamps(t *testing.T) {
	const (
		commit = "0123456789abcdef0123456789abcdef01234567"
		good   = "QuicRaft DB v1.2.3-alpha\n  commit: " + commit + "\n  built:  2023-11-14T22:13:20Z"
	)
	dir := t.TempDir()
	for name, body := range map[string]string{
		"docker": "#!/bin/sh\n[ \"$*\" = 'run --rm --network none qrdbd:1.2.3-alpha version' ] || exit 2\n" +
			"[ -n \"$IMAGE_PRINTS\" ] || exit 1\nprintf '%s\\n' \"$IMAGE_PRINTS\"\n",
		"git": "#!/bin/sh\ncase \"$TZ $*\" in\n*' rev-parse HEAD') echo \"$CHECKOUT_COMMIT\" ;;\n" +
			"UTC0' log -1 '*\" $CHECKOUT_COMMIT\") echo 2023-11-14T22:13:20Z ;;\n*) exit 2 ;;\nesac\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	for name, tc := range map[string]struct {
		prints, commit string
		ok             bool
	}{
		"its own stamps":         {good, commit, true},
		"another version":        {strings.Replace(good, "1.2.3-alpha", "1.2.4-alpha", 1), commit, false},
		"a short commit":         {strings.Replace(good, commit, commit[:12], 1), commit, false},
		"no commit":              {strings.Replace(good, commit, "unknown", 1), commit, false},
		"another time":           {strings.Replace(good, "22:13:20Z", "22:13:21Z", 1), commit, false},
		"no time":                {strings.Replace(good, "2023-11-14T22:13:20Z", "unknown", 1), commit, false},
		"a local time":           {strings.Replace(good, "22:13:20Z", "23:13:20+01:00", 1), commit, false},
		"no output":              {"", commit, false},
		"the checkout is no git": {strings.Replace(good, commit, "unknown", 1), "unknown", false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("IMAGE_PRINTS", tc.prints)
			t.Setenv("CHECKOUT_COMMIT", tc.commit)
			if _, errOut, ok := releaseAssets(t, "image-version", "1.2.3-alpha", "qrdbd:1.2.3-alpha"); ok != tc.ok {
				t.Errorf("image-version passes: %v, want %v\n%s", ok, tc.ok, errOut)
			}
		})
	}
}

// TestTheReleaseImageRecordsItsCABundle runs the Dockerfile's step that
// records the CA bundle's package, with a dpkg-query that knows it. The image
// holds the bundle, that record and the package's copyright file.
func TestTheReleaseImageRecordsItsCABundle(t *testing.T) {
	src, err := os.ReadFile(filepath.Join(repoRoot(t), "Dockerfile"))
	if err != nil {
		t.Fatal(err)
	}
	instructions := dockerInstructions(string(src))
	for _, want := range []string{
		"/etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt",
		"/build/ca-certificates.record /var/lib/dpkg/status.d/ca-certificates",
		"/usr/share/doc/ca-certificates/copyright /usr/share/doc/ca-certificates/copyright",
	} {
		if !slices.Contains(instructions, "COPY --from=builder --chmod=0644 "+want) {
			t.Errorf("the image does not copy %s from the builder", want)
		}
	}

	i := slices.IndexFunc(instructions, func(s string) bool {
		return strings.HasPrefix(s, "RUN ") && strings.Contains(s, "/build/ca-certificates.record")
	})
	if i < 0 {
		t.Fatal("the builder writes no /build/ca-certificates.record")
	}
	dir := t.TempDir()
	bundle, record := filepath.Join(dir, "bundle"), filepath.Join(dir, "record")
	for name, body := range map[string]string{
		bundle: "roots",
		filepath.Join(dir, "dpkg-query"): "#!/bin/sh\n[ \"$1 $2 $4\" = '-W -f ca-certificates' ] || exit 1\n" +
			"printf '%b' \"$3\" | sed -e 's/${Package}/ca-certificates/' -e 's/${Architecture}/all/' -e 's/${Version}/20230311/'\n",
	} {
		if err := os.WriteFile(name, []byte(body), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	step := strings.NewReplacer("/build/ca-certificates.record", record, "/etc/ssl/certs/ca-certificates.crt", bundle).
		Replace(strings.TrimPrefix(instructions[i], "RUN "))
	cmd := exec.Command("sh", "-c", step)
	cmd.Env = append(os.Environ(), "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("the step fails: %v\n%s", err, out)
	}
	got, err := os.ReadFile(record)
	if err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprintf("Package: ca-certificates\nArchitecture: all\nVersion: 20230311\nBundle-SHA256: %x\n", sha256.Sum256([]byte("roots")))
	if string(got) != want {
		t.Errorf("the record is %q, want %q", got, want)
	}
}

// releaseImageBuild runs make docker-build-release against a docker that knows
// the named builders by what `docker buildx inspect` prints of them. It returns
// each docker command, make's output and make's error.
func releaseImageBuild(t *testing.T, builders map[string]string, env []string, args ...string) ([]string, string, error) {
	t.Helper()
	dir := t.TempDir()
	log := filepath.Join(dir, "log")
	stub := "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$DOCKER_STUB_DIR/log\"\n" +
		"[ \"$1 $2\" != 'buildx inspect' ] || cat \"$DOCKER_STUB_DIR/builder-$3\"\n"
	files := map[string]string{"docker": stub, "log": ""}
	for name, inspect := range builders {
		files["builder-"+name] = inspect
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command("make", append([]string{"-s", "--no-print-directory", "docker-build-release",
		"BUILD_VERSION=1.2.3-alpha", "RELEASE_IMAGE_DIR=" + filepath.Join(dir, "images")}, args...)...)
	cmd.Dir = repoRoot(t)
	cmd.Env = append(os.Environ(), "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"),
		"DOCKER_STUB_DIR="+dir, "SOURCE_DATE_EPOCH=1700000000", "BUILDX_BUILDER=", "GIT_CONFIG_COUNT=1",
		"GIT_CONFIG_KEY_0=url.https://user:stub@forge.invalid/.insteadOf", "GIT_CONFIG_VALUE_0=https://forge.invalid/")
	cmd.Env = append(cmd.Env, env...)
	out, runErr := cmd.CombinedOutput()
	raw, err := os.ReadFile(log)
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSpace(string(raw)), "\n"), string(out), runErr
}

// TestTheReleaseImageBuildsOnThePinnedBuildKit: the BuildKit version decides
// the layers' bytes, so the image builds on a builder that runs the pinned one,
// whatever builder the job is given.
func TestTheReleaseImageBuildsOnThePinnedBuildKit(t *testing.T) {
	mk, err := os.ReadFile(filepath.Join(repoRoot(t), "Makefile"))
	if err != nil {
		t.Fatal(err)
	}
	pin := regexp.MustCompile(`(?m)^RELEASE_BUILDKIT\s*:=\s*(moby/buildkit:v[0-9.]+@sha256:[0-9a-f]{64})$`).FindSubmatch(mk)
	if pin == nil {
		t.Fatal("the Makefile pins no BuildKit image by digest as RELEASE_BUILDKIT")
	}
	image := string(pin[1])
	inspect := func(image, more string) string {
		return "Name:          b\nDriver:        docker-container\n\nNodes:\nDriver Options:        " + more + `image="` + image + "\"\n"
	}
	create := "buildx create --name own --driver docker-container --driver-opt image=" + image
	for name, tc := range map[string]struct {
		builders map[string]string
		env      []string
		create   string // the command that creates the builder, if one does
		refused  bool
	}{
		"no builder yet": {create: create},
		"a builder is given": {
			builders: map[string]string{"given": inspect("moby/buildkit:buildx-stable-1", "")},
			env:      []string{"BUILDX_BUILDER=given"},
			create:   create,
		},
		"a builder is given under a cgroup": {
			builders: map[string]string{"given": inspect("moby/buildkit:buildx-stable-1", `cgroup-parent="ci.slice" `)},
			env:      []string{"BUILDX_BUILDER=given"},
			create:   create + " --driver-opt cgroup-parent=ci.slice",
		},
		"the builder given does not exist":  {env: []string{"BUILDX_BUILDER=given"}, refused: true},
		"the builder runs the pinned one":   {builders: map[string]string{"own": inspect(image, "")}},
		"the builder runs another BuildKit": {builders: map[string]string{"own": inspect("moby/buildkit:v0.35.1", "")}, refused: true},
		"the builder names no BuildKit":     {builders: map[string]string{"own": "Name: own\nDriver: docker\n"}, refused: true},
	} {
		t.Run(name, func(t *testing.T) {
			ran, out, err := releaseImageBuild(t, tc.builders, tc.env, "RELEASE_BUILDER=own")
			var created, built []string
			for _, c := range ran {
				switch {
				case strings.HasPrefix(c, "buildx create "):
					created = append(created, c)
				case strings.HasPrefix(c, "buildx build "):
					built = append(built, c)
				}
			}
			if tc.refused {
				if err == nil || len(created)+len(built) != 0 {
					t.Fatalf("make docker-build-release: %v, after %q; want it refused before a build\n%s", err, ran, out)
				}
				return
			}
			if err != nil {
				t.Fatalf("make docker-build-release: %v\n%s", err, out)
			}
			if got := strings.Join(created, "\n"); got != tc.create {
				t.Errorf("the builder is created with %q, want %q", got, tc.create)
			}
			if len(built) != 1 || !strings.HasPrefix(built[0], "buildx build --builder own ") {
				t.Errorf("the image is built with %q, want one build on the builder own", built)
			}
		})
	}
}

// TestTheReleaseImageIsLoadedOnRequest: every build writes the archive, and
// RELEASE_IMAGE_LOAD=0 leaves the daemon without the image.
func TestTheReleaseImageIsLoadedOnRequest(t *testing.T) {
	for name, tc := range map[string]struct {
		args []string
		load int
	}{
		"by default":       {nil, 1},
		"the archive only": {[]string{"RELEASE_IMAGE_LOAD=0"}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			ran, out, err := releaseImageBuild(t, nil, nil, tc.args...)
			if err != nil {
				t.Fatalf("make docker-build-release: %v\n%s", err, out)
			}
			build := ran[len(ran)-1]
			if n := strings.Count(build, "--output type=docker,rewrite-timestamp=true "); n != tc.load {
				t.Errorf("the build loads the image %d times, want %d: %s", n, tc.load, build)
			}
			if n := strings.Count(build, "/images/qrdbd-image-1.2.3-alpha.oci.tar,rewrite-timestamp=true "); n != 1 {
				t.Errorf("the build writes the archive %d times, want once: %s", n, build)
			}
			if n := strings.Count(build, "--output "); n != tc.load+1 {
				t.Errorf("the build has %d outputs, want %d: %s", n, tc.load+1, build)
			}
		})
	}
}

// imageLegDefects says where ci.yml's two builds of the release image do not
// stand apart: each builds on a builder no other job or run names, removes it
// whatever became of the build, and leaves no image in the runner's daemon. The
// archive's history and config are checked before the archive is uploaded.
func imageLegDefects(body []byte) []string {
	type workflow struct {
		Jobs map[string]struct {
			Env   map[string]string `yaml:"env"`
			Steps []legStep         `yaml:"steps"`
		} `yaml:"jobs"`
	}
	var wf workflow
	if err := gocodecyaml.New[workflow]().Unmarshal(body, &wf); err != nil {
		return []string{"ci.yml: " + err.Error()}
	}
	var defects []string
	for _, leg := range []string{"a", "b"} {
		job := wf.Jobs["reproducible-"+leg]
		if want := "qrdb-release-${{ github.run_id }}-${{ github.run_attempt }}-" + leg; job.Env["RELEASE_BUILDER"] != want {
			defects = append(defects, "leg "+leg+" builds on the builder "+job.Env["RELEASE_BUILDER"]+", want "+want)
		}
		build, check, upload, remove := -1, -1, -1, -1
		for i, s := range job.Steps {
			if strings.Contains(s.Run, "make docker-build-release") {
				build = i
				if !strings.Contains(s.Run, "make docker-build-release RELEASE_IMAGE_LOAD=0 ") {
					defects = append(defects, "leg "+leg+" loads the image into the daemon")
				}
			}
			if s.Run == `scripts/ci-image-history.sh "oci-archive:dist-image/qrdbd-image-$(cat VERSION).oci.tar"` && s.If == "" {
				check = i
			}
			if upload < 0 && strings.HasPrefix(s.Uses, "actions/upload-artifact@") {
				upload = i
			}
			if s.Run == "make release-builder-rm" && s.If == "${{ always() }}" {
				remove = i
			}
			if s.Env["RELEASE_BUILDER"] != "" || strings.Contains(s.Run, "RELEASE_BUILDER") {
				defects = append(defects, "leg "+leg+"'s step "+s.Name+" names another builder")
			}
		}
		if build < 0 || check < build || upload < check {
			defects = append(defects, "leg "+leg+" uploads the archive before its history and config are checked")
		}
		if build < 0 || remove < build {
			defects = append(defects, "leg "+leg+" has no step after the image build that always removes its builder")
		}
	}
	return defects
}

func TestCIsImageLegsStandApart(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), ".github", "workflows", "ci.yml"))
	if err != nil {
		t.Fatal(err)
	}
	if defects := imageLegDefects(raw); len(defects) != 0 {
		t.Fatalf("ci.yml: %q", defects)
	}
	const (
		name   = "      RELEASE_BUILDER: qrdb-release-${{ github.run_id }}-${{ github.run_attempt }}-"
		remove = "        if: ${{ always() }}\n        run: make release-builder-rm\n"
		build  = "          make docker-build-release RELEASE_IMAGE_LOAD=0 MODULE_ENV_FILE="
	)
	check := `        run: scripts/ci-image-history.sh "oci-archive:dist-image/qrdbd-image-$(cat VERSION).oci.tar"` + "\n"
	for what, edit := range map[string][2]string{
		"an archive never checked":       {check, "        run: 'true'\n"},
		"another archive checked":        {check, strings.Replace(check, "$(cat VERSION)", "x", 1)},
		"a check that may be skipped":    {check, "        if: ${{ github.event_name == 'push' }}\n" + check},
		"an archive uploaded unchecked":  {"      # #2061: no cache address in the image's history or config.\n", "      - uses: actions/upload-artifact@v6\n"},
		"leg a on the shared builder":    {name + "a\n", ""},
		"leg b on leg a's builder":       {name + "b\n", name + "a\n"},
		"one builder for every run":      {name + "b\n", "      RELEASE_BUILDER: qrdb-release-b\n"},
		"another builder for the build":  {build, "          make docker-build-release RELEASE_IMAGE_LOAD=0 RELEASE_BUILDER=x MODULE_ENV_FILE="},
		"the image in the daemon":        {build, "          make docker-build-release MODULE_ENV_FILE="},
		"a builder kept after a failure": {remove, "        run: make release-builder-rm\n"},
		"a builder never removed":        {remove, "        if: ${{ always() }}\n        run: 'true'\n"},
	} {
		if !strings.Contains(string(raw), edit[0]) {
			t.Fatalf("%s: ci.yml no longer contains %q; update this test", what, edit[0])
		}
		if len(imageLegDefects([]byte(strings.Replace(string(raw), edit[0], edit[1], 1)))) == 0 {
			t.Errorf("%s: no defect reported", what)
		}
	}
}

// TestEveryModuleHasAReleaseSBOM holds the script's module list to the
// Makefile's, which deps_modules_test.go holds to the go.mod files.
func TestEveryModuleHasAReleaseSBOM(t *testing.T) {
	root := repoRoot(t)
	script, err := os.ReadFile(filepath.Join(root, "scripts", "release-assets.sh"))
	if err != nil {
		t.Fatal(err)
	}
	mk, err := os.ReadFile(filepath.Join(root, "Makefile"))
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^modules="([^"]*)"$`).FindSubmatch(script)
	if m == nil {
		t.Fatal("release-assets.sh has no modules list")
	}
	want, ok := makefileDepsCheckModules(string(mk))
	if !ok {
		t.Fatal("the Makefile has no DEPS_CHECK_MODULES")
	}
	if got := strings.Fields(string(m[1])); !slices.Equal(got, want) {
		t.Fatalf("release-assets.sh writes SBOMs for the modules %v, want DEPS_CHECK_MODULES %v", got, want)
	}
}

// imageCommands matches each command of a reproducible build that makes the
// image, names another as qrdbd, or reads the image into an SBOM or the SBOM
// into the assets, with its version argument.
var imageCommands = regexp.MustCompile(`(?:make (?:docker-build|sbom|release-assets)|docker (?:image |buildx )?(?:build|tag|load|import|pull|commit)|skopeo copy)\b[\w-]*(?: BUILD_VERSION="[^"]*")?`)

// imageSBOMDefects says where release.yml could publish the SBOM of another
// image than the one it pushes. Each reproducible build makes the image once
// at the tag's version, which writes dist-image/ and loads the image, reads
// the SBOM from it, and only then builds the assets that carry the SBOM; it
// uploads that dist-image/ and takes no file from another job. The image
// pushed and the assets published are then those of one build.
func imageSBOMDefects(wf releaseWorkflow) []string {
	var defects []string
	const tag = `"${GITHUB_REF_NAME#v}"`
	for _, leg := range []struct{ job, version, image string }{
		{"reproducible-a", tag, "dist-image"},
		{"reproducible-b", `"$REF"`, "repro-b/go-qrdb/dist-image"},
	} {
		job := wf.Jobs[leg.job]
		runs := concatRuns(job.Steps)
		want := []string{
			"make docker-build-release BUILD_VERSION=" + leg.version,
			"make sbom-image BUILD_VERSION=" + leg.version,
			"make release-assets BUILD_VERSION=" + leg.version,
		}
		if got := imageCommands.FindAllString(runs, -1); !slices.Equal(got, want) {
			defects = append(defects, fmt.Sprintf("%s runs %q, want %q: the SBOM is of the one image the job builds", leg.job, got, want))
		}
		if leg.version != tag && !strings.Contains(runs, "REF="+tag) {
			defects = append(defects, leg.job+" does not build at the tag's version")
		}
		for _, dir := range []string{"IMAGE_SBOM_DIR", "RELEASE_IMAGE_DIR", "RELEASE_IMAGE_ARCHIVE"} {
			if strings.Contains(runs, dir) || job.Env[dir] != "" {
				defects = append(defects, leg.job+" sets "+dir+"; the image and its SBOM stay where the Makefile puts them")
			}
		}
		if slices.Contains(job.Needs, "image") {
			defects = append(defects, leg.job+" needs the image job, which pushes what this job builds")
		}
		uploaded, built := "", false
		for _, s := range job.Steps {
			built = built || strings.Contains(s.Run, want[0])
			if strings.HasPrefix(s.Uses, "actions/download-artifact@") {
				defects = append(defects, leg.job+" takes an artifact of another job")
			}
			if built && strings.HasPrefix(s.Uses, "actions/upload-artifact@") && s.With["name"] == strings.Replace(leg.job, "reproducible-", "reproducible-image-", 1) {
				uploaded = s.With["path"]
			}
		}
		if uploaded != leg.image {
			defects = append(defects, fmt.Sprintf("%s uploads %q as its image, want %q", leg.job, uploaded, leg.image))
		}
	}

	downloads := func(job string) []string {
		var names []string
		for _, s := range wf.Jobs[job].Steps {
			if strings.HasPrefix(s.Uses, "actions/download-artifact@") {
				names = append(names, s.With["name"])
			}
		}
		return names
	}
	if got := downloads("image"); !slices.Equal(got, []string{"reproducible-image-a"}) {
		defects = append(defects, fmt.Sprintf("image pushes from the artifacts %q, want leg a's image alone", got))
	}
	if got := downloads("publish"); !slices.Equal(got, []string{"reproducible-a"}) {
		defects = append(defects, fmt.Sprintf("publish attaches the artifacts %q, want leg a's assets alone", got))
	}
	for name, job := range wf.Jobs {
		if !strings.HasPrefix(name, "reproducible-") && strings.Contains(concatRuns(job.Steps), "make sbom") {
			defects = append(defects, name+" writes an SBOM; only the two reproducible builds may")
		}
	}
	return defects
}

// TestTheReleaseWorkflowWritesTheImageSBOMWhereTheImageIsBuilt: both
// reproducible builds make the image, so each writes its SBOM from that image,
// before the assets that carry it, and the release pushes the same image. Each
// way the SBOM could come from another image is a defect.
func TestTheReleaseWorkflowWritesTheImageSBOMWhereTheImageIsBuilt(t *testing.T) {
	for _, d := range imageSBOMDefects(parseReleaseWorkflow(t)) {
		t.Error(d)
	}

	real := string(readReleaseWorkflow(t))
	const (
		buildA = "          make docker-build-release BUILD_VERSION=\"${GITHUB_REF_NAME#v}\"\n"
		sbomA  = "          make sbom-image BUILD_VERSION=\"${GITHUB_REF_NAME#v}\"\n"
		sbomB  = `make sbom-image BUILD_VERSION="$REF" && `
	)
	for name, tc := range map[string]struct{ from, to, want string }{
		"leg a writes the SBOM before its image is built": {buildA + sbomA, sbomA + buildA, "reproducible-a runs"},
		"leg a builds the image again after the SBOM":     {sbomA, sbomA + buildA, "reproducible-a runs"},
		"leg a names another image qrdbd":                 {sbomA, "          docker tag other \"qrdbd:1\"\n" + sbomA, "reproducible-a runs"},
		"leg a reads the image of another version":        {sbomA, "          make sbom-image BUILD_VERSION=\"1.2.3\"\n", "reproducible-a runs"},
		"leg a writes a stand-in":                         {sbomA, "          make sbom-image-standin BUILD_VERSION=\"${GITHUB_REF_NAME#v}\"\n", "reproducible-a runs"},
		"leg b writes no SBOM":                            {sbomB, "", "reproducible-b runs"},
		"leg b writes the SBOM after the assets": {
			sbomB + `make release-assets BUILD_VERSION="$REF"`,
			`make release-assets BUILD_VERSION="$REF" && make sbom-image BUILD_VERSION="$REF"`,
			"reproducible-b runs",
		},
		"leg b builds another version": {`REF="${GITHUB_REF_NAME#v}"`, `REF="1.2.3"`, "does not build at the tag's version"},
		"leg a uploads another image":  {"          path: dist-image\n          if-no-files-found", "          path: other-image\n          if-no-files-found", "as its image"},
		"leg a takes the SBOM from another job": {
			"      - name: Build the release assets\n",
			"      - uses: actions/download-artifact@37930b1c2abaa49bbe596cd826c3c89aef350131\n        with:\n          name: image-sbom\n          path: bin\n\n      - name: Build the release assets\n",
			"takes an artifact of another job",
		},
		"the image pushed is leg b's": {
			"          name: reproducible-image-a\n          path: dist-image\n\n      # The login",
			"          name: reproducible-image-b\n          path: dist-image\n\n      # The login",
			"want leg a's image alone",
		},
		"the image job writes the SBOM": {
			"      # The login lives in a config",
			"      - run: make sbom-image\n\n      # The login lives in a config",
			"image writes an SBOM",
		},
	} {
		t.Run(name, func(t *testing.T) {
			if !strings.Contains(real, tc.from) {
				t.Fatalf("the real workflow no longer contains %q; update this mutation", tc.from)
			}
			wf := decodeReleaseWorkflow(t, []byte(strings.Replace(real, tc.from, tc.to, 1)))
			if d := strings.Join(imageSBOMDefects(wf), "\n"); !strings.Contains(d, tc.want) {
				t.Fatalf("mutation %q not caught; defects:\n%s", name, d)
			}
		})
	}
}

// TestTheSBOMsAreStampedWithTheCommitsTime: every SBOM recipe passes
// SOURCE_DATE_EPOCH, the build's one time source (#2783), and the Makefile
// defines it; make expands an undefined variable to nothing.
func TestTheSBOMsAreStampedWithTheCommitsTime(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), "Makefile"))
	if err != nil {
		t.Fatal(err)
	}
	mk := string(raw)
	for _, command := range []string{"sbom $(RELEASE_DIR)", "image-sbom $(IMAGE_SBOM_DIR)", "image-sbom-standin $(IMAGE_SBOM_DIR)"} {
		if want := "$(RELEASE_ASSETS_SH) " + command + " $(BUILD_VERSION) '$(SOURCE_DATE_EPOCH)' "; !strings.Contains(mk, want) {
			t.Errorf("the Makefile has no recipe with %q", want)
		}
	}
	if !regexp.MustCompile(`(?m)^SOURCE_DATE_EPOCH\s*[?:]?=`).MatchString(mk) {
		t.Error("the Makefile does not define SOURCE_DATE_EPOCH")
	}
}

// pinnedUses is an action reference pinned to a full commit SHA.
var pinnedUses = regexp.MustCompile(`^[\w.-]+/[\w./-]+@[0-9a-f]{40}$`)

// TestTheReleaseWorkflowPublishesTheAssets covers the workflow half: both
// reproducible legs build the assets and write their facts; the publish job
// takes leg a's build, checks it and takes the pre-release flag from the
// script; only the image job may write packages; every action is pinned by
// SHA.
func TestTheReleaseWorkflowPublishesTheAssets(t *testing.T) {
	wf := parseReleaseWorkflow(t)
	for _, leg := range []string{"reproducible-a", "reproducible-b"} {
		job, ok := wf.Jobs[leg]
		if !ok {
			t.Fatalf("no %s job", leg)
		}
		legRuns := concatRuns(job.Steps)
		for _, want := range []string{"make release-assets BUILD_VERSION=", "make repro-facts"} {
			if !strings.Contains(legRuns, want) {
				t.Errorf("%s does not run %s", leg, want)
			}
		}
	}
	if !strings.Contains(concatRuns(wf.Jobs["reproducible-compare"].Steps), "make repro-compare") {
		t.Error("reproducible-compare does not run make repro-compare")
	}
	publish, ok := wf.Jobs["publish"]
	if !ok {
		t.Fatal("no publish job")
	}
	fromLegA := false
	for _, s := range publish.Steps {
		if strings.HasPrefix(s.Uses, "actions/download-artifact@") && s.With["name"] == "reproducible-a" {
			fromLegA = true
		}
	}
	if !fromLegA {
		t.Error("publish does not take leg a's assets (download-artifact reproducible-a)")
	}
	runs := concatRuns(publish.Steps)
	for _, want := range []string{
		`make release-assets-check BUILD_VERSION="${GITHUB_REF_NAME#v}"`,
		`./scripts/release-assets.sh prerelease "${GITHUB_REF_NAME}"`,
		`./scripts/release-assets.sh integrity`,
		"for f in dist/*",
	} {
		if !strings.Contains(runs, want) {
			t.Errorf("publish does not run %s", want)
		}
	}
	image, ok := wf.Jobs["image"]
	if !ok {
		t.Fatal("no image job")
	}
	if image.Permissions["packages"] != "write" {
		t.Error("the image job must set permissions: packages: write to push to ghcr.io")
	}
	// #2783: the image pushed is the archive the two legs' comparison passed,
	// with its digest kept, never one the job builds.
	push := `skopeo copy --preserve-digests --authfile "${DOCKER_CONFIG}/config.json" \` + "\n" +
		`  "oci-archive:dist-image/qrdbd-image-${VER}.oci.tar" "docker://${IMAGE}:${VER}"`
	if !strings.Contains(concatRuns(image.Steps), push) {
		t.Error("the image job does not push the tag's compared image")
	}
	if strings.Contains(concatRuns(image.Steps), "docker-build") {
		t.Error("the image job builds an image; it must push the one that was compared")
	}
	// A registry path is lower case, and the owner namespace may not be.
	if !strings.Contains(concatRuns(image.Steps), `IMAGE="${IMAGE,,}"`) {
		t.Error("the image job does not lower-case the owner's image namespace before pushing")
	}
	for name, job := range wf.Jobs {
		if name != "image" && job.Permissions["packages"] != "" {
			t.Errorf("job %s sets packages permission; only the image job may", name)
		}
		for _, s := range job.Steps {
			if s.Uses == "" {
				continue
			}
			if !pinnedUses.MatchString(s.Uses) {
				t.Errorf("job %s uses %s, not pinned to a commit SHA", name, s.Uses)
			}
		}
	}
	if wf.Permissions["packages"] != "" {
		t.Error("the workflow-level permissions grant packages; only the image job may")
	}
}

// TestCIsReproducibleBuildsWriteTheSBOMs: ci.yml's two builds make the set the
// asset check demands, SBOMs included, before the check runs (#2783).
func TestCIsReproducibleBuildsWriteTheSBOMs(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), ".github", "workflows", "ci.yml"))
	if err != nil {
		t.Fatal(err)
	}
	type workflow struct {
		Jobs map[string]struct {
			Steps []struct {
				Run string `yaml:"run"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}
	var wf workflow
	if err := gocodecyaml.New[workflow]().Unmarshal(raw, &wf); err != nil {
		t.Fatal(err)
	}
	for _, leg := range []string{"reproducible-a", "reproducible-b"} {
		found := false
		for _, s := range wf.Jobs[leg].Steps {
			found = found || strings.Contains(s.Run, "make release-sdk-pack sbom-image-standin sbom release-sums release-assets-check\n")
		}
		if !found {
			t.Errorf("ci.yml's %s has no step that writes the SBOMs, then the .sha256 files, then checks the set", leg)
		}
	}
}

// copyOutProblems names each step of ci.yml that runs its stage as another
// user than the toolchain image's and copies a product out of a directory the
// stage cannot write. in-toolchain-image.sh gives the checkout's files to that
// user, but /src itself stays the image user's: the product has to sit below a
// directory the runner made in the checkout before the stage (#2783).
func copyOutProblems(body []byte) ([]string, error) {
	wf, err := parseLegWorkflow(body)
	if err != nil {
		return nil, err
	}
	var problems []string
	for name, job := range wf.Jobs {
		for _, s := range job.Steps {
			out := s.Env["IN_IMAGE_COPY_OUT"]
			if s.Env["IN_IMAGE_UID"] == "" || out == "" {
				continue
			}
			parent, _, below := strings.Cut(out, "/")
			before, _, runs := strings.Cut(s.Run, "scripts/in-toolchain-image.sh")
			if !below || !runs || !slices.Contains(strings.Split(before, "\n"), "mkdir -p "+parent) {
				problems = append(problems, name+"'s step "+s.Name+" copies "+out+
					" out as uid "+s.Env["IN_IMAGE_UID"]+", which cannot create it in /src")
			}
		}
	}
	return problems, nil
}

// TestAStageOfAnotherUserCanWriteItsProduct: leg b builds as nobody, and
// failed on `mkdir /src/repro` after the whole build.
func TestAStageOfAnotherUserCanWriteItsProduct(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(repoRoot(t), ".github", "workflows", "ci.yml"))
	if err != nil {
		t.Fatal(err)
	}
	problems, err := copyOutProblems(raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range problems {
		t.Error(p)
	}
	body := string(raw)
	for name, edit := range map[string][2]string{
		"the product in /src itself":   {"IN_IMAGE_COPY_OUT: repro/out\n", "IN_IMAGE_COPY_OUT: repro\n"},
		"no directory made beforehand": {"          mkdir -p repro\n          scripts/in-toolchain-image.sh", "          scripts/in-toolchain-image.sh"},
	} {
		if strings.Count(body, edit[0]) != 1 {
			t.Fatalf("%s: ci.yml holds %q %d times, want once", name, edit[0], strings.Count(body, edit[0]))
		}
		problems, err := copyOutProblems([]byte(strings.Replace(body, edit[0], edit[1], 1)))
		if err != nil {
			t.Fatal(err)
		}
		if len(problems) != 1 || !strings.Contains(problems[0], "reproducible-b") {
			t.Errorf("%s: problems = %q, want one that names reproducible-b", name, problems)
		}
	}
}
