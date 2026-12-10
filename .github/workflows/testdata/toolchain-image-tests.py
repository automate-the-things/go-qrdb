"""Tests for ci-template v1.77 (owner order 2026-12-02 21:45Z): the toolchain
image cache on github.com. toolchain-image.yml builds the toolchain image on
main only and pushes it to ghcr.io with the workflow GITHUB_TOKEN; ci.yml's
pull request, merge queue and push jobs pull it by digest and build no
toolchain image on a hit; ci-image-cache.sh v5 keeps the token off every
command line.

CUSTOMIZE (go-qrdb): ci-image-cache.sh lives in scripts/ at the repository
root. go-qrdb builds the toolchain image in docker-build alone (every other
job loads its artifact), so the pull step is docker-build's (C3-C5), under
CI_PUBLISH as only main's push reaches a registry (test/buildgates
registryProblems); docker-build keeps packages: write for its own GHCR push
(C2), and ci.yml has no publish-images job (C7). CI runs on github.com alone,
so the pull step passes GITHUB_TOKEN with no server_url test
(test/buildgates TestCIServerURLAbsentFromCI).

  python3 -I .github/workflows/testdata/toolchain-image-tests.py
"""
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
TOP = os.path.dirname(HERE)
WF = open(os.path.join(TOP, "toolchain-image.yml")).read()
CI = open(os.path.join(TOP, "ci.yml")).read()
CACHE = open(os.path.join(os.path.dirname(os.path.dirname(TOP)), "scripts", "ci-image-cache.sh")).read()   # CUSTOMIZE (go-qrdb)
failures = []


def code(text):
    """The lines that are not comments."""
    return "\n".join(l for l in text.splitlines() if not l.lstrip().startswith("#"))


def check(cond, msg):
    print(f"{'PASS' if cond else 'FAIL'}: {msg}")
    if not cond:
        failures.append(msg)


def job(text, name):
    m = re.search(rf"\n  {re.escape(name)}:\n((?:    .*\n|\s*\n)*)", text)
    return m.group(1) if m else ""


# ---- toolchain-image.yml ----------------------------------------------------
on = re.search(r"\non:\n((?:  .*\n)+)", WF)
triggers = re.findall(r"^  ([a-z_]+):", on.group(1), re.M) if on else []
check(triggers == ["push", "workflow_dispatch"], f"T1 the triggers are push and workflow_dispatch only: {triggers}")
check(re.search(r"\n  push:\n    branches: \[main\]\n", WF) is not None, "T2 push is on main only")
pub = job(WF, "publish")
check("github.ref == 'refs/heads/main'" in pub, "T3 the job runs on refs/heads/main only (a dispatch elsewhere skips)")
check(re.search(r"\npermissions:\n  contents: read\n\n", WF) is not None, "T4 the workflow-level permissions are contents: read alone")
check(re.search(r"    permissions:\n      contents: read\n      packages: write ", pub) is not None, "T5 packages: write is on the publish job")
check(code(WF).count("packages: write") == 1, "T6 packages: write appears once")
secrets = sorted(set(re.findall(r"secrets\.([A-Za-z_]+)", WF)))
check(secrets == ["GITHUB_TOKEN"], f"T7 the only secret is GITHUB_TOKEN: {secrets}")
check("release" not in re.findall(r"runs-on: (.*)", WF)[0], "T8 the job never takes the release label")
check("scripts/ci-image-cache.sh publish" in WF, "T9 the job publishes through ci-image-cache.sh")

uses = re.findall(r"uses: (\S+)", WF + CI)
unpinned = [u for u in uses if not re.search(r"@[0-9a-f]{40}$", u) and not u.startswith("./")]
check(not unpinned, f"T10 every action in ci.yml and toolchain-image.yml is pinned by a full SHA: {unpinned}")

# ---- ci.yml -----------------------------------------------------------------
check(re.match(r"# ci-template: v1\.(\d+)(?:\.\d+)? ", CI) is not None and int(re.match(r"# ci-template: v1\.(\d+)(?:\.\d+)? ", CI)[1]) >= 77, "C1 line 1 is v1.77 or later")
# CUSTOMIZE (go-qrdb): docker-build alone writes a package, its own GHCR push.
db = job(CI, "docker-build")
check(code(CI).count("packages: write") == 1 and "packages: write" in code(db),
      "C2 ci.yml writes a package from docker-build alone")
check(re.search(r"    permissions:.*\n      contents: read\n(?:      .*\n)*?      packages: (?:read|write)", db) is not None,
      "C3 docker-build takes contents: read and a packages permission")
pull = re.search(r"- name: Pull the toolchain image from the registry cache\n        id: tcache\n(.*?)\n      - name: ", db, re.S)
check(pull is not None and "GHCR_TOKEN: ${{ secrets.GITHUB_TOKEN }}" in pull.group(1)
      and "if: ${{ env.CI_PUBLISH == 'true' }}" in pull.group(1)
      and "scripts/ci-image-cache.sh pull" in pull.group(1)
      and 'echo "hit=true" >> "$GITHUB_OUTPUT"' in pull.group(1) and "::notice" in pull.group(1)
      and "|| true" not in pull.group(1),
      "C4 docker-build's pull step runs under CI_PUBLISH, reports a hit, notices a miss, and passes GITHUB_TOKEN")
check(pull is not None and db.index("- name: Pull the toolchain image from the registry cache") < db.index("- name: Build the devcontainer images"),
      "C5 docker-build pulls the cached toolchain image before it builds, so a hit builds no toolchain image")
for name in ("lint", "image", "lint-gates"):
    check("ci-image-cache.sh" not in code(job(CI, name)), f"C5 {name} reaches no registry; it loads docker-build's artifact")
check("ci-image-cache.sh pull || true" not in CI, "C6 no pull step swallows its own result")
check(job(CI, "publish-images") == "", "C7 ci.yml has no publish-images job")
# #2182: on a digest-record cache miss the build step builds (or pulls) the
# images and pins each to the ID the build wrote; the history check then reads
# that pin, never the shared content-hash tag another job on a pool host's
# daemon can move or remove ("No such image: qrdb-toolchain:<hash>"). It runs
# on every run (no if:), after the build and before the save archives the pin.
def step(text, name):
    m = re.search(rf"\n      - name: {re.escape(name)}\n((?:        .*\n|\s*\n)*)", text)
    return m.group(1) if m else ""


build = step(db, "Build the devcontainer images")
hist = step(db, "Check the devcontainer images' history and config")
check('scripts/ci-image.sh pin "$(make -s toolchain-image)" "$iids/toolchain"' in build
      and 'scripts/ci-image.sh pin "$it_image" "$iids/it"' in build,
      "C8a the build step pins both images to the IDs the build wrote")
check(hist != "" and not re.search(r"^        if:", hist, re.M),
      "C8b the history check runs on every run")
hist_run = hist[hist.find("run:"):] if "run:" in hist else ""
check('scripts/ci-image.sh run-tag "$CHECK_TOOLCHAIN_IMAGE"' in hist_run
      and 'scripts/ci-image.sh run-tag "$CHECK_IT_IMAGE"' in hist_run
      and 'scripts/ci-image-history.sh "${images[@]}"' in hist_run
      and 'ci-image-history.sh "$CHECK_TOOLCHAIN_IMAGE"' not in hist_run
      and "|| true" not in hist_run and "|| :" not in hist_run,
      "C8c the history check reads each image by its per-run pin, never the shared tag, and swallows no failure")
order = [db.find(f"      - name: {n}\n") for n in (
    "Build the devcontainer images",
    "Check the devcontainer images' history and config",
    "Save the devcontainer images")]
check(-1 not in order and order == sorted(order),
      "C8d the build (and pin) comes before the history check, the check before the save")

# ---- ci-image-cache.sh v5 ---------------------------------------------------
check(CACHE.startswith("#!/usr/bin/env bash\n# ci-image-cache.sh v5 "), "S1 the script is v5")
check('https://github.com) ghcr "$@" ;;' in CACHE, "S2 github.com takes the ghcr.io path")
g = CACHE[CACHE.index("ghcr() {"):CACHE.index("\n}\n", CACHE.index("ghcr() {"))]
check('docker pull -q "ghcr.io/$path@$digest"' in g, "S3 pull pulls by digest")
check("make docker-build" not in g.split("publish)")[0], "S4 pull never builds")
check("--password-stdin" in g and "-K -" in g, "S5 the token reaches docker and curl on stdin")
check(not re.search(r"(-u|--user|-p|--password)\s+\"?\$\{?GHCR_TOKEN", g) and "Bearer $tok\"" not in g.replace("Bearer %s", ""),
      "S6 no command line carries the token")
check('[ "${GITHUB_REF:-}" = refs/heads/main ] || die' in g, "S7 publish refuses off main")
check(g.index("trivy image") < g.index("docker push") and g.index("ci-image-history.sh") < g.index("docker push"),
      "S8 the scan and the history check come before the push")

if failures:
    print(f"{len(failures)} FAILED")
    sys.exit(1)
print("all passed")
