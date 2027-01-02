#!/usr/bin/env python3
"""Tests of ci.yml's step "Does this pull request change the workflows?".

  P1  Preflight's time limit is 45 minutes.
  P2  every Preflight step that runs a testdata/*.py script reads the step's
      output, comes after it, and runs unless the output is the word false.
  P3  the step, run on a real repository: a pull request that changes neither
      .github nor scripts says false; one that changes either, moves a file
      out of .github, or cannot be read says true, and so does every other
      event.

Usage: python3 -I preflight-selftests-tests.py [ci.yml]
"""
import os
import re
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
CI = sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "..", "ci.yml")
NAME = "Does this pull request change the workflows?"
COND = "if: ${{ steps.guard.outputs.verdict != 'held' && steps.selftests.outputs.run != 'false' }}"
fails = 0


def check(ok, what):
    global fails
    print(("ok   " if ok else "FAIL ") + what)
    fails += not ok


src = open(CI, encoding="utf-8").read()
job = re.search(r"^  preflight:\n(.*?)(?=^  [\w-]+:\n|\Z)", src, re.M | re.S).group(1)
head, body = job.split("\n    steps:\n", 1)
steps = ["      - " + s for s in re.split(r"^      - ", body, flags=re.M)[1:]]

check(re.search(r"^    timeout-minutes: 45\b", head, re.M) is not None, "P1 Preflight's limit is 45 minutes")

at = [i for i, s in enumerate(steps) if s.startswith("      - name: " + NAME + "\n")]
check(len(at) == 1, f"P2 one step is named '{NAME}'")
tests = [i for i, s in enumerate(steps) if re.search(r"^        run: python3 -I \.github/workflows/testdata/[\w-]+\.py", s, re.M)]
check(len(tests) > 1, f"P2 Preflight runs {len(tests)} self-test steps")
for i in tests:
    name = steps[i].split("\n", 1)[0].strip()[8:]
    check(COND in steps[i] and bool(at) and i > at[0], f"P2 reads the output: {name}")
if len(at) != 1:
    sys.exit(1)
step = steps[at[0]]
check("        id: selftests\n" in step and "if: ${{ steps.guard.outputs.verdict != 'held' }}" in step, "P2 the step's id and its held-run skip")
script = "".join(line[10:] + "\n" if line else "\n" for line in
                 re.search(r"^        run: \|\n((?:          .*\n|\n)+)", step + "\n", re.M).group(1).split("\n"))

ENV = {"PATH": os.environ["PATH"], "HOME": "/nonexistent", "GIT_CONFIG_NOSYSTEM": "1",
       "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.invalid",
       "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.invalid"}


def git(repo, *args):
    return subprocess.run(["git", "-C", repo, *args], env=ENV, check=True, capture_output=True, text=True).stdout.strip()


def put(repo, path, text):
    os.makedirs(os.path.dirname(os.path.join(repo, path)), exist_ok=True)
    with open(os.path.join(repo, path), "w", encoding="utf-8") as f:
        f.write(text)


def answer(repo, event, base, sha):
    out = os.path.join(repo, ".git", "step-output")
    open(out, "w").close()
    p = subprocess.run(["bash", "-e", "-c", script], cwd=repo, capture_output=True, text=True,
                       env={**ENV, "EVENT": event, "BASE": base, "HEAD": sha, "GITHUB_OUTPUT": out})
    return p.returncode, open(out, encoding="utf-8").read()


with tempfile.TemporaryDirectory() as repo:
    git(repo, "init", "-q")
    for path in ("pkg/a.go", ".github/workflows/ci.yml", "scripts/x.sh"):
        put(repo, path, "one\n" * 9 + path + "\n")
    git(repo, "add", "-A")
    git(repo, "commit", "-q", "-m", "base")
    base = git(repo, "rev-parse", "HEAD")

    def change(edit):
        git(repo, "checkout", "-q", "--detach", base)
        edit()
        git(repo, "add", "-A")
        git(repo, "commit", "-q", "--allow-empty", "-m", "change")
        return git(repo, "rev-parse", "HEAD")

    def move():
        put(repo, "docs/keep.md", "k\n")
        git(repo, "mv", ".github/workflows/ci.yml", "docs/ci.yml")

    code = change(lambda: put(repo, "pkg/a.go", "two\n"))
    near = change(lambda: (put(repo, "docs/.github/a.md", "x\n"), put(repo, "pkg/scripts/a.go", "x\n"), put(repo, "agithub/a", "x\n")))
    for what, event, b, sha, want in (
            ("code only", "pull_request", base, code, "false"),
            ("names that only look alike", "pull_request", base, near, "false"),
            ("a workflow", "pull_request", base, change(lambda: put(repo, ".github/workflows/ci.yml", "two\n")), "true"),
            ("a script", "pull_request", base, change(lambda: put(repo, "scripts/x.sh", "two\n")), "true"),
            ("a file moved out of .github", "pull_request", base, change(move), "true"),
            ("an empty diff", "pull_request", base, base, "true"),
            ("a base that is not there", "pull_request", "1" * 40, code, "true"),
            ("no base", "pull_request", "", "", "true"),
            ("a push", "push", "", "", "true"),
            ("a merge group", "merge_group", base, code, "true"),
            ("a dispatched run", "workflow_dispatch", base, code, "true")):
        got = answer(repo, event, b, sha)
        check(got == (0, f"run={want}\n"), f"P3 {what}: run={want}, got {got}")

print("FAILED" if fails else "OK")
sys.exit(1 if fails else 0)
