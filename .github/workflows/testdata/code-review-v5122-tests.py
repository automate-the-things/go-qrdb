#!/usr/bin/env python3
"""code-review-v5122-tests.py -- the regression tests for code-review.yml
v5.12.2 (go-trusted-platform's 4 to 7 runs per PR head; Codex's P1s on the
v5.12.1 rollout PRs go-xkms #2251, go-quicbaas #2515 and trusted-firmware
#578).

It reuses code-review-v5121-tests.py's harness (the workflow parser and the
fake forge); the code under test is read out of the workflow file. Each
marker must be found exactly once, or the test stops with FATAL (exit 9).
Nothing reaches the network.

  C. ONE REVIEW AND ONE GATE PER HEAD. The review job's concurrency group is
     the PR and its head on both forges (no run id, no forge switch), and
     waits (cancel-in-progress false); the gate has its own group on the PR
     and head and cancels an older run (cancel-in-progress true); the two
     groups differ. v5.12.3: the scope job has no group, so an unrelated
     event never cancels a requested review's guard.
  H. A SUCCESSFUL ROUND ENDS THE COORDINATOR HOLD. The posting step, run
     under bash, takes needs-coordinator off when it files APPROVED, and
     not when it files REQUEST_CHANGES.
  F. A SCOPE JOB THAT DID NOT FINISH IS NOT A PASS. The gate, run end to end,
     fails a code change with an approval of the head when the scope job
     failed or was cancelled, and passes it when the scope job succeeded or
     was skipped.

Run: python3 -I software/templates/github-actions/testdata/code-review-v5122-tests.py [workflow]
"""
import importlib.util
import pathlib
import re
import subprocess
import sys

HERE = pathlib.Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("v5121", HERE / "code-review-v5121-tests.py")
h = importlib.util.module_from_spec(spec)
sys.argv[0] = str(HERE / "code-review-v5121-tests.py")
spec.loader.exec_module(h)


def group(job_text, what):
    """The job's concurrency group expression and its cancel-in-progress."""
    m = re.search(r"\n    concurrency:\n      group: (.*?)\n      cancel-in-progress: (true|false)\n", job_text, re.S)
    if not m:
        return None, None
    # v5.13.0: the review group is a folded `>-` block (its gate-codex-
    # infix); join it to one expression as YAML folds it.
    g = m.group(1)
    if g.startswith(">-\n"):
        g = " ".join(l.strip() for l in g[3:].splitlines())
    return g, m.group(2)


def main():
    src = h.WORKFLOW.read_text()
    review, gate = h.job(src, "review"), h.job(src, "gate")
    scope = h.job(src, "scope")

    # C
    rg, rc = group(review, "review")
    check = h.check
    # v5.13.0: the review group reads server_url once, for the GitHub-only
    # gate-codex- infix of a labeled event that requests no review
    # (code-review-v5130-tests.py evaluates it); the PR and head stay the
    # group on both forges.
    check(rg is not None and "github.run_id" not in rg and rg.count("server_url") <= 1
          and "github.event.pull_request.number" in rg and "github.event.pull_request.head.sha" in rg
          and rc == "false",
          "C1 the review group is the PR and head on both forges, no run id, and waits")
    sg, sc = group(scope, "scope")
    # v5.12.3 (Codex P1 on go-xkms #2251): a cancelled scope job skipped its
    # run's requested review, so the scope job has no group at all.
    check(sg is None and "\n    concurrency:" not in scope,
          "C2 the scope job has no concurrency group, so no event cancels a requested review's guard")
    gg, gc = group(gate, "gate")
    check(gg is not None and "github.event.pull_request.head.sha" in gg and gc == "true",
          "C3 the gate has a PR-and-head group and cancels an older run")
    prefixes = [re.search(r"format\('([^{']*)", g or "") for g in (rg, gg)]
    names = [p.group(1) if p else None for p in prefixes]
    check(None not in names and len(set(names)) == 2, f"C4 the review and gate groups differ ({names})")

    # H
    post = h.step(review, "Post the verdict")
    m = re.search(r"\n(          if \[ \"\$OWNER_RESUME\" = label \]; then\n            relabel \"\" owner-resume\n.*?)\n\n      # ",
                  post + "\n\n      # ", re.S)
    if not m:
        h.fatal("the posting step's tail")
    tail = "\n".join(line[10:] for line in m.group(1).split("\n")) + "\n"

    def posting(event):
        script = "set -euo pipefail\nrelabel() { echo \"relabel add=[$1] drop=[$2]\"; }\n" + tail
        out = subprocess.run(["bash", "-c", script], capture_output=True, text=True, check=False,
                             env={"PATH": "/usr/bin:/bin", "OWNER_RESUME": "", "PR_NUM": "7", "ROUND": "3",
                                  "event": event, "EVENT_SHA": h.HEAD, "REVIEWER": h.REVIEWER})
        if out.returncode != 0:
            h.fatal(f"posting tail exit {out.returncode}: {out.stderr.strip()}")
        return re.findall(r"drop=\[([^\]]*)\]", out.stdout)

    check(posting("APPROVED") == ["needs-coordinator"], "H1 an APPROVED verdict takes needs-coordinator off")
    check(posting("REQUEST_CHANGES") == [], "H2 a REQUEST_CHANGES verdict leaves it on")

    # F
    code = ["pkg/x.go"]
    ok, log = h.run_gate(src, code, scope_result="failure")
    check(not ok and "scope job" in log, "F1 code, approved, scope job failed: fails")
    ok, log = h.run_gate(src, code, scope_result="cancelled")
    check(not ok and "scope job" in log, "F2 code, approved, scope job cancelled: fails")
    ok, log = h.run_gate(src, code, scope_result="success")
    check(ok, "F3 code, approved, scope job succeeded: passes")
    ok, log = h.run_gate(src, code, scope_result="skipped")
    check(ok, "F4 code, approved, scope job skipped (a closed PR's event): passes")

    if h.FAILS:
        print(f"{len(h.FAILS)} FAILED")
        sys.exit(1)
    print("all passed")


if __name__ == "__main__":
    main()
