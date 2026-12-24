"""code-review-v5129-tests.py -- the regression tests for code-review.yml
v5.12.9 (Tenant Agent CI-queue order: a run that requests no review takes
no runner, and a skipped gate never posts the required check's name).

Every job's `if:` and the gate's `name:` are read out of the workflow file,
not copied, and evaluated by a small GitHub Actions expression evaluator
(the operators the file uses: ! == != && || ( ), property access, `.*.`,
contains, startsWith, always, success) against synthetic event payloads.
A job runs when its `if:` is true and, without a status function, every job
it needs ran (the implicit success()). Nothing runs a workflow.

  S. THE TEXT: one shared condition, verbatim, in the `if:` of scope,
     review, review-opencode and gate and in the gate's name; its label
     list is the review job's list; the review job keeps its other
     conditions; `supersede` has the draft clause; every job is covered.
  A. A `labeled` event with dept:software or ci:full runs no job (draft or
     not, GitHub or Gitea).
  B. A draft runs no job, for every event type and label.
  C. `labeled` code-review, task:ready or agent:opencode on a non-draft PR
     labelled code-review and task:ready runs scope, review and the gate.
  D. The gate's name is `Code Review (codex)` exactly when the gate runs,
     and another string otherwise, over every case.
  E. opened, synchronize, reopened and ready_for_review on a non-draft PR
     run scope and the gate.
  H. A labeled needs-owner or needs-coordinator event on a non-draft head
     re-runs the gate alone, under the required name (Tenant Agent 08:1xZ:
     a hold on an approved head must not leave the green check standing).
  N. Negative control: the v5.12.8 gate (`if: always()`, literal name)
     evaluates as running on a dept:software event, so the evaluator is
     not vacuous.

Run: python3 -I software/templates/github-actions/testdata/code-review-v5129-tests.py [workflow]
"""
import itertools
import pathlib
import re
import sys

HERE = pathlib.Path(__file__).resolve().parent
WORKFLOW = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else HERE.parent / "code-review.yml"
# v5.20.0: the version history ships beside the workflow (CHANGELOG-code-review.md);
# the header checks read the header and it, in that order.
_CL = WORKFLOW.parent / "CHANGELOG-code-review.md"
CHANGELOG = _CL.read_text().split("```text\n", 1)[-1].rsplit("```", 1)[0] if _CL.is_file() else ""
_ENV = WORKFLOW.read_text()
NON_CODE = re.search(r"\n  NON_CODE_PATHS: '([^']*)'\n", _ENV).group(1)
ROW_BRANCH = re.search(r"\n  ROW_BRANCH: '([^']*)'\n", _ENV).group(1)
TRUSTED_AUTHORS = re.search(r"\n  TRUSTED_AUTHORS: '([^']*)'\n", _ENV).group(1)
TRUSTED_PR = re.search(r"\n  TRUSTED_PR: '([^']*)'\n", _ENV).group(1)
FAILS = []
REQUIRED = "Code Review (codex)"
GH = "https://github.com"
GITEA = "https://gitea.example.test"
REPO = "o/r"
EVENTS = ("opened", "reopened", "synchronize", "labeled", "ready_for_review")
LABELS = ("code-review", "task:ready", "dept:software", "ci:full", "agent:opencode",
          "model:gpt", "effort:high", "task:in-progress", "needs-owner", "needs-coordinator")
REQUESTING = ("code-review", "task:ready", "agent:opencode", "model:gpt", "effort:high")
SHARED = """github.event.pull_request.draft != true
&& (github.event.action != 'labeled'
|| github.event.label.name == 'code-review'
|| github.event.label.name == 'task:ready'
|| startsWith(github.event.label.name, 'agent:')
|| startsWith(github.event.label.name, 'model:')
|| startsWith(github.event.label.name, 'effort:'))"""
LABEL_LIST = SHARED.split("\n", 1)[1][3:]
HOLDS = ("needs-owner", "needs-coordinator")
GATE = SHARED[:-1] + "".join(f"\n|| github.event.label.name == '{h}'" for h in HOLDS) + ")"


def fatal(msg):
    print(f"FATAL: {msg}")
    sys.exit(9)


def once(pattern, text, what):
    found = re.findall(pattern, text, re.S)
    if len(found) != 1:
        fatal(f"{what}: found {len(found)} times in {WORKFLOW.name}, want 1")
    return found[0]


def check(ok, what):
    print(("ok   " if ok else "FAIL ") + what)
    if not ok:
        FAILS.append(what)


def job(src, name):
    return once(r"\n  " + re.escape(name) + r":\n(.*?)(?=\n  [a-z][a-z0-9-]*:\n|\Z)", src, f"the job '{name}'")


def key(text, k):
    """A job-level key: a one-line value, or a `>-` block folded to one line."""
    m = re.search(r"\n    " + k + r": >-\n((?:      [^\n]*\n?)+)", "\n" + text)
    if m:
        return " ".join(line.strip() for line in m.group(1).splitlines() if line.strip())
    m = re.search(r"\n    " + k + r": ([^\n]*)", "\n" + text)
    return m.group(1).split(" #")[0].strip() if m else None


def block(text, k):
    m = re.search(r"\n    " + k + r": >-\n((?:      [^\n]*\n?)+)", "\n" + text)
    return "\n".join(line[6:] for line in m.group(1).splitlines()) if m else ""


# --- A small GitHub Actions expression evaluator -------------------------

TOKEN = re.compile(r"\s*(?:(?P<str>'(?:[^']|'')*')|(?P<num>\d+(?:\.\d+)?)|(?P<op>==|!=|&&|\|\||[!(),])"
                   r"|(?P<id>[A-Za-z_][A-Za-z0-9_-]*(?:\.(?:\*|[A-Za-z_][A-Za-z0-9_-]*))*))")


def tokenize(s):
    out, i = [], 0
    s = s.strip()
    while i < len(s):
        m = TOKEN.match(s, i)
        if not m or m.end() == i:
            raise ValueError(f"cannot read the expression at {s[i:i + 30]!r}")
        i = m.end()
        kind = m.lastgroup
        out.append((kind, m.group(kind)))
    return out


def truthy(v):
    return not (v is None or v is False or v == 0 or v == "")


def lookup(path, ctx):
    vals = [ctx]
    star = False
    for part in path.split("."):
        nxt = []
        for v in vals:
            if part == "*":
                star = True
                if isinstance(v, list):
                    nxt.extend(v)
                elif isinstance(v, dict):
                    nxt.extend(v.values())
            elif isinstance(v, dict):
                nxt.append(v.get(part))
            else:
                nxt.append(None)
        vals = nxt
    return vals if star else (vals[0] if vals else None)


def equal(a, b):
    if isinstance(a, str) and isinstance(b, str):
        return a.lower() == b.lower()
    return a == b


class Expr:
    def __init__(self, text, ctx, status):
        self.t = tokenize(text)
        self.i = 0
        self.ctx = ctx
        self.status = status
        self.used_status = False

    def peek(self):
        return self.t[self.i] if self.i < len(self.t) else (None, None)

    def take(self, want=None):
        tok = self.peek()
        if want is not None and tok[1] != want:
            raise ValueError(f"want {want!r}, got {tok!r}")
        self.i += 1
        return tok

    def run(self):
        v = self.or_()
        if self.i != len(self.t):
            raise ValueError(f"trailing tokens {self.t[self.i:]}")
        return v

    def or_(self):
        v = self.and_()
        while self.peek()[1] == "||":
            self.take()
            r = self.and_()
            v = v if truthy(v) else r
        return v

    def and_(self):
        v = self.cmp()
        while self.peek()[1] == "&&":
            self.take()
            r = self.cmp()
            v = r if truthy(v) else v
        return v

    def cmp(self):
        v = self.unary()
        while self.peek()[1] in ("==", "!="):
            op = self.take()[1]
            r = self.unary()
            v = equal(v, r) if op == "==" else not equal(v, r)
        return v

    def unary(self):
        if self.peek()[1] == "!":
            self.take()
            return not truthy(self.unary())
        return self.atom()

    def atom(self):
        kind, val = self.take()
        if val == "(":
            v = self.or_()
            self.take(")")
            return v
        if kind == "str":
            return val[1:-1].replace("''", "'")
        if kind == "num":
            return float(val)
        if kind == "id":
            if val in ("true", "false", "null"):
                return {"true": True, "false": False, "null": None}[val]
            if self.peek()[1] == "(":
                self.take("(")
                args = []
                while self.peek()[1] != ")":
                    args.append(self.or_())
                    if self.peek()[1] == ",":
                        self.take()
                self.take(")")
                return self.call(val, args)
            return lookup(val, self.ctx)
        raise ValueError(f"unexpected token {val!r}")

    def call(self, name, args):
        n = name.lower()
        # v5.13.0: the codex job's `if:` reads !cancelled(); no simulated run is cancelled.
        if n == "cancelled":
            self.used_status = True
            return False
        if n == "always":
            self.used_status = True
            return True
        if n == "success":
            self.used_status = True
            return self.status
        if n == "contains":
            hay, needle = args
            if isinstance(hay, list):
                return any(equal(h, needle) for h in hay)
            return str(needle).lower() in str(hay or "").lower()
        if n == "startswith":
            return str(args[0] or "").lower().startswith(str(args[1] or "").lower())
        raise ValueError(f"no function {name}")


def evaluate(text, ctx, status=True):
    text = text.strip()
    m = re.fullmatch(r"\$\{\{(.*)\}\}", text, re.S)
    e = Expr(m.group(1) if m else text, ctx, status)
    return e.run(), e.used_status


def job_name(text, ctx):
    """A job name: literal text, or one ${{ }} expression evaluated."""
    text = text.strip()
    return evaluate(text, ctx)[0] if re.fullmatch(r"\$\{\{(.*)\}\}", text, re.S) else text


# --- The cases ------------------------------------------------------------

def context(action, draft, labels, label=None, server=GH, state="open", agent=""):
    pr = {"number": 7, "state": state, "draft": draft, "labels": [{"name": n} for n in labels],
          "head": {"repo": {"full_name": REPO}, "sha": "a" * 40}, "base": {"ref": "main"}}
    event = {"action": action, "pull_request": pr}
    if label is not None:
        event["label"] = {"name": label}
    # v5.16.2: these cases test the local-model review with its switch on (REVIEW_GPU).
    return {"github": {"server_url": server, "repository": REPO, "event": event}, "vars": {"REVIEW_GPU": "on"},
            "needs": {"scope": {"outputs": {"skip": "false", "code": "true", "row": "true"}}, "review": {"outputs": {"agent": agent}}}}


# v5.13.0: the fold view (code-review-v5130-tests.py). On GitHub, for a head
# in this repository, the codex job carries the supersede, scope and gate
# steps and the required name; fold_ran maps its steps onto those jobs.
def _load_v5130():
    import importlib.util
    spec = importlib.util.spec_from_file_location("code_review_v5130", HERE / "code-review-v5130-tests.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


V5130 = _load_v5130()


def simulate(jobs, ctx):
    """jobs: [(id, if, needs)] in file order -> {id: ran}."""
    ran = {}
    for jid, cond, needs in jobs:
        ok_needs = all(ran.get(n, False) for n in needs)
        if cond is None:
            ran[jid] = ok_needs
        else:
            v, used = evaluate(cond, ctx, status=ok_needs)
            ran[jid] = truthy(v) and (used or ok_needs)
        # v5.13.0: needs.<job>.result, which the Gitea review `if:` reads.
        V5130.with_results(ctx, jid, ran[jid])
    # v5.13.0: the folded steps stand for the jobs they replace.
    return V5130.fold_ran(_ENV, ctx, ran, evaluate, truthy)[0]


def gate_label(gate_name, ctx):
    """v5.13.0: the required context's name: the codex job's when folded."""
    if V5130.folded_name(_ENV, ctx, evaluate) == REQUIRED:
        return REQUIRED
    return job_name(gate_name, ctx)


def cases():
    for server, action, draft in itertools.product((GH, GITEA), EVENTS, (False, True)):
        for base in ((), ("code-review", "task:ready"), ("code-review", "task:ready", "dept:software")):
            if action == "labeled":
                for lab in LABELS:
                    yield server, action, draft, tuple(sorted(set(base) | {lab})), lab
            else:
                yield server, action, draft, base, None


def main():
    if not WORKFLOW.is_file():
        fatal(f"no workflow at {WORKFLOW}")
    src = WORKFLOW.read_text()
    once(r"^# code-review-template: (v5\.12\.(9|\d\d)|v5\.(1[3-9]|[2-9]\d)\.\d+)\b", src, "a version at or above v5.12.9")
    body = src.split("\njobs:\n", 1)[1]
    ids = re.findall(r"\n  ([a-z][a-z0-9-]*):\n", "\n" + body)
    texts = {j: job(src, j) for j in ids}
    jobs = []
    for j in ids:
        needs = key(texts[j], "needs") or ""
        needs = [n.strip() for n in needs.strip("[]").split(",") if n.strip()]
        jobs.append((j, key(texts[j], "if"), needs))
    gate_name = key(texts["gate"], "name")
    # v5.12.10: the gate runs on every non-draft event (Codex's P1 on
    # trusted-firmware #653); its checks here (S3, S4, A, D, D1, H) are
    # superseded by code-review-v51210-tests.py and apply only below it.
    v5129 = re.search(r"^# code-review-template: v5\.12\.9\b", src, re.M) is not None
    gate_check = check if v5129 else (lambda ok, what: print("skip " + what + " (v5.12.10: code-review-v51210-tests.py)"))

    # S. The text.
    # v5.14.0: and the merge queue job.
    known = ["supersede", "scope", "review", "review-opencode", "gate"]
    if re.search(r"^# code-review-template: v5\.(1[4-9]|[2-9]\d)\.\d+\b", src, re.M) is not None:
        known.append("queue")
    # v5.19.0: the codex runner probe before the codex job, the hosted
    # required check for an absent runner last.
    if re.search(r"^# code-review-template: v5\.(19|[2-9]\d)\.\d+\b", src, re.M) is not None:
        known = known[:2] + ["runner"] + known[2:] + ["norunner"]
    # v5.20.3: the API-only status job of the codex review, before the queue job.
    if re.search(r"^# code-review-template: v5\.(20\.([3-9]|\d\d)|2[1-9]\.\d+|[3-9]\d\.\d+)\b", src, re.M) is not None:
        known.insert(known.index("queue"), "review-status")
    check(ids == known, f"S1 the jobs are the known ({ids})")
    # v5.12.11 (ruling 1079): scope runs on every non-draft event the gate
    # runs on; its shared-condition check is superseded by
    # code-review-v51211-tests.py and applies only below it.
    v51211 = re.search(r"^# code-review-template: v5\.12\.(9|10)\b", src, re.M) is None
    scope_check = check if not v51211 else (lambda ok, what: print("skip " + what + " (v5.12.11: code-review-v51211-tests.py)"))
    # v5.13.0: the review job's `if:` keeps v5.12.9's on Gitea, after
    # needs.scope.result (code-review-v5130-tests.py checks the GitHub half).
    v5130 = re.search(r"^# code-review-template: v5\.12\.", src, re.M) is None
    for j in ("scope", "review", "review-opencode"):
        if j == "review" and v5130:
            check("(needs.scope.result == 'success'\n&& " + SHARED + "\n&& " in block(texts[j], "if"),
                  f"S2 {j}'s Gitea half starts with the shared condition")
            continue
        (scope_check if j == "scope" else check)(
            block(texts[j], "if").startswith(SHARED + "\n&& "), f"S2 {j}'s if starts with the shared condition")
    gate_check(block(texts["gate"], "if") == "always() && (\n" + GATE + "\n)", "S3 the gate's if is always() && (the shared condition plus the hold labels)")
    gate_check(block(texts["gate"], "name") == "${{ (\n" + GATE + "\n) && 'Code Review (codex)' || 'Code Review (not requested)' }}",
          "S4 the gate's name is the shared condition's expression")
    check(re.search(r"\n    name: [^>\n]*Code Review \(codex\)", src) is None, "S5 no job has the literal required name")
    rv = block(texts["review"], "if")
    check(rv.count(LABEL_LIST) == 2, "S6 the shared label list is the review job's own list, verbatim")
    for kept in ("github.event.pull_request.state == 'open'",
                 "contains(github.event.pull_request.labels.*.name, 'code-review')",
                 "contains(github.event.pull_request.labels.*.name, 'task:ready')",
                 "!contains(github.event.pull_request.labels.*.name, 'task:in-progress')",
                 "github.event.pull_request.head.repo.full_name == github.repository",
                 "needs.scope.outputs.skip != 'true'"):
        check(kept in rv, f"S7 the review keeps `{kept}`")
    # v5.15.0 lifted the forge fence: review-opencode runs on GitHub too.
    # v5.17.0: the GPU review runs first, on every route (code-review-v5170-tests.py).
    check(re.search(r"^# code-review-template: v5\.(1[7-9]|[2-9]\d)\.\d+\b", src, re.M) is not None or
          "needs.review.outputs.agent == 'opencode'" in block(texts["review-opencode"], "if"),
          "S8 review-opencode keeps its route condition")
    check("github.event.pull_request.draft != true" in block(texts["supersede"], "if"), "S9 supersede has the draft clause")
    check("\n# v5.12.9 (2026-11-21" in src + CHANGELOG and "Code Review (not requested)" in (src.split("\njobs:\n")[0] + "\n" + CHANGELOG).replace("\n# ", " "),
          "S10 the header has the v5.12.9 entry and names the skipped gate's name")

    # A, B, C, D, E over every case.
    a_bad, b_bad, c_bad, d_bad, e_bad, h_bad, n = [], [], [], [], [], [], 0
    for server, action, draft, labels, lab in cases():
        ctx = context(action, draft, labels, lab, server, agent="opencode" if lab == "agent:opencode" else "")
        ran = simulate(jobs, ctx)
        name = gate_label(gate_name, ctx)
        n += 1
        tag = f"{server.split('//')[1]} {action} draft={draft} label={lab} labels={','.join(labels)}"
        if action == "labeled" and lab in ("dept:software", "ci:full") and any(ran.values()):
            a_bad.append(tag)
        if draft and any(ran.values()):
            b_bad.append(tag)
        if (action == "labeled" and lab in ("code-review", "task:ready", "agent:opencode") and not draft
                and "dept:software" not in labels and {"code-review", "task:ready"} <= set(labels)
                and not all(ran[j] for j in ("scope", "review", "gate"))):
            c_bad.append(tag)
        if (name == REQUIRED) != ran["gate"] or not isinstance(name, str) or not name:
            d_bad.append(f"{tag}: gate ran={ran['gate']} name={name!r}")
        if action != "labeled" and not draft and not (ran["scope"] and ran["gate"]):
            e_bad.append(tag)
        if (action == "labeled" and lab in HOLDS and not draft
                and not (ran["gate"] and name == REQUIRED and not ran["scope"] and not ran["review"])):
            h_bad.append(tag)
    gate_check(not a_bad, f"A labeled dept:software or ci:full runs no job ({len(a_bad)} bad: {a_bad[:2]})")
    check(not b_bad, f"B a draft runs no job on any event ({len(b_bad)} bad: {b_bad[:2]})")
    check(not c_bad, f"C labeled code-review/task:ready/agent:opencode runs scope, review, gate ({len(c_bad)} bad: {c_bad[:2]})")
    gate_check(not d_bad, f"D the gate is named {REQUIRED} exactly when it runs ({len(d_bad)} bad: {d_bad[:2]})")
    check(not e_bad, f"E opened/synchronize/reopened/ready_for_review on a non-draft run scope and gate ({len(e_bad)} bad: {e_bad[:2]})")
    gate_check(not h_bad, f"H labeled needs-owner/needs-coordinator on a non-draft re-runs the gate alone, as {REQUIRED} ({len(h_bad)} bad: {h_bad[:2]})")
    print(f"     ({n} cases)")

    # Spot checks on the evaluated values.
    ctx = context("labeled", False, ("code-review", "task:ready", "dept:software"), "dept:software")
    gate_check(gate_label(gate_name, ctx) == "Code Review (not requested)", "D1 a dept:software event's gate is `Code Review (not requested)`")
    ctx = context("labeled", False, ("code-review", "task:ready"), "code-review")
    check(gate_label(gate_name, ctx) == REQUIRED, "D2 a code-review event's gate is `Code Review (codex)`")
    ctx = context("synchronize", True, ("code-review", "task:ready"))
    ran = simulate(jobs, ctx)
    check(not ran["supersede"] and gate_label(gate_name, ctx) != REQUIRED, "D3 a draft's push: no supersede, no required name")
    ctx = context("synchronize", False, ("code-review", "task:ready"))
    check(simulate(jobs, ctx)["supersede"], "E1 a non-draft push on GitHub still runs supersede")
    ctx = context("labeled", False, ("code-review", "task:ready"), "agent:opencode", GITEA, agent="opencode")
    # v5.20.0 (ruling 1900): no GPU job without the route's allowlisted review:gpu or review:opencode; Gitea has no route.
    check(not simulate(jobs, ctx)["review-opencode"], "C1 agent:opencode on Gitea runs no review-opencode (ruling 1900)")

    ctx = context("labeled", False, ("code-review", "task:ready", "needs-owner"), "needs-owner")
    check(simulate(jobs, ctx)["gate"] and gate_label(gate_name, ctx) == REQUIRED, "H1 a hold on an approved head re-runs `Code Review (codex)`")
    ctx = context("labeled", True, ("needs-coordinator",), "needs-coordinator")
    check(not any(simulate(jobs, ctx).values()), "H2 a hold on a draft runs no job")

    # N. Negative control: the v5.12.8 gate would run (and be the required
    # name) on a dept:software event.
    old = [(j, "always()" if j == "gate" else c, nd) for j, c, nd in jobs]
    ctx = context("labeled", False, ("code-review", "task:ready", "dept:software"), "dept:software")
    check(simulate(old, ctx)["gate"], "N1 the evaluator sees v5.12.8's `if: always()` gate run on dept:software")
    check(evaluate("a.b == 'X' && !contains(a.l.*.n, 'y')", {"a": {"b": "x", "l": [{"n": "Y"}]}})[0] is False,
          "N2 the evaluator: case-insensitive ==, contains over .*.")

    print(f"{'ALL PASS' if not FAILS else f'{len(FAILS)} FAILED'}")
    sys.exit(1 if FAILS else 0)


main()
