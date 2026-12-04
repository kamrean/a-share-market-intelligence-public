"""Check the staged P4LIVENEWS candidate and its six-source probe approvals."""

import argparse
from contextlib import contextmanager
import hashlib
import importlib
import importlib.util
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tomllib
import uuid


CI_REFUSAL = "--ci is not runtime authorization"


def _in_ci(ci):
    return bool(ci or "CI" in os.environ or "GITHUB_ACTIONS" in os.environ)


def _parse_args(argv):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("check", "snapshot", "preprobe", "observe", "gate"):
        command = commands.add_parser(name, allow_abbrev=False)
        command.add_argument("--ci", action="store_true")
        if name == "observe":
            command.add_argument("--allow-network", action="store_true")
            command.add_argument("--max-attempts-this-run", type=int, default=5)
            command.add_argument("--source", action="append")
    return parser.parse_args(argv)


def _runtime_refusal(args):
    if args.command in ("observe", "preprobe") and _in_ci(args.ci):
        return CI_REFUSAL
    if args.command == "observe" and not args.allow_network:
        return "observe requires --allow-network"
    return None


if __name__ == "__main__":
    _cli_args = _parse_args(None)
    _refusal = _runtime_refusal(_cli_args)
    if _refusal:
        print(f"BLOCK: {_refusal}", file=sys.stderr)
        raise SystemExit(1)


@contextmanager
def _source_imports():
    # A regular file as cache prefix also prevents reads of stale bytecode.
    prefix, dont_write = sys.pycache_prefix, sys.dont_write_bytecode
    sys.pycache_prefix, sys.dont_write_bytecode = str(Path(__file__).resolve()), True
    try:
        yield
    finally:
        sys.pycache_prefix, sys.dont_write_bytecode = prefix, dont_write


with _source_imports():
    _spec = importlib.util.spec_from_file_location(
        "_p4livenews_governance_helpers", Path(__file__).with_name("governance_news.py"))
    n = importlib.util.module_from_spec(_spec)
    _spec.loader.exec_module(n)

g = n.g
exact, require = g.exact, g.require
ROOT = Path(__file__).resolve().parents[1]
BASE = "ae53521b9273d1bd74f8b17dd2730470b324820d"
BRANCH = "stage6-live-news-probe"
PACKAGE = "P4LIVENEWS"
CONTRACT = "contracts/p4livenews_probe.toml"
PLANNING_PATHS = ("AGENTS.md", "START_CONSTRUCTION_PROMPT.md", CONTRACT)
PLANNING_SNAPSHOT = "22d0de1a30fd1f7966f6daa9fb21d4388e17a8b5b4e217ec3b38754d3daa95d9"
CONTRACT_SHA256 = "6ec78913ad8c174a0614bd1f995dc585f1d84e59d62f16ae49afcc302de0190d"
ENTRY_AGENT_ID = "01a23bb5-4af8-7c11-b887-55448ebc9a25"
OPERATION_ID = "p4livenews-6source-probe-20261203-v1"
WORKFLOW = ".github/workflows/governance.yml"
ENTRY = "docs/reviews/p4livenews-entry.json"
VALIDATION = "docs/reviews/p4livenews-validation.json"
REVIEW = "docs/reviews/p4livenews-review.json"
PRE_RELEASE = "docs/reviews/p4livenews-preprobe-release.json"
OBSERVATION = "docs/evidence/p4livenews-observation.json"
RELEASE = "docs/reviews/p4livenews-release.json"
RECEIPTS = (VALIDATION, REVIEW, PRE_RELEASE, OBSERVATION, RELEASE)
PREPROBE_READY = "PREPROBE_READY"
MINIMA = {"product_total": 1128, "governance_total": 131, "focused_product": 51}


def _planning(contents):
    exact(g.snapshot_for_paths(contents, PLANNING_PATHS)[0], PLANNING_SNAPSHOT,
          "frozen planning snapshot")
    exact(g.sha256(contents[CONTRACT]), CONTRACT_SHA256, "audited contract")
    plan = tomllib.loads(contents[CONTRACT])
    n._expect_fields(plan, {
        "base": BASE, "branch": BRANCH, "package": PACKAGE, "tier": "D",
        "human_merge_required": True, "auto_merge_allowed": False, "repair_limit": 1,
        "planning": list(PLANNING_PATHS), "attestations": list(RECEIPTS),
    }, "contract")
    n._expect_fields(plan["operation"], {
        "id": OPERATION_ID, "per_source_max_attempts": 5, "max_total_requests": 30,
        "redirect": False, "paid": False, "requires_registration": False,
        "requires_key": False, "persist_payload": False, "require_abandoned_root_cause": True,
    }, "operation")
    exact(g.parse_json(contents[ENTRY]), {
        "schema_version": 1, "package": PACKAGE, "role": "entry_and_prompt_auditor",
        "agent_id": ENTRY_AGENT_ID, "verdict": "PASS", "read_only": True,
        "planning_snapshot": PLANNING_SNAPSHOT, "contract_sha256": CONTRACT_SHA256,
        "runtime_authority": False,
    }, "entry and prompt receipt")
    return plan


def _baseline(root):
    files = {}
    for row in g.git_paths(g.git(root, "ls-tree", "-r", "-z", BASE)):
        meta, separator, name = row.partition("\t")
        fields = meta.split()
        require(separator and len(fields) == 3 and fields[:2] == ["100644", "blob"]
                and name not in files, "invalid PR22 baseline tree")
        files[name] = fields[2]
    require(files, "empty PR22 baseline tree")
    return files


def _workflow(original, candidate):
    for command in ("check", "snapshot", "gate"):
        old = f"        run: python tools/governance_p4multi.py {command} --ci\n"
        exact(original.count(old), 1, "baseline offline command occurrence")
        original = original.replace(old, old.replace("governance_p4multi", "governance_p4livenews"))
    exact(candidate, original, "workflow: only three offline command switches allowed")


def check(root=ROOT, *, ci=False, released=False):
    root = Path(root).resolve()
    contents, blobs = {}, {}

    def read(name):
        path = g.safe_path(root, name)
        require(path.is_file(), f"missing required file: {name}")
        require(os.name == "nt" or not path.stat().st_mode & stat.S_IEXEC,
                f"unexpected executable file: {name}")
        data = path.read_bytes()
        require(b"\r" not in data, f"expected LF bytes: {name}")
        contents[name] = data.decode("utf-8")
        g.scan_secrets(name, contents[name])
        blobs[name] = hashlib.sha1(f"blob {len(data)}\0".encode("ascii") + data,
                                   usedforsecurity=False).hexdigest()

    for name in (*PLANNING_PATHS, ENTRY):
        read(name)
    plan = _planning(contents)
    baseline = _baseline(root)
    mutable, additions = set(plan["mutable"]), set(plan["additions"])
    require(mutable <= baseline.keys() and not additions & baseline.keys()
            and {ENTRY, *RECEIPTS} <= additions, "allowlist differs from PR22 tree")
    allowed = baseline.keys() | additions
    complete = released or ci
    for name in sorted(allowed - contents.keys()):
        if name in RECEIPTS and not complete and not g.safe_path(root, name).exists():
            continue
        read(name)
    changed = g.inspect_git(root, ci=ci, contents=contents, complete_index=complete,
                            baseline=BASE, branch=BRANCH, allowed=allowed, immutable_hashes={})
    require(set(changed) <= mutable | additions, "change outside P4LIVENEWS contract")
    exact(g.read_index(root, allowed=allowed), blobs, "raw worktree and staged bytes")
    for row in g.git_paths(g.git(root, "ls-files", "--stage", "-z")):
        require(row.startswith("100644 "), "unexpected index file mode")
    for name in sorted(baseline.keys() - mutable):
        exact(blobs[name], baseline[name], f"immutable PR22 path: {name}")
    _workflow(g.git_raw(root, "cat-file", "blob", baseline[WORKFLOW]).decode("utf-8"),
              contents[WORKFLOW])
    protected = sorted(allowed - set(RECEIPTS))
    digest, hashes = g.snapshot_for_paths(contents, protected)
    return contents, {
        "package": PACKAGE, "base": BASE, "branch": BRANCH, "snapshot_id": digest,
        "planning_snapshot": PLANNING_SNAPSHOT, "contract_sha256": CONTRACT_SHA256,
        "protected_file_hashes": hashes, "paths": sorted(set(changed) - set(RECEIPTS)),
    }


def _receipt(contents, path, snapshot_id, role, verdict, *, variable=(), **details):
    record = n._parse_receipt(contents, path)
    expected = {"schema_version": 1, "package": PACKAGE, "snapshot_id": snapshot_id,
                "role": role, "verdict": verdict, **details}
    g.keys(record, (*expected, *variable), role)
    n._expect_fields(record, expected, role)
    return record


def validate_preprobe_chain(contents, snapshot_id):
    results = _receipt(contents, VALIDATION, snapshot_id, "builder_validation", "PASS",
                       variable=(*MINIMA, "product_skips"), agent_id="coordinator",
                       offline=True, source_requests=0, dated_run_count=0)
    for field, minimum in MINIMA.items():
        require(type(results[field]) is int and results[field] >= minimum, f"invalid {field}")
    skips = results["product_skips"]
    require(type(skips) is int and 0 <= skips <= 1, "unexpected product skips")
    review = _receipt(contents, REVIEW, snapshot_id, "reviewer", "PASS", variable=("agent_id",),
                      read_only=True, findings=[], validation_sha256=g.sha256(contents[VALIDATION]))
    pre_release = _receipt(contents, PRE_RELEASE, snapshot_id, "preprobe_release_checker",
                           PREPROBE_READY, variable=("agent_id",), read_only=True,
                           per_source_max_attempts=5, max_total_requests=30,
                           review_sha256=g.sha256(contents[REVIEW]))
    actors = [n._agent_id(actor) for actor in (ENTRY_AGENT_ID, review["agent_id"],
                                                pre_release["agent_id"])]
    require(len(set(actors)) == 3, "entry, reviewer and pre-probe release must be independent")
    return actors[1], actors[2]


@contextmanager
def _load_fetch_module(root):
    """Load relative imports from this checkout, including during nested preprobe calls."""
    package_path = g.safe_path(root, "market_intelligence/__init__.py")
    fetch_path = g.safe_path(root, "market_intelligence/multi_source_fetch.py")
    namespace = "_p4livenews_fetch_" + uuid.uuid4().hex
    spec = importlib.util.spec_from_file_location(
        namespace, package_path, submodule_search_locations=[str(package_path.parent)])
    require(spec is not None and spec.loader is not None, "fetch package unavailable")
    package = importlib.util.module_from_spec(spec)
    sys.modules[namespace] = package
    try:
        with _source_imports():
            spec.loader.exec_module(package)
            module = importlib.import_module(namespace + ".multi_source_fetch")
            exact(Path(module.__file__).resolve(), fetch_path, "current fetch module")
            yield module
    finally:
        for name in tuple(sys.modules):
            if name == namespace or name.startswith(namespace + "."):
                del sys.modules[name]


def preprobe(root=ROOT, *, ci=False):
    require(not _in_ci(ci), CI_REFUSAL)
    exact(g.git(root, "rev-parse", "--verify", "HEAD").strip(), BASE, "original base HEAD")
    contents, snap = check(root)
    require(RELEASE not in contents, "final release already exists")
    snapshot_id = snap["snapshot_id"]
    validate_preprobe_chain(contents, snapshot_id)
    if OBSERVATION in contents:
        observation = g.parse_json(contents[OBSERVATION])
        with _load_fetch_module(root) as mod:
            mod.validate_observation(observation, snapshot_id, terminal=False)
        require(observation["status"] != "COMPLETED", "observation already completed")
    return snapshot_id


def observe(root=ROOT, *, ci=False, allow_network=False, max_attempts_this_run=5, sources=None):
    require(not _in_ci(ci), CI_REFUSAL)
    require(allow_network is True, "observe requires --allow-network")
    root = Path(root).resolve()
    require(root == ROOT, "observe requires the canonical checkout")
    initial_snap = preprobe(root)
    with _load_fetch_module(root) as mod:
        observation = mod.run_live_probe(
            None, snapshot_id=initial_snap, allow_network=True,
            max_attempts_per_source_this_run=max_attempts_this_run,
            sources=tuple(sources) if sources else mod.SOURCES)
    print(json.dumps(observation, sort_keys=True, allow_nan=False))


def validate_final_receipts(root, contents, snapshot_id):
    rev_id, pre_id = validate_preprobe_chain(contents, snapshot_id)
    observation = n._parse_receipt(contents, OBSERVATION)
    with _load_fetch_module(root) as mod:
        mod.validate_observation(observation, snapshot_id, terminal=True)
    exact(observation["status"], "COMPLETED", "terminal observation")
    release = _receipt(contents, RELEASE, snapshot_id, "release_checker", g.LOCAL_RELEASE,
                       variable=("agent_id",), read_only=True, human_merge_required=True,
                       runtime_authority=False, remote_ci="NOT_RUN_AT_SNAPSHOT",
                       preprobe_sha256=g.sha256(contents[PRE_RELEASE]),
                       observation_sha256=g.sha256(contents[OBSERVATION]))
    release_id = n._agent_id(release["agent_id"])
    require(len({ENTRY_AGENT_ID, rev_id, pre_id, release_id}) == 4,
            "entry, reviewer, pre-probe and final release must be independent")


def gate(root=ROOT, *, ci=False):
    contents, snap = check(root, ci=ci, released=True)
    validate_final_receipts(root, contents, snap["snapshot_id"])
    return g.LOCAL_RELEASE


def _run(args, root):
    if args.command == "observe":
        try:
            observe(root, ci=args.ci, allow_network=args.allow_network,
                    max_attempts_this_run=args.max_attempts_this_run, sources=args.source)
        except (Exception, KeyboardInterrupt, SystemExit):
            # Transport failures must never publish raw upstream or journal details.
            print("BLOCK", file=sys.stderr)
            return 1
        return 0
    try:
        if args.command == "preprobe":
            preprobe(root, ci=args.ci)
            print(PREPROBE_READY)
        elif args.command == "gate":
            print(gate(root, ci=args.ci))
        else:
            _, snap = check(root, ci=args.ci)
            print(json.dumps(snap, sort_keys=True, indent=2) if args.command == "snapshot"
                  else "PASS (P4LIVENEWS offline scope)")
    except (ValueError, OSError, RuntimeError, KeyError, TypeError, ImportError,
            subprocess.SubprocessError) as exc:
        print(f"BLOCK: {exc}", file=sys.stderr)
        return 1
    return 0


def main(argv=None, *, root=ROOT):
    args = _parse_args(argv)
    refusal = _runtime_refusal(args)
    if refusal:
        print(f"BLOCK: {refusal}", file=sys.stderr)
        return 1
    return _run(args, root)


if __name__ == "__main__":
    raise SystemExit(_run(_cli_args, ROOT))
