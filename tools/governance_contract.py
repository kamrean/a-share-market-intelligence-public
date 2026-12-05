"""Validate a pinned Tier-D contract, its staged snapshot and its approval ledger."""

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


DEFAULT_CONTRACT = "contracts/p4firstdata_daily.toml"
CI_REFUSAL = "--ci is not runtime authorization"


def _in_ci(ci):
    return bool(ci or "CI" in os.environ or "GITHUB_ACTIONS" in os.environ)


class _Parser(argparse.ArgumentParser):
    def error(self, message):
        # argparse normally echoes rejected arguments, including credential values.
        for option in ("--api-key", "--journal"):
            if option in message:
                super().error(f"unrecognized arguments: {option}")
        super().error("invalid command or arguments")


def _parse_args(argv):
    parser = _Parser(description=__doc__, allow_abbrev=False)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("check", "snapshot", "preprobe", "observe", "gate"):
        command = commands.add_parser(name, allow_abbrev=False)
        command.add_argument("--contract", default=DEFAULT_CONTRACT)
        command.add_argument("--ci", action="store_true")
        if name == "observe":
            command.add_argument("--allow-network", action="store_true")
    return parser.parse_args(argv)


def _runtime_refusal(command, ci, allow_network=False):
    if command in ("observe", "preprobe"):
        if _in_ci(ci):
            return CI_REFUSAL
        if command == "observe" and allow_network is not True:
            return "observe requires --allow-network"
        if "SSLKEYLOGFILE" in os.environ:
            return "TLS key logging is forbidden"
    return None


def _cli_refused(args):
    reason = _runtime_refusal(args.command, args.ci, getattr(args, "allow_network", False))
    if reason:
        print(f"BLOCK: {reason}", file=sys.stderr)
    return bool(reason)


if __name__ == "__main__":
    _args = _parse_args(None)
    if _cli_refused(_args):
        raise SystemExit(1)


ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ".github/workflows/governance.yml"
PINNED_PACKAGES = {
    DEFAULT_CONTRACT: {
        "base": "7413f1b988f1ec3648d1dc792f3d51f4279683e4",
        "branch": "stage7-first-daily-live",
        "package": "P4FIRSTDATA",
        "planning_snapshot": "518201468419e5f5c4e4a2da02c4d8368cf7ab935c752c73b8bc1075eda1c052",
        "contract_sha256": "dcbbc786c290ac9144aa946f2d81f7d21fec7e296c9ce1259f22a9d09f429532",
        "entry_agent_id": "01a2424b-ac2e-7f31-82f3-21f5b8b9b741",
        "ledger_path": "docs/reviews/p4firstdata-ledger.json",
        "observation_path": "docs/evidence/p4firstdata-observation.json",
        "runner_module": "market_intelligence/daily_live.py",
        "run_method": "run_first_daily",
        "old_workflow_tool": "tools/governance_p4livenews.py",
        "budgets": {"max_total_requests": 9, "final_retry_per_source_max_attempts": 1},
        "operation_flags": {"redirect": False, "paid": False, "persist_raw_payload_in_git": False,
                            "product_model_enabled": False, "telegram_delivery_enabled": False},
        "validation_minima": {"focused_product": 31, "product_total": 1159, "governance_total": 152},
    },
}


@contextmanager
def _source_imports():
    # A regular file cannot hold a cache tree. Always load the checked Python source.
    prefix, dont_write = sys.pycache_prefix, sys.dont_write_bytecode
    sys.pycache_prefix, sys.dont_write_bytecode = str(Path(__file__).resolve()), True
    try:
        yield
    finally:
        sys.pycache_prefix, sys.dont_write_bytecode = prefix, dont_write


with _source_imports():
    _helper = importlib.util.spec_from_file_location(
        "_contract_governance_helpers", Path(__file__).with_name("governance.py"))
    g = importlib.util.module_from_spec(_helper)
    _helper.loader.exec_module(g)

exact, require = g.exact, g.require


def _git_raw(root, *args, input_bytes=None):
    # The historical helper copies the entire process environment. Only this private
    # instance uses an offline Git transport and an allowlist of non-secret variables.
    names = ("PATH", "SYSTEMROOT", "WINDIR", "TEMP", "TMP", "HOME", "USERPROFILE", "LANG")
    env = {name: os.environ[name] for name in names if name in os.environ}
    env.update(GIT_NO_LAZY_FETCH="1", GIT_ALLOW_PROTOCOL="file", GIT_OPTIONAL_LOCKS="0",
               GIT_NO_REPLACE_OBJECTS="1", GIT_TERMINAL_PROMPT="0")
    # Preserve an operator's exact checkout trust in managed worktrees. Forward no
    # other injected Git settings or values, including wildcard directory grants.
    config = ["-c", "core.fsmonitor=false"]
    for index in range(int(os.environ.get("GIT_CONFIG_COUNT", "0"))):
        key = os.environ.get(f"GIT_CONFIG_KEY_{index}")
        if key is None:
            break
        if key == "safe.directory" and os.environ.get(f"GIT_CONFIG_VALUE_{index}") in (
                str(ROOT), ROOT.as_posix()):
            config.extend(("-c", f"safe.directory={ROOT.as_posix()}"))
            break
    result = subprocess.run(["git", *config, "-C", str(root), *args],
                            input=input_bytes, capture_output=True, env=env)
    require(result.returncode == 0, f"Git {args[0]} failed ({result.returncode})")
    return result.stdout


g.git_raw = _git_raw


def _package(contract_path):
    require(contract_path in PINNED_PACKAGES, "unregistered contract")
    return PINNED_PACKAGES[contract_path]


def canonical_sha256(obj):
    return g.sha256(json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False))


def _fields(record, expected, label):
    require(type(record) is dict, f"{label}: expected an object")
    for key, value in expected.items():
        exact(record.get(key), value, f"{label}.{key}")


def _ledger(contents, spec):
    path = spec["ledger_path"]
    require(path in contents, "missing entry ledger")
    ledger = g.parse_json(contents[path])
    g.keys(ledger, ("schema_version", "package", "entry", "validation", "review",
                    "preprobe_release", "release"), "ledger")
    _fields(ledger, {"schema_version": 1, "package": spec["package"]}, "ledger")
    exact(ledger["entry"], {
        "role": "entry_and_prompt_auditor", "agent_id": spec["entry_agent_id"], "verdict": "PASS",
        "read_only": True, "planning_snapshot": spec["planning_snapshot"],
        "contract_sha256": spec["contract_sha256"], "runtime_authority": False,
    }, "entry")
    return ledger


def _baseline(root, base):
    files = {}
    for row in g.git_paths(g.git(root, "ls-tree", "-r", "-z", base)):
        meta, separator, name = row.partition("\t")
        fields = meta.split()
        require(separator and len(fields) == 3 and fields[:2] == ["100644", "blob"]
                and name not in files, "invalid baseline tree")
        files[name] = fields[2]
    require(files, "empty baseline tree")
    return files


def _workflow(original, candidate, *, contract_path, spec):
    old_tool = spec["old_workflow_tool"]
    prior = spec.get("old_workflow_contract")
    selector = f" --contract {prior}" if prior else ""
    for cmd in ("check", "snapshot", "gate"):
        old = f"        run: python {old_tool} {cmd}{selector} --ci\n"
        new = f"        run: python tools/governance_contract.py {cmd} --contract {contract_path} --ci\n"
        exact(original.count(old), 1, "baseline workflow command")
        original = original.replace(old, new)
    exact(candidate, original, "workflow outside the three offline command switches")


def check(root=ROOT, *, contract_path=DEFAULT_CONTRACT, ci=False, released=False):
    spec = _package(contract_path)
    root = Path(root).resolve()
    contents, blobs = {}, {}

    def read(name):
        path = g.safe_path(root, name)
        require(path.is_file(), f"missing required file: {name}")
        require(os.name == "nt" or not path.stat().st_mode & (stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH),
                f"unexpected executable: {name}")
        data = path.read_bytes()
        require(b"\r" not in data, f"expected LF bytes: {name}")
        contents[name] = data.decode("utf-8")
        g.scan_secrets(name, contents[name])
        blobs[name] = hashlib.sha1(f"blob {len(data)}\0".encode("ascii") + data,
                                   usedforsecurity=False).hexdigest()

    read(contract_path)
    exact(g.sha256(contents[contract_path]), spec["contract_sha256"], "pinned contract")
    plan = tomllib.loads(contents[contract_path])
    attestations = [spec["ledger_path"], spec["observation_path"]]
    _fields(plan, {"schema_version": 1, **{k: spec[k] for k in ("base", "branch", "package")},
                   "tier": "D", "repair_limit": 1, "human_merge_required": True,
                   "auto_merge_allowed": False, "attestations": attestations}, "contract")
    _fields(plan["operation"], {**spec["operation_flags"], **spec["budgets"]}, "operation")
    for name in [*plan["planning"], spec["ledger_path"]]:
        if name not in contents:
            read(name)
    exact(g.snapshot_for_paths(contents, plan["planning"])[0], spec["planning_snapshot"],
          "frozen planning snapshot")
    _ledger(contents, spec)

    baseline = _baseline(root, spec["base"])
    mutable, additions = set(plan["mutable"]), set(plan["additions"])
    require(mutable <= baseline.keys() and not additions & baseline.keys()
            and set(attestations) <= additions, "allowlist differs from baseline")
    allowed = baseline.keys() | additions
    complete = released or ci
    for name in sorted(allowed - contents.keys()):
        if name == spec["observation_path"] and not complete and not g.safe_path(root, name).exists():
            continue
        read(name)
    changed = g.inspect_git(root, ci=ci, contents=contents, complete_index=complete,
                            baseline=spec["base"], branch=spec["branch"], allowed=allowed,
                            immutable_hashes={})
    require(set(changed) <= mutable | additions, "change outside contract")
    exact(g.read_index(root, allowed=allowed), blobs, "raw worktree and staged bytes")
    for row in g.git_paths(g.git(root, "ls-files", "--stage", "-z")):
        require(row.startswith("100644 "), "unexpected staged file mode")
    for name in baseline.keys() - mutable:
        exact(blobs[name], baseline[name], f"immutable baseline path: {name}")
    _workflow(g.git_raw(root, "cat-file", "blob", baseline[WORKFLOW]).decode("utf-8"),
              contents[WORKFLOW], contract_path=contract_path, spec=spec)
    digest, hashes = g.snapshot_for_paths(contents, sorted(allowed - set(attestations)))
    return contents, {
        **{k: spec[k] for k in ("package", "base", "branch", "planning_snapshot", "contract_sha256")},
        "snapshot_id": digest, "protected_file_hashes": hashes,
        "paths": sorted(set(changed) - set(attestations)),
    }


def _receipt(ledger, slot, expected, variable=()):
    record = ledger[slot]
    g.keys(record, (*expected, *variable), slot)
    _fields(record, expected, slot)
    return record


def _agent_id(record):
    value = record["agent_id"]
    g.nonempty(value, "agent UUID")
    try:
        parsed = uuid.UUID(value)
    except ValueError:
        raise g.Block("invalid agent UUID") from None
    require(parsed.int != 0 and str(parsed) == value, "invalid agent UUID")
    return value


def validate_preprobe_ledger(contents, snapshot_id, *, spec):
    ledger = _ledger(contents, spec)
    minima = spec["validation_minima"]
    validation = _receipt(ledger, "validation", {
        "role": "builder_validation", "agent_id": "coordinator", "verdict": "PASS",
        "offline": True, "snapshot_id": snapshot_id, "source_requests": 0, "dated_run_count": 0,
    }, (*minima, "product_collected", "product_skips"))
    for field, minimum in minima.items():
        require(type(validation[field]) is int and validation[field] >= minimum, f"invalid {field}")
    skips = validation["product_skips"]
    require(type(skips) is int and 0 <= skips <= 1, "invalid product_skips")
    exact(validation["product_collected"], validation["product_total"], "product count accounting")
    approval = {"read_only": True, "snapshot_id": snapshot_id}
    review = _receipt(ledger, "review", {
        **approval, "role": "reviewer", "verdict": "PASS", "findings": [],
        "validation_sha256": canonical_sha256(validation),
    }, ("agent_id",))
    preprobe_release = _receipt(ledger, "preprobe_release", {
        **approval, "role": "preprobe_release_checker", "verdict": "PREPROBE_READY",
        **spec["budgets"], "review_sha256": canonical_sha256(review),
    }, ("agent_id",))
    actors = [_agent_id(record) for record in (ledger["entry"], review, preprobe_release)]
    require(len(set(actors)) == 3, "entry, review and pre-probe require independent agents")
    return ledger, actors[1], actors[2]


@contextmanager
def _runner(root, spec):
    module_path = g.safe_path(root, spec["runner_module"])
    init_path = g.safe_path(root, module_path.with_name("__init__.py").relative_to(root).as_posix())
    namespace = "_contract_runner_" + uuid.uuid4().hex
    package = importlib.util.spec_from_file_location(
        namespace, init_path, submodule_search_locations=[str(module_path.parent)])
    require(package and package.loader, "runner package unavailable")
    module = importlib.util.module_from_spec(package)
    sys.modules[namespace] = module
    try:
        with _source_imports():
            package.loader.exec_module(module)
            runner = importlib.import_module("." + module_path.stem, namespace)
            exact(Path(runner.__file__).resolve(), module_path, "checked runner source")
            yield runner
    finally:
        for name in tuple(sys.modules):
            if name == namespace or name.startswith(namespace + "."):
                del sys.modules[name]


def preprobe(root=ROOT, *, contract_path=DEFAULT_CONTRACT, ci=False):
    refusal = _runtime_refusal("preprobe", ci)
    require(not refusal, refusal)
    spec = _package(contract_path)
    root = Path(root).resolve()
    exact(g.git(root, "rev-parse", "--verify", "HEAD").strip(), spec["base"], "original base HEAD")
    contents, snap = check(root, contract_path=contract_path)
    snapshot_id = snap["snapshot_id"]
    ledger, _, _ = validate_preprobe_ledger(contents, snapshot_id, spec=spec)
    require(ledger["release"] is None, "final release already exists")
    if spec["observation_path"] in contents:
        obs = g.parse_json(contents[spec["observation_path"]])
        with _runner(root, spec) as mod:
            mod.validate_observation(obs, snapshot_id, terminal=False, allow_offline_test=False)
        require(obs["status"] != "COMPLETED", "observation already completed")
    return snapshot_id


def observe(root=ROOT, *, contract_path=DEFAULT_CONTRACT, ci=False, allow_network=False):
    refusal = _runtime_refusal("observe", ci, allow_network)
    require(not refusal, refusal)
    root = Path(root).resolve()
    require(root == ROOT, "observe requires the canonical checkout")
    snapshot_id = preprobe(root, contract_path=contract_path)
    spec = _package(contract_path)
    try:
        with _runner(root, spec) as mod:
            run = getattr(mod, spec["run_method"])
            obs, _ = run(None, snapshot_id=snapshot_id, contract_path=contract_path, allow_network=True)
            mod.validate_observation(obs, snapshot_id, terminal=False, allow_offline_test=False)
            output = json.dumps(obs, sort_keys=True, allow_nan=False)
    except (Exception, KeyboardInterrupt, SystemExit):
        pass
    else:
        print(output)
        return
    # Raise outside the exception handler so transport details cannot escape via __context__.
    raise g.Block("observation unavailable")


def gate(root=ROOT, *, contract_path=DEFAULT_CONTRACT, ci=False):
    spec = _package(contract_path)
    root = Path(root).resolve()
    contents, snap = check(root, contract_path=contract_path, ci=ci, released=True)
    snapshot_id = snap["snapshot_id"]
    ledger, reviewer, prechecker = validate_preprobe_ledger(contents, snapshot_id, spec=spec)
    evidence = contents[spec["observation_path"]]
    obs = g.parse_json(evidence)
    with _runner(root, spec) as mod:
        mod.validate_observation(obs, snapshot_id, terminal=True, allow_offline_test=False)
    exact(obs["status"], "COMPLETED", "terminal observation")
    release = _receipt(ledger, "release", {
        "role": "release_checker", "verdict": g.LOCAL_RELEASE, "read_only": True,
        "snapshot_id": snapshot_id, "human_merge_required": True, "runtime_authority": False,
        "remote_ci": "NOT_RUN_AT_SNAPSHOT", "preprobe_sha256": canonical_sha256(ledger["preprobe_release"]),
        "observation_sha256": g.sha256(evidence),
    }, ("agent_id",))
    require(len({spec["entry_agent_id"], reviewer, prechecker, _agent_id(release)}) == 4,
            "entry, review, pre-probe and final release require independent agents")
    return g.LOCAL_RELEASE


def _run(args, root):
    options = {"contract_path": args.contract, "ci": args.ci}
    try:
        if args.command == "observe":
            observe(root, **options, allow_network=args.allow_network)
        elif args.command == "preprobe":
            preprobe(root, **options)
            print("PREPROBE_READY")
        elif args.command == "gate":
            print(gate(root, **options))
        else:
            _, snap = check(root, **options)
            print(json.dumps(snap, sort_keys=True, indent=2) if args.command == "snapshot" else "PASS")
    except (Exception, KeyboardInterrupt, SystemExit) as exc:
        # Live exceptions may contain upstream data. Never echo them on the dispatch path.
        print("BLOCK" if args.command == "observe" else f"BLOCK: {exc}", file=sys.stderr)
        return 1
    return 0


def main(argv=None, *, root=ROOT):
    args = _parse_args(argv)
    return 1 if _cli_refused(args) else _run(args, root)


if __name__ == "__main__":
    raise SystemExit(_run(_args, ROOT))
