"""Offline checks of the contract CLI, staged candidate and linked approvals."""

from collections.abc import Mapping
from contextlib import contextmanager, nullcontext, redirect_stdout
from copy import deepcopy
import hashlib
from io import StringIO
from itertools import combinations
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import tomllib
import unittest
from unittest.mock import Mock, patch

from tools import governance_contract as gov


ROOT = Path(__file__).resolve().parents[2]
TOOL = "tools/governance_contract.py"
CONTRACT = "contracts/p4firstdata_daily.toml"
SPEC = gov.PINNED_PACKAGES[CONTRACT]
LEDGER = SPEC["ledger_path"]
OBSERVATION = SPEC["observation_path"]
ACTORS = (SPEC["entry_agent_id"], "fcdb91c2-6460-4f66-882b-9585126b3756",
          "c2a39924-a365-4236-b153-b469298a0bc0", "f49040a3-dda1-472e-a7aa-dfd8b9e4475d")


def child_env():
    return {k: os.environ[k] for k in ("PATH", "SYSTEMROOT", "TEMP", "TMP") if k in os.environ}


@contextmanager
def outside_ci():
    saved = {k: os.environ.pop(k) for k in ("CI", "GITHUB_ACTIONS", "SSLKEYLOGFILE")
             if k in os.environ}
    try:
        yield
    finally:
        os.environ.update(saved)


def json_text(record):
    return json.dumps(record, ensure_ascii=False, indent=2) + "\n"


def canonical_digest(record):
    text = json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(text.encode()).hexdigest()


def approved_ledger(snapshot, observation_text, actors=ACTORS):
    ledger = json.loads((ROOT / LEDGER).read_bytes())
    common = {"snapshot_id": snapshot, "verdict": "PASS"}
    validation = {**common, "role": "builder_validation", "agent_id": "coordinator",
                  "offline": True, "source_requests": 0, "dated_run_count": 0,
                  "focused_product": 31, "product_total": 1159, "product_collected": 1159,
                  "product_skips": 1, "governance_total": 152}
    review = {**common, "role": "reviewer", "agent_id": actors[1], "read_only": True,
              "findings": [], "validation_sha256": canonical_digest(validation)}
    preprobe = {**common, "role": "preprobe_release_checker", "agent_id": actors[2],
                "verdict": "PREPROBE_READY", "read_only": True, "max_total_requests": 9,
                "final_retry_per_source_max_attempts": 1, "review_sha256": canonical_digest(review)}
    release = {**common, "role": "release_checker", "agent_id": actors[3],
               "verdict": "LOCAL_READY_FOR_PR", "read_only": True, "human_merge_required": True,
               "runtime_authority": False, "remote_ci": "NOT_RUN_AT_SNAPSHOT",
               "preprobe_sha256": canonical_digest(preprobe),
               "observation_sha256": hashlib.sha256(observation_text.encode()).hexdigest()}
    return {**ledger, "validation": validation, "review": review, "preprobe_release": preprobe,
            "release": release}


class GuardTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # The standalone script has no repository helpers beside it. Any early helper
        # import fails before the required refusal can be produced.
        cls.tool = Path(cls.enterClassContext(TemporaryDirectory())) / "governance_contract.py"
        cls.tool.write_bytes((ROOT / TOOL).read_bytes())

    def cli(self, *args, **env):
        return subprocess.run([sys.executable, "-IB", str(self.tool), *args],
                              env={**child_env(), **env}, capture_output=True, text=True)

    def test_ci_flag_refuses_runtime_before_repo_import(self):
        for args in (("preprobe", "--ci"), ("observe", "--allow-network", "--ci")):
            with self.subTest(args=args):
                result = self.cli(*args)
                self.assertEqual((result.returncode, result.stdout, result.stderr),
                                 (1, "", "BLOCK: --ci is not runtime authorization\n"))

    def test_ci_variable_presence_refuses_runtime(self):
        for name in ("GITHUB_ACTIONS", "CI"):
            for value in ("true", ""):
                with self.subTest(name=name, value=value):
                    result = self.cli("observe", "--allow-network", **{name: value})
                    self.assertEqual((result.returncode, result.stdout, result.stderr),
                                     (1, "", "BLOCK: --ci is not runtime authorization\n"))

    def test_observe_requires_explicit_opt_in(self):
        result = self.cli("observe")
        self.assertEqual((result.returncode, result.stdout, result.stderr),
                         (1, "", "BLOCK: observe requires --allow-network\n"))

    def test_runtime_overrides_are_unknown_options(self):
        marker = "private-fixture-argument"
        for option in ("--journal", "--api-key"):
            with self.subTest(option=option):
                result = self.cli("observe", "--allow-network", option, marker)
                self.assertEqual((result.returncode, result.stdout), (2, ""))
                self.assertIn(f"unrecognized arguments: {option}", result.stderr)
                self.assertNotIn(marker, result.stderr)

    def test_set_ssl_key_logging_refuses_runtime_before_import(self):
        result = self.cli("observe", "--allow-network", SSLKEYLOGFILE="")
        self.assertEqual((result.returncode, result.stdout), (1, ""))
        self.assertTrue(result.stderr.startswith("BLOCK:"))

    def test_unregistered_contract_refused_before_git_or_file_reads(self):
        with self.assertRaises(gov.g.Block):
            gov.check(contract_path="../contracts/unregistered.toml")

    def test_git_subprocess_reads_only_named_environment_inputs(self):
        class FixtureEnvironment(Mapping):
            def __getitem__(self, name):
                if name == "UNRELATED_FIXTURE_SECRET":
                    raise AssertionError("read unrelated credential")
                return {"PATH": "fixture-bin", "GIT_INDEX_FILE": "alternate-index"}[name]

            def __iter__(self):
                raise AssertionError("enumerated environment")

            def __len__(self):
                return 3

        result = subprocess.CompletedProcess([], 0, b"fixture", b"")
        with (patch.object(os, "environ", FixtureEnvironment()),
              patch.object(subprocess, "run", return_value=result) as run):
            self.assertEqual(gov.g.git_raw(ROOT, "rev-parse", "HEAD"), b"fixture")
        environment = run.call_args.kwargs["env"]
        self.assertEqual(environment["PATH"], "fixture-bin")
        self.assertNotIn("GIT_INDEX_FILE", environment)
        self.assertNotIn("UNRELATED_FIXTURE_SECRET", environment)

    def test_observe_prints_only_validated_observation(self):
        snapshot = "1" * 64
        observation = {"status": "COMPLETED", "snapshot_id": snapshot}
        runner = Mock()
        runner.run_first_daily.return_value = (observation, {"brief": "private-output"})
        output = StringIO()
        with (outside_ci(), redirect_stdout(output),
              patch.object(gov, "preprobe", return_value=snapshot),
              patch.object(gov, "_runner", return_value=nullcontext(runner))):
            gov.observe(ROOT, contract_path=CONTRACT, allow_network=True)
        runner.run_first_daily.assert_called_once_with(
            None, snapshot_id=snapshot, contract_path=CONTRACT, allow_network=True)
        runner.validate_observation.assert_called_once_with(
            observation, snapshot, terminal=False, allow_offline_test=False)
        self.assertEqual(json.loads(output.getvalue()), observation)


def stage(root, files):
    for name, data in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    gov.g.git(root, "add", "--", *files)


@contextmanager
def staged_candidate(*, include_runner=False):
    contract = tomllib.loads((ROOT / CONTRACT).read_bytes().decode())
    with TemporaryDirectory(prefix="firstdaily-governance-") as directory:
        root = Path(directory)
        gov.g.git(root, "clone", "--local", "--shared", "--no-checkout", "--", str(ROOT), ".")
        gov.g.git(root, "checkout", "-B", SPEC["branch"], SPEC["base"])
        # Later packages can change the active planning files. Recover their frozen
        # bytes from the entry commit once this package has been committed.
        entry_commit = gov.g.git(root, "log", "--all", "-1", "--diff-filter=A",
                                 "--format=%H", "--", CONTRACT).strip()
        files = {p: (gov.g.git_raw(root, "show", f"{entry_commit}:{p}") if entry_commit
                     else (ROOT / p).read_bytes()) for p in contract["planning"]}
        ledger = json.loads((ROOT / LEDGER).read_bytes())
        ledger.update(validation=None, review=None, preprobe_release=None, release=None)
        files[LEDGER] = json_text(ledger).encode()
        for name in set(contract["additions"]) - set(contract["attestations"]) - files.keys():
            files[name] = b"# Offline fixture.\n"
        if include_runner:
            files[SPEC["runner_module"]] = (ROOT / SPEC["runner_module"]).read_bytes()
        workflow = ".github/workflows/governance.yml"
        original = (root / workflow).read_bytes()
        for cmd in ("check", "snapshot", "gate"):
            old = f"tools/governance_p4livenews.py {cmd} --ci".encode()
            new = f"{TOOL} {cmd} --contract {CONTRACT} --ci".encode()
            original = original.replace(old, new)
        files[workflow] = original
        stage(root, files)
        yield root


class StagedCandidateTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.root = cls.enterClassContext(staged_candidate())
        cls.contents, cls.snapshot = gov.check(cls.root)

    def test_extra_workflow_change_blocks_staged_candidate(self):
        path = ".github/workflows/governance.yml"
        original = self.contents[path].encode()
        self.addCleanup(stage, self.root, {path: original})
        stage(self.root, {path: original.replace(b"contents: read", b"contents: write")})
        with self.assertRaisesRegex(gov.g.Block, "workflow"):
            gov.check(self.root)

    def test_missing_block_and_mismatched_entry_refuse_check(self):
        original = self.contents[LEDGER]
        self.addCleanup(stage, self.root, {LEDGER: original.encode()})
        for mutation in (None, {"verdict": "BLOCK"}, {"planning_snapshot": "0" * 64},
                         {"contract_sha256": "0" * 64}, {"read_only": 1}):
            ledger = json.loads(original)
            if mutation is None:
                del ledger["entry"]
            else:
                ledger["entry"].update(mutation)
            stage(self.root, {LEDGER: json_text(ledger).encode()})
            with self.subTest(mutation=mutation), self.assertRaises(gov.g.Block):
                gov.check(self.root)

    def test_unstaged_raw_worktree_difference_blocks_scope_check(self):
        path = self.root / "README.md"
        original = path.read_bytes()
        self.addCleanup(path.write_bytes, original)
        path.write_bytes(original + b"\n")
        with self.assertRaises(gov.g.Block):
            gov.check(self.root)


class ReceiptTests(unittest.TestCase):
    snapshot = "a" * 64
    observation = json_text({"snapshot_id": snapshot, "status": "COMPLETED"})

    def setUp(self):
        self.ledger = approved_ledger(self.snapshot, self.observation)

    def checked(self, ledger):
        contents = {LEDGER: json_text(ledger), OBSERVATION: self.observation}
        return patch.object(gov, "check", return_value=(contents, {"snapshot_id": self.snapshot}))

    def test_all_six_pairs_of_reused_uuids_refused_even_if_digests_rebound(self):
        for first, second in combinations(range(4), 2):
            actors = list(ACTORS)
            actors[second] = actors[first]
            ledger = approved_ledger(self.snapshot, self.observation, actors)
            with (self.subTest(first=first, second=second), self.checked(ledger),
                  patch.object(gov, "_runner", return_value=nullcontext(Mock())),
                  self.assertRaises(gov.g.Block)):
                gov.gate(ROOT, ci=True)

    def test_validation_counts_are_typed_bounded_and_accounted_for(self):
        for changes in ({"focused_product": 15}, {"focused_product": 30},
                        {"product_total": 1158, "product_collected": 1158},
                        {"governance_total": 151}, {"product_collected": 1160}, {"product_skips": 2},
                        {"product_skips": False}, {"offline": 1}, {"source_requests": False}):
            ledger = deepcopy(self.ledger)
            ledger["validation"].update(changes)
            ledger["review"]["validation_sha256"] = canonical_digest(ledger["validation"])
            ledger["preprobe_release"]["review_sha256"] = canonical_digest(ledger["review"])
            with self.subTest(changes=changes), self.assertRaises(gov.g.Block):
                gov.validate_preprobe_ledger({LEDGER: json_text(ledger)}, self.snapshot, spec=SPEC)

    def test_missing_block_and_stale_receipts_refuse_preprobe_before_runner_import(self):
        for name in ("validation", "review", "preprobe_release"):
            for changes in (None, {"snapshot_id": "f" * 64}, {"verdict": "BLOCK"}):
                ledger = deepcopy(self.ledger)
                ledger["release"] = None
                if changes is None:
                    ledger[name] = None
                else:
                    ledger[name].update(changes)
                with (self.subTest(name=name, changes=changes), outside_ci(), self.checked(ledger),
                      patch.object(gov.g, "git", return_value=SPEC["base"]),
                      patch.object(gov, "_runner", side_effect=AssertionError("unexpected import")),
                      self.assertRaises(gov.g.Block)):
                    gov.preprobe(ROOT)

    def test_canonical_links_and_raw_observation_hash_are_required(self):
        for name, field in (("review", "validation_sha256"), ("preprobe_release", "review_sha256"),
                            ("release", "preprobe_sha256"), ("release", "observation_sha256")):
            ledger = deepcopy(self.ledger)
            ledger[name][field] = "0" * 64
            with (self.subTest(name=name, field=field), self.checked(ledger),
                  patch.object(gov, "_runner", return_value=nullcontext(Mock())),
                  self.assertRaises(gov.g.Block)):
                gov.gate(ROOT, ci=True)

    def test_completed_observation_or_existing_release_stops_preprobe(self):
        for released in (False, True):
            contents = {LEDGER: json_text(self.ledger)}
            if not released:
                contents = {LEDGER: json_text(dict(self.ledger, release=None)),
                            OBSERVATION: self.observation}
            with (self.subTest(released=released), outside_ci(),
                  patch.object(gov, "check", return_value=(contents, {"snapshot_id": self.snapshot})),
                  patch.object(gov.g, "git", return_value=SPEC["base"]),
                  patch.object(gov, "_runner", return_value=nullcontext(Mock())),
                  self.assertRaises(gov.g.Block)):
                gov.preprobe(ROOT)

    def test_wrong_head_blocks_preprobe_before_reading_candidate(self):
        with (outside_ci(), patch.object(gov.g, "git", return_value="1" * 40),
              patch.object(gov, "check", side_effect=AssertionError("unexpected check")),
              self.assertRaises(gov.g.Block)):
            gov.preprobe(ROOT)


class ObservationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.root = cls.enterClassContext(staged_candidate(include_runner=True))
        cls.contents, cls.snap = gov.check(cls.root)
        snapshot = cls.snap["snapshot_id"]
        # Build receipt-shaped test data in the disposable checkout. No request,
        # journal or production observation contributes to these nine outcomes.
        with gov._runner(cls.root, SPEC) as daily:
            observation = daily.pending(snapshot)
            observation.update(
                status="COMPLETED", transport_mode="official_https", total_requests_used=9,
                obtained_cells=6, market_status="PASS", news_status="PASS", local_brief_sha256="c" * 64,
                indices={s: daily._success("index:" + s, 2) for s in daily.INDEX_SYMBOLS},
                core_news={s: daily._success("core_news:" + s, 1) for s in daily.CORE_NEWS_SOURCES},
                final_retries={"bls_macro": daily._success("final_retry:bls_macro", 2),
                               "nvidia_ir": daily._success("final_retry:nvidia_ir", 1),
                               "sec_edgar": daily._failed("final_retry:sec_edgar", "http_status_403")},
                live_verified_news_sources=sorted((*daily.CORE_NEWS_SOURCES, "nvidia_ir")))
        cls.official = json_text(observation)
        cls.ledger = approved_ledger(snapshot, cls.official)
        stage(cls.root, {OBSERVATION: cls.official.encode(), LEDGER: json_text(cls.ledger).encode()})

    def assert_gate_rejects(self, observation):
        ledger = approved_ledger(self.snap["snapshot_id"], observation)
        contents = {**self.contents, LEDGER: json_text(ledger), OBSERVATION: observation}
        with (patch.object(gov, "check", return_value=(contents, self.snap)),
              self.assertRaises(ValueError)):
            gov.gate(self.root, ci=True)

    def test_full_staged_official_https_terminal_gate_accepts_four_distinct_approvals(self):
        observation = json.loads(self.official)
        self.assertEqual(observation["status"], "COMPLETED")
        self.assertEqual(observation["total_requests_used"], 9)
        self.assertEqual(observation["final_retries"]["sec_edgar"]["status"], "permanently_abandoned")
        self.assertEqual(gov.gate(self.root, ci=True), gov.g.LOCAL_RELEASE)

    def test_offline_attempts_block_final_gate(self):
        observation = json.loads(self.official)
        observation["transport_mode"] = "offline_test"
        self.assert_gate_rejects(json_text(observation))

    def test_missing_or_short_abandoned_root_cause_blocks_final_gate(self):
        for cause in (None, "short"):
            observation = json.loads(self.official)
            row = observation["final_retries"]["sec_edgar"]
            if cause is None:
                del row["abandoned_root_cause"]
            else:
                row["abandoned_root_cause"] = cause
            with self.subTest(cause=cause):
                self.assert_gate_rejects(json_text(observation))

    def test_bls_reported_as_live_verified_news_blocks_final_gate(self):
        observation = json.loads(self.official)
        self.assertEqual(observation["final_retries"]["bls_macro"]["capability_type"], "macro_data")
        observation["final_retries"]["bls_macro"]["status"] = "live_verified"
        self.assert_gate_rejects(json_text(observation))
