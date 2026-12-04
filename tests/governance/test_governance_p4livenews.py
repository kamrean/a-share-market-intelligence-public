"""Offline staged-scope, authorization and release tests for P4LIVENEWS."""

from contextlib import contextmanager, nullcontext
from copy import deepcopy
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

from tools import governance_p4livenews as live


ROOT = Path(__file__).resolve().parents[2]
TOOL = "tools/governance_p4livenews.py"
PRODUCT = "market_intelligence/multi_source_fetch.py"
ACTORS = (
    live.ENTRY_AGENT_ID,
    "765388fc-c778-4ca0-88c7-0fb898924b9c",
    "da1706a7-439d-4706-b9e2-869959861b4b",
    "da58207f-ccb9-4841-b342-95406dfda822",
)


def json_text(record):
    return json.dumps(record, sort_keys=True) + "\n"


def receipts(snapshot, observation, actors=ACTORS, **validation_changes):
    common = {"schema_version": 1, "package": live.PACKAGE, "snapshot_id": snapshot}
    validation = json_text({
        **common, "role": "builder_validation", "agent_id": "coordinator", "verdict": "PASS",
        "offline": True, "source_requests": 0, "dated_run_count": 0,
        "product_skips": 1, **live.MINIMA, **validation_changes,
    })
    review = json_text({
        **common, "role": "reviewer", "agent_id": actors[1], "verdict": "PASS", "read_only": True,
        "findings": [], "validation_sha256": live.g.sha256(validation),
    })
    preprobe = json_text({
        **common, "role": "preprobe_release_checker", "agent_id": actors[2],
        "verdict": live.PREPROBE_READY, "read_only": True, "per_source_max_attempts": 5,
        "max_total_requests": 30, "review_sha256": live.g.sha256(review),
    })
    observation = json_text(observation)
    release = json_text({
        **common, "role": "release_checker", "agent_id": actors[3], "verdict": live.g.LOCAL_RELEASE,
        "read_only": True, "human_merge_required": True, "runtime_authority": False,
        "remote_ci": "NOT_RUN_AT_SNAPSHOT", "preprobe_sha256": live.g.sha256(preprobe),
        "observation_sha256": live.g.sha256(observation),
    })
    return {
        live.VALIDATION: validation, live.REVIEW: review, live.PRE_RELEASE: preprobe,
        live.OBSERVATION: observation, live.RELEASE: release,
    }


def stage(root, files):
    for name, data in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    live.g.git(root, "add", "--", *sorted(files))


@contextmanager
def outside_ci():
    saved = {name: os.environ.pop(name) for name in ("CI", "GITHUB_ACTIONS") if name in os.environ}
    try:
        yield
    finally:
        os.environ.update(saved)


@contextmanager
def staged_candidate():
    # Use the locally available PR22 Git objects without fetching or modifying this checkout.
    with TemporaryDirectory(prefix="p4livenews-candidate-") as directory:
        root = Path(directory)
        live.g.git(root, "clone", "--local", "--shared", "--no-checkout", "--", str(ROOT), ".")
        entry_commit = live.g.git(root, "log", "-1", "--diff-filter=A", "--format=%H",
                                  "--", live.ENTRY).strip()
        live.g.git(root, "checkout", "-B", live.BRANCH, live.BASE)
        files = {}
        for name in (*live.PLANNING_PATHS, live.ENTRY):
            files[name] = (live.g.git_raw(root, "show", f"{entry_commit}:{name}")
                           if entry_commit else (ROOT / name).read_bytes())
        contract = tomllib.loads(files[live.CONTRACT].decode("utf-8"))
        for name in set(contract["additions"]) - set(live.RECEIPTS) - files.keys():
            files[name] = ((ROOT / name).read_bytes() if name in (PRODUCT, TOOL)
                           else b"# Synthetic offline candidate.\n")
        original = (root / live.WORKFLOW).read_bytes()
        files[live.WORKFLOW] = original.replace(b"run: python tools/governance_p4multi.py ",
                                                b"run: python tools/governance_p4livenews.py ")
        stage(root, files)
        yield root


class RuntimeGuardTests(unittest.TestCase):
    def test_cli_refuses_before_repo_import_or_socket_use(self):
        # Run the actual script in isolation. A socket/DNS operation or repo helper import
        # makes the child exit with a distinct code, even if the checker catches exceptions.
        driver = """
import os, runpy, sys
def audit(event, args):
    if event.startswith("socket.") or (event == "import" and args[0].startswith(
            ("governance", "tools.governance", "market_intelligence"))):
        os._exit(93)
    if event == "open" and isinstance(args[0], str):
        name = os.path.basename(args[0])
        if name.startswith(("governance", "multi_source_fetch")) and name != "governance_p4livenews.py":
            os._exit(93)
sys.addaudithook(audit)
sys.argv = sys.argv[1:]
runpy.run_path(sys.argv[0], run_name="__main__")
"""
        base_env = {name: os.environ[name] for name in ("SYSTEMROOT", "PATH") if name in os.environ}
        for flags, environment, reason in (
            (["observe", "--ci", "--allow-network"], {}, live.CI_REFUSAL),
            (["observe", "--allow-network"], {"CI": "true"}, live.CI_REFUSAL),
            (["observe", "--allow-network"], {"GITHUB_ACTIONS": "true"}, live.CI_REFUSAL),
            (["observe", "--allow-network"], {"CI": ""}, live.CI_REFUSAL),
            (["preprobe", "--ci"], {}, live.CI_REFUSAL),
            (["observe"], {}, "observe requires --allow-network"),
        ):
            with self.subTest(flags=flags, environment=environment):
                result = subprocess.run([sys.executable, "-IB", "-c", driver, str(ROOT / TOOL), *flags],
                                        capture_output=True, text=True, env={**base_env, **environment})
                self.assertEqual((result.returncode, result.stdout, result.stderr),
                                 (1, "", f"BLOCK: {reason}\n"))

    def test_observe_cli_rejects_journal_override(self):
        result = subprocess.run(
            [sys.executable, "-IB", str(ROOT / TOOL), "observe", "--ci", "--allow-network",
             "--journal", "alternate.json"], capture_output=True, text=True)
        self.assertEqual(result.returncode, 2)
        self.assertIn("unrecognized arguments: --journal", result.stderr)

    def test_observe_passes_network_opt_in_and_preprobe_snapshot_to_probe(self):
        digest = "a" * 64
        product = Mock()
        product.run_live_probe.return_value = {}
        with (
            outside_ci(),
            patch.object(live, "preprobe", return_value=digest) as preprobe,
            patch.object(live, "_load_fetch_module", return_value=nullcontext(product)),
            patch("builtins.print"),
        ):
            live.observe(ROOT, allow_network=True, max_attempts_this_run=2, sources=["fed_press"])
        preprobe.assert_called_once_with(ROOT)
        product.run_live_probe.assert_called_once_with(
            None, snapshot_id=digest, allow_network=True, max_attempts_per_source_this_run=2,
            sources=("fed_press",))

    def test_invalid_entry_blocks_check_preprobe_and_observe_before_probe_load(self):
        with staged_candidate() as root, outside_ci(), patch.object(live, "ROOT", root.resolve()):
            entry_path = root / live.ENTRY
            original = json.loads(entry_path.read_bytes())
            with patch.object(live, "_load_fetch_module", side_effect=AssertionError("product loaded")):
                for fields in (None, {"verdict": "BLOCK"}, {"planning_snapshot": "0" * 64}):
                    if fields is None:
                        entry_path.unlink()
                        reason = "missing required file.*p4livenews-entry"
                    else:
                        stage(root, {live.ENTRY: json_text({**original, **fields}).encode()})
                        reason = "entry and prompt receipt"
                    for command in (live.check, live.preprobe, live.observe):
                        flags = {"allow_network": True} if command is live.observe else {}
                        with self.subTest(fields=fields, command=command.__name__):
                            with self.assertRaisesRegex(live.g.Block, reason):
                                command(root, **flags)


class SnapshotTests(unittest.TestCase):
    def test_staged_workflow_with_an_additional_change_blocks_check(self):
        with staged_candidate() as root:
            live.check(root)
            workflow = (root / live.WORKFLOW).read_bytes()
            stage(root, {live.WORKFLOW: workflow.replace(b"contents: read", b"contents: write")})
            with self.assertRaisesRegex(live.g.Block, "workflow"):
                live.check(root)


class ReleaseTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.root = cls.enterClassContext(staged_candidate())
        _, cls.snapshot = live.check(cls.root)
        cls.digest = cls.snapshot["snapshot_id"]

        # Author receipt-shaped test data in memory without dispatching or reserving attempts.
        with live._load_fetch_module(cls.root) as product:
            captured = "2026-12-03T10:00:00Z"
            verified = product._reserved_attempt("fed_press", 1, cls.digest, captured, "official_https")
            verified.update(outcome="verified", http_status=200, body_bytes=200, xml_root_tag="rss",
                            parse_status="parsed", news_status="PASS", source_status="PASS",
                            total_items=1, accepted_items=1, fresh_count=1)
            records = {"fed_press": product._source_record([verified])}
            cls.pending = product.pending(cls.digest)
            cls.partial = product._summarize(cls.digest, records.copy())
            for source in product.SOURCES:
                if source == "fed_press":
                    continue
                attempts = []
                for number in range(1, 6):
                    attempt = product._reserved_attempt(source, number, cls.digest, captured, "official_https")
                    attempt["http_status"] = 503
                    attempts.append(product._failed(attempt, "http_status_503"))
                records[source] = product._source_record(attempts)
            cls.terminal = product._summarize(cls.digest, records)
        cls.valid = receipts(cls.digest, cls.terminal)
        stage(cls.root, {name: value.encode() for name, value in cls.valid.items()})

    def test_terminal_mixed_outcomes_pass_real_staged_release_gate(self):
        self.assertEqual(self.terminal["live_verified_sources"], ["fed_press"])
        self.assertEqual(self.terminal["abandoned_count"], 5)
        for source in self.terminal["abandoned_sources"]:
            record = self.terminal["sources"][source]
            self.assertEqual(record["status"], "abandoned_after_5_attempts")
            self.assertEqual(len(record["attempts"]), 5)
            self.assertTrue(all(attempt["failure_reason"] for attempt in record["attempts"]))
            self.assertTrue(record["abandoned_root_cause"])
        self.assertEqual(live.gate(self.root, ci=True), live.g.LOCAL_RELEASE)

    def test_every_pair_of_approval_roles_must_be_distinct(self):
        for first, second in combinations(range(len(ACTORS)), 2):
            actors = list(ACTORS)
            actors[second] = actors[first]
            # Re-sign downstream byte digests so only the identity constraint fails.
            candidate = receipts(self.digest, self.terminal, actors)
            with self.subTest(first=first, second=second), self.assertRaisesRegex(live.g.Block, "independent"):
                live.validate_final_receipts(self.root, candidate, self.digest)

    def test_approval_hashes_bind_to_exact_receipt_bytes(self):
        for path, field in (
            (live.VALIDATION, "validation_sha256"), (live.REVIEW, "review_sha256"),
            (live.PRE_RELEASE, "preprobe_sha256"), (live.OBSERVATION, "observation_sha256"),
        ):
            candidate = {**self.valid, path: self.valid[path] + "\n"}
            with self.subTest(path=path), self.assertRaisesRegex(live.g.Block, field):
                live.validate_final_receipts(self.root, candidate, self.digest)

    def test_validation_minima_and_offline_boundaries(self):
        self.assertEqual(live.MINIMA, {"product_total": 1128, "governance_total": 131, "focused_product": 51})
        for field, invalid in (
            ("product_skips", 2), ("product_skips", -1), ("product_skips", False),
            ("offline", 1), ("source_requests", 1), ("dated_run_count", 1),
        ):
            candidate = receipts(self.digest, self.terminal, **{field: invalid})
            with self.subTest(field=field, invalid=invalid), self.assertRaises(live.g.Block):
                live.validate_preprobe_chain(candidate, self.digest)

    def test_gates_reject_verified_html_and_partial_validation_counts(self):
        with self.subTest(source="fed_press", xml_root_tag="html"):
            observation = deepcopy(self.terminal)
            attempt = observation["sources"]["fed_press"]["attempts"][0]
            self.assertEqual((attempt["outcome"], attempt["transport_mode"], attempt["xml_root_tag"]),
                             ("verified", "official_https", "rss"))
            attempt["xml_root_tag"] = "html"
            candidate = receipts(self.digest, observation)
            with self.assertRaises(ValueError):
                live.validate_final_receipts(self.root, candidate, self.digest)

        for field, minimum in live.MINIMA.items():
            count = minimum - 1
            with self.subTest(field=field, count=count):
                candidate = receipts(self.digest, self.terminal, **{field: count})
                with self.assertRaisesRegex(live.g.Block, f"invalid {field}"):
                    live.validate_preprobe_chain(candidate, self.digest)

    def test_preprobe_rejects_offline_attempt_in_partial_observation(self):
        observation = deepcopy(self.partial)
        candidate = receipts(self.digest, observation)
        del candidate[live.RELEASE]
        with outside_ci(), patch.object(live, "check", return_value=(candidate, self.snapshot)):
            self.assertEqual(live.preprobe(self.root), self.digest)
            observation["sources"]["fed_press"]["attempts"][0]["transport_mode"] = "offline_test"
            candidate[live.OBSERVATION] = json_text(observation)
            with self.assertRaises(ValueError):
                live.preprobe(self.root)

    def test_final_gate_rejects_offline_attempts_in_verified_and_abandoned_sources(self):
        all_attempts = [(source, index) for source, record in self.terminal["sources"].items()
                        for index in range(len(record["attempts"]))]
        for case, targets in (("verified", [("fed_press", 0)]), ("abandoned", [("bls_macro", 2)]),
                              ("all offline", all_attempts)):
            observation = deepcopy(self.terminal)
            for source, index in targets:
                observation["sources"][source]["attempts"][index]["transport_mode"] = "offline_test"
            candidate = receipts(self.digest, observation)
            with self.subTest(case=case), self.assertRaises(ValueError):
                live.validate_final_receipts(self.root, candidate, self.digest)

    def test_final_gate_rejects_verified_official_https_attempt_with_zero_body_bytes(self):
        observation = deepcopy(self.terminal)
        attempt = observation["sources"]["fed_press"]["attempts"][0]
        self.assertEqual((attempt["outcome"], attempt["transport_mode"]), ("verified", "official_https"))
        self.assertGreater(attempt["body_bytes"], 0)
        attempt["body_bytes"] = 0
        candidate = receipts(self.digest, observation)
        with self.assertRaises(ValueError):
            live.validate_final_receipts(self.root, candidate, self.digest)

    def test_final_gate_rejects_nonhex_attempt_snapshot_and_conflicting_verified_items(self):
        for changes in ({"snapshot_id": "g" * 64}, {"conflicting_items": 1, "total_items": 2}):
            observation = deepcopy(self.terminal)
            observation["sources"]["fed_press"]["attempts"][0].update(changes)
            candidate = receipts(self.digest, observation)
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                live.validate_final_receipts(self.root, candidate, self.digest)

    def assert_verified_json_counts_rejected(self, source, valid_items, **invalid_counts):
        records = self.terminal["sources"].copy()
        attempt = dict(records["fed_press"]["attempts"][0],
                       strategy_id=records[source]["attempts"][0]["strategy_id"],
                       xml_root_tag=None, body_bytes=65_536,
                       total_items=valid_items, accepted_items=valid_items, fresh_count=valid_items)
        with live._load_fetch_module(self.root) as product:
            records[source] = product._source_record([attempt])
            observation = product._summarize(self.digest, records)
        self.assertEqual((attempt["outcome"], attempt["transport_mode"]), ("verified", "official_https"))
        live.validate_final_receipts(self.root, receipts(self.digest, observation), self.digest)

        observation["sources"][source]["attempts"][0].update(invalid_counts)
        candidate = receipts(self.digest, observation)
        with self.assertRaises(ValueError):
            live.validate_final_receipts(self.root, candidate, self.digest)

    def test_final_gate_rejects_verified_sec_edgar_attempt_above_200_items(self):
        self.assert_verified_json_counts_rejected(
            "sec_edgar", valid_items=200, total_items=201, accepted_items=201, fresh_count=201)

    def test_final_gate_rejects_verified_cninfo_attempt_with_out_of_scope_item(self):
        self.assert_verified_json_counts_rejected(
            "cninfo_disclosure", valid_items=1, total_items=2, out_of_scope_items=1)

    def assert_failed_feed_mutation_rejected(self, source, parse_status, valid_fields, **mutation):
        records = self.terminal["sources"].copy()
        captured = records[source]["attempts"][0]["captured_at"]
        with live._load_fetch_module(self.root) as product:
            attempts = []
            for number in range(1, 6):
                attempt = product._reserved_attempt(source, number, self.digest, captured, "official_https")
                attempt.update(http_status=200, parse_status=parse_status, **valid_fields)
                attempts.append(product._failed(attempt, parse_status))

            def candidate():
                records[source] = product._source_record(attempts)
                return receipts(self.digest, product._summarize(self.digest, records))

            live.validate_final_receipts(self.root, candidate(), self.digest)
            attempts[0] = product._failed(dict(attempts[0], **mutation), parse_status)
            invalid = candidate()

        with self.assertRaises(ValueError):
            live.validate_final_receipts(self.root, invalid, self.digest)

    def test_final_gate_rejects_cninfo_rejected_feed_with_unclassified_item(self):
        self.assert_failed_feed_mutation_rejected(
            "cninfo_disclosure", "rejected_feed",
            dict(body_bytes=200, news_status="BLOCK", source_status="degraded", rejected_items=1, total_items=1),
            total_items=2)

    def test_final_gate_rejects_fed_empty_feed_above_body_limit(self):
        self.assert_failed_feed_mutation_rejected(
            "fed_press", "empty_feed",
            dict(body_bytes=512_000, xml_root_tag="rss", news_status="PASS", source_status="PASS"),
            body_bytes=512_001)

    def test_missing_failure_detail_and_nonterminal_results_block_final_gate(self):
        for kind in ("missing cause", "short cause", "missing reason", "NOT_RUN", "IN_PROGRESS"):
            if kind in ("NOT_RUN", "IN_PROGRESS"):
                observation = self.pending if kind == "NOT_RUN" else self.partial
                self.assertEqual(observation["status"], kind)
            else:
                observation = deepcopy(self.terminal)
                abandoned = observation["sources"][observation["abandoned_sources"][0]]
                if kind == "missing cause":
                    del abandoned["abandoned_root_cause"]
                elif kind == "short cause":
                    abandoned["abandoned_root_cause"] = "unknown"
                else:
                    del abandoned["attempts"][3]["failure_reason"]
            candidate = receipts(self.digest, observation)
            with (
                self.subTest(kind=kind),
                patch.object(live, "check", return_value=(candidate, self.snapshot)),
                self.assertRaises(ValueError),
            ):
                live.gate(self.root, ci=True)

    def test_completed_observation_refuses_repeat_dispatch_before_final_release(self):
        candidate = dict(self.valid)
        del candidate[live.RELEASE]
        with (
            outside_ci(),
            patch.object(live, "check", return_value=(candidate, self.snapshot)),
            patch("socket.getaddrinfo", side_effect=AssertionError("unexpected DNS lookup")),
            patch("socket.socket", side_effect=AssertionError("unexpected socket")),
        ):
            with self.assertRaisesRegex(live.g.Block, "completed"):
                live.preprobe(self.root)

    def test_observe_rejects_noncanonical_checkout_before_preprobe(self):
        with (
            outside_ci(),
            patch.object(live, "preprobe") as preprobe,
            patch.object(live, "_load_fetch_module") as load_fetch,
        ):
            with self.assertRaisesRegex(live.g.Block, "canonical checkout"):
                live.observe(self.root, allow_network=True)
        preprobe.assert_not_called()
        load_fetch.assert_not_called()
