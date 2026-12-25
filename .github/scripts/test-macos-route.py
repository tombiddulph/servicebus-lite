import json
import runpy
import unittest
from pathlib import Path
from unittest.mock import patch

route = runpy.run_path(str(Path(__file__).with_name("macos-route.py")))["route"]
ENV = dict(GITHUB_REPOSITORY_ID="1507281708", GITHUB_ACTOR_ID="16706554", GITHUB_EVENT_NAME="push",
           GITHUB_REF="refs/heads/main", GITHUB_RUN_ATTEMPT="1", GITHUB_SHA="a" * 40,
           GITHUB_RUN_ID="42", READY_AT="1800000000")
STATUS = dict(context="macOS / hybrid", creator={"id": 16706554}, description="Native AOT for push run 42")


class Routing(unittest.TestCase):
    def check(self, expected, responses, **changes):
        with patch("builtins.print"), patch("time.time", return_value=1800000020), patch("time.sleep"), \
                patch("time.monotonic", side_effect=[0, 1, 91, 721]), \
                patch("subprocess.check_output", side_effect=responses) as call:
            self.assertEqual(route(dict(ENV, **changes)), expected)
            if call.called:
                self.assertIn(f"commits/{ENV['GITHUB_SHA']}/statuses", call.call_args.args[0][-1])

    def test_skip_without_fresh_signal_or_owner_push(self):
        for key, value in (("READY_AT", ""), ("READY_AT", "1799999930"), ("READY_AT", "1800000021"),
                           ("GITHUB_RUN_ATTEMPT", "2"), ("GITHUB_EVENT_NAME", "workflow_dispatch"),
                           ("GITHUB_EVENT_NAME", "pull_request"),
                           ("GITHUB_ACTOR_ID", "2"), ("GITHUB_REF", "refs/heads/other")):
            self.check("skip", [], **{key: value})

    def test_skip_missing_untrusted_or_different_run(self):
        for rows in ([], [dict(STATUS, state="success", creator={"id": 42})],
                     [dict(STATUS, state="success", description="Native AOT for push run 41")]):
            self.check("skip", [json.dumps(rows)])

    def test_final_result_and_explicit_failure_or_error(self):
        for state, expected in (("success", "success"), ("failure", "failure"), ("error", "failure")):
            self.check(expected, [json.dumps([dict(STATUS, state="pending")]),
                                  json.dumps([dict(STATUS, state=state), dict(STATUS, state="pending")])])
        self.check("failure", [json.dumps([dict(STATUS, state="error")])])
        self.check("failure", [json.dumps([dict(STATUS, state="unexpected")])])

    def test_claimed_pending_timeout_fails(self):
        self.check("failure", [json.dumps([dict(STATUS, state="pending")])] * 2)

    def test_trusted_exact_skip_is_not_build_success_even_after_pending(self):
        skip = dict(STATUS, state="success", description="Skipped: " + STATUS["description"])
        pending = dict(STATUS, state="pending")
        self.check("skip", [json.dumps([skip])])
        self.check("skip", [json.dumps([pending]), json.dumps([skip, pending])])
        self.check("skip", [json.dumps([skip, pending])])

    def test_skip_is_distinct_and_wrong_attempt_or_stale_skip_is_ignored(self):
        retry = dict(GITHUB_RUN_ATTEMPT="2", GITHUB_TRIGGERING_ACTOR="tombiddulph")
        current = dict(STATUS, description=STATUS["description"] + " attempt 2")
        old_skip = dict(STATUS, state="success", description="Skipped: " + STATUS["description"])
        stale_skip = dict(STATUS, state="success", description="Skipped: Native AOT for push run 41")
        self.check("skip", [json.dumps([old_skip])], **retry)
        self.check("failure", [json.dumps([old_skip, dict(current, state="pending")]),
                               json.dumps([stale_skip, dict(current, state="pending")])], **retry)
        untrusted_skip = dict(STATUS, state="success",
                              description="Skipped: " + current["description"], creator={"id": 42})
        self.check("failure", [json.dumps([dict(current, state="pending")]),
                               json.dumps([untrusted_skip, dict(current, state="pending")])], **retry)
        current_skip = dict(current, state="success", description="Skipped: " + current["description"])
        self.check("skip", [json.dumps([dict(current, state="pending")]),
                            json.dumps([current_skip, dict(current, state="pending")])], **retry)

    def test_explicit_errors_and_failures_are_preserved_with_skip_rows(self):
        skip = dict(STATUS, state="success", description="Skipped: " + STATUS["description"])
        for state in ("failure", "error"):
            self.check("failure", [json.dumps([skip, dict(STATUS, state=state)])])
            self.check("failure", [json.dumps([dict(STATUS, state=state), skip])])

    def test_owner_retry_requires_current_attempt_status(self):
        retry = dict(GITHUB_RUN_ATTEMPT="2", GITHUB_TRIGGERING_ACTOR="tombiddulph")
        old = dict(STATUS, state="success")
        current = dict(STATUS, description=STATUS["description"] + " attempt 2")
        self.check("skip", [json.dumps([old])], **retry)
        for state in ("error", "failure"):
            self.check("success", [json.dumps([dict(current, state="success"), dict(old, state=state)])], **retry)
        self.check("skip", [json.dumps([dict(current, state="success")])])
        for state, expected in (("success", "success"), ("failure", "failure"), ("error", "failure")):
            self.check(expected, [json.dumps([old, dict(current, state="pending")]),
                                  json.dumps([old, dict(current, state=state)])], **retry)

    def test_retry_requires_owner_and_canonical_attempt(self):
        self.check("skip", [], GITHUB_RUN_ATTEMPT="2", GITHUB_TRIGGERING_ACTOR="other")
        for attempt in ("", "0", "02", "-2", "two"):
            self.check("skip", [], GITHUB_RUN_ATTEMPT=attempt, GITHUB_TRIGGERING_ACTOR="tombiddulph")

    def test_infrastructure_error_before_or_after_claim(self):
        self.check("skip", [OSError()])
        self.check("failure", [json.dumps([dict(STATUS, state="pending")]), OSError()])


if __name__ == "__main__":
    unittest.main()
