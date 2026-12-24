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

    def test_hosted_without_fresh_signal_or_owner_push(self):
        for key, value in (("READY_AT", ""), ("READY_AT", "1799999930"), ("READY_AT", "1800000021"),
                           ("GITHUB_RUN_ATTEMPT", "2"), ("GITHUB_EVENT_NAME", "workflow_dispatch"),
                           ("GITHUB_ACTOR_ID", "2"), ("GITHUB_REF", "refs/heads/other")):
            self.check("hosted", [], **{key: value})

    def test_missing_untrusted_or_different_run(self):
        for rows in ([], [dict(STATUS, state="success", creator={"id": 42})],
                     [dict(STATUS, state="success", description="Native AOT for push run 41")]):
            self.check("hosted", [json.dumps(rows)])

    def test_final_result(self):
        for state in ("success", "failure"):
            self.check(state, [json.dumps([dict(STATUS, state="pending")]),
                               json.dumps([dict(STATUS, state=state), dict(STATUS, state="pending")])])

    def test_owner_retry_requires_current_attempt_status(self):
        retry = dict(GITHUB_RUN_ATTEMPT="2", GITHUB_TRIGGERING_ACTOR="tombiddulph")
        old = dict(STATUS, state="success")
        current = dict(STATUS, description=STATUS["description"] + " attempt 2")
        self.check("hosted", [json.dumps([old])], **retry)
        self.check("hosted", [json.dumps([dict(current, state="success")])])
        for state in ("success", "failure"):
            self.check(state, [json.dumps([old, dict(current, state="pending")]),
                               json.dumps([old, dict(current, state=state)])], **retry)

    def test_retry_requires_owner_and_canonical_attempt(self):
        self.check("hosted", [], GITHUB_RUN_ATTEMPT="2", GITHUB_TRIGGERING_ACTOR="other")
        for attempt in ("", "0", "02", "-2", "two"):
            self.check("hosted", [], GITHUB_RUN_ATTEMPT=attempt, GITHUB_TRIGGERING_ACTOR="tombiddulph")

    def test_infrastructure_error_and_timeout(self):
        self.check("hosted", [OSError()])
        self.check("hosted", [json.dumps([dict(STATUS, state="error")])])
        self.check("hosted", [json.dumps([dict(STATUS, state="pending")])] * 2)


if __name__ == "__main__":
    unittest.main()
