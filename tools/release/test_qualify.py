import unittest
from unittest.mock import patch

import qualify


class QualificationTests(unittest.TestCase):
    sha = "a" * 40

    def setUp(self):
        self.run_info = {
            "id": 123, "head_sha": self.sha, "head_branch": "main", "event": "workflow_dispatch",
            "path": ".github/workflows/integration.yml", "run_attempt": 1,
            "head_repository": {"id": qualify.REPO_ID}, "status": "completed", "conclusion": "success",
        }
        self.jobs = [{"name": f"{name} integration (arm64)", "conclusion": "success"}
                     for name in qualify.LANES["arm64"][1]]

    def test_requires_exact_successful_run(self):
        for key, value in (("head_sha", "b" * 40), ("head_branch", "other"), ("run_attempt", 2),
                           ("head_repository", {"id": 1}), ("path", "other"), ("id", 124),
                           ("event", "push"), ("conclusion", "failure")):
            with self.subTest(key=key), patch("qualify.api", return_value={**self.run_info, key: value}):
                with self.assertRaises(ValueError):
                    qualify.finished(self.sha, "arm64", 123)

    def test_all_lane_jobs_required(self):
        for jobs in (self.jobs[:-1], self.jobs * 2, [{**j, "conclusion": "skipped"} for j in self.jobs]):
            with patch("qualify.api", side_effect=[self.run_info, {"jobs": jobs}]):
                with self.assertRaises(ValueError):
                    qualify.finished(self.sha, "arm64", 123)
        with patch("qualify.api", side_effect=[self.run_info, {"jobs": self.jobs}]):
            self.assertTrue(qualify.finished(self.sha, "arm64", 123))

    def test_all_requires_both_frameworks_on_x64(self):
        jobs = [{"name": f"{name} integration (x64)", "conclusion": "success"}
                for name in ("browser", "oci", "aspire", "testcontainers", "masstransit", "wolverine", "rust", "identity")]
        with patch("qualify.api", side_effect=[self.run_info, {"jobs": jobs}]):
            self.assertTrue(qualify.finished(self.sha, "all", 123))
        for name in ("masstransit", "wolverine", "testcontainers"):
            remaining = [job for job in jobs if job["name"] != f"{name} integration (x64)"]
            with self.subTest(missing=name), patch("qualify.api", side_effect=[self.run_info, {"jobs": remaining}]):
                with self.assertRaisesRegex(ValueError, name):
                    qualify.finished(self.sha, "all", 123)

    def test_dispatch_stops_on_changed_main(self):
        with patch("qualify.api", return_value={"sha": "b" * 40}) as api:
            with self.assertRaises(ValueError):
                qualify.dispatch(self.sha, "all")
            api.assert_called_once_with("commits/main")

    def test_lanes_start_before_waiting(self):
        env = {"GITHUB_SHA": self.sha, "GITHUB_REPOSITORY_ID": str(qualify.REPO_ID),
               "GITHUB_REF": "refs/heads/main", "GITHUB_EVENT_NAME": "workflow_dispatch",
               "GITHUB_ACTOR_ID": "16706554", "GITHUB_STEP_SUMMARY": "/dev/null"}
        with patch.dict("os.environ", env), patch("qualify.api", side_effect=[
            {"sha": self.sha}, {"workflow_run_id": 1}, {"sha": self.sha}, {"workflow_run_id": 2},
            {"sha": self.sha},
        ]) as api, patch("qualify.finished", return_value=True) as done:
            qualify.main()
            self.assertEqual([c.args[1]["inputs"] for c in api.call_args_list if len(c.args) == 2],
                             [{"lane": lane, "reuse": "true"} for lane in ("all", "arm64")])
            self.assertEqual([c.args for c in done.call_args_list],
                             [(self.sha, "all", 1), (self.sha, "arm64", 2)])
