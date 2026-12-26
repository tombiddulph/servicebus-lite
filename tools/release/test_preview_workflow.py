"""Security and wiring checks for the manual preview workflow."""

import re
import subprocess
import unittest
from pathlib import Path

import private_rehearsal


ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = (ROOT / ".github/workflows/preview.yml").read_text()
INSPECT, CREATE = WORKFLOW.split("\n  create-pr:\n", 1)


class PreviewWorkflowTests(unittest.TestCase):
    def test_workflow_passes_rehearsal_policy(self):
        self.assertEqual([], private_rehearsal.check_workflows(ROOT))

    def test_manual_main_owner_first_attempt_gates_both_jobs(self):
        self.assertIn("  workflow_dispatch:", WORKFLOW)
        self.assertNotRegex(WORKFLOW, r"(?m)^  (push|pull_request|schedule):")
        for job in (INSPECT, CREATE):
            for gate in (
                "github.repository_id == '1507281708'",
                "github.ref == 'refs/heads/main'",
                "github.actor_id == '16706554'",
                "github.run_attempt == '1'",
            ):
                self.assertIn(gate, job)

    def test_dry_run_has_no_write_permissions_or_mutation(self):
        self.assertIn("        default: true", INSPECT)
        self.assertIn("permissions: {}", INSPECT)
        for permission in ("contents: read", "pull-requests: read", "packages: read"):
            self.assertIn(permission, INSPECT)
        for forbidden in ("contents: write", "pull-requests: write", "--apply", "git push", "gh pr create"):
            # The fallback is explanatory text, not an executed command.
            steps = INSPECT.split("      - name: Explain owner-created PR fallback")[0]
            self.assertNotIn(forbidden, steps)
        self.assertIn("inputs.dry_run == false", CREATE)
        self.assertIn("needs.inspect.result == 'success'", CREATE)

    def test_serializes_all_requests_without_cancellation(self):
        self.assertIn("group: servicebus-lite-preview-candidate", WORKFLOW)
        self.assertIn("cancel-in-progress: false", WORKFLOW)
        self.assertNotIn("group: servicebus-lite-preview-candidate-${{", WORKFLOW)

    def test_rechecks_proposal_and_verifies_commit_before_pr(self):
        for text in ("--expected-version \"$VERSION\"", "--expected-sha \"$SOURCE_SHA\"",
                     'test "$(git rev-parse HEAD)" = "$SOURCE_SHA"',
                     'git/ref/heads/main" --jq .object.sha)'):
            self.assertIn(text, CREATE)
        self.assertEqual(CREATE.count('git/ref/heads/main" --jq .object.sha)'), 2)
        self.assertNotIn("--force", CREATE)
        self.assertNotIn("git commit", CREATE)
        self.assertNotIn("push origin", CREATE)
        self.assertLess(CREATE.index('python3 tools/release/preview_commit.py "$branch"'),
                        CREATE.index("gh pr create"))
        self.assertIn('preview/$VERSION-$GITHUB_RUN_ID', CREATE)
        self.assertLess(CREATE.index('git switch -c "preview/'), CREATE.index("--apply"))

    def test_target_is_data_and_regex_rejects_invalid_versions(self):
        self.assertNotIn("${{ inputs.target_version }}", "\n".join(
            line for line in WORKFLOW.splitlines() if "run:" in line))
        match = re.search(r'^\s*(\[\[ "\$TARGET_VERSION" =~ .+ \]\])$', INSPECT, re.M)
        self.assertIsNotNone(match)
        command = match.group(1)
        for value, valid in (("0.2.0", True), ("0.10.3", True), ("1.2.3", False),
                             ("0.02.0", False), ("0.2.0-preview.1", False),
                             ("0.2.0; touch /tmp/no", False), ("", False)):
            result = subprocess.run(["bash", "-c", command], env={"TARGET_VERSION": value},
                                    capture_output=True, check=False)
            self.assertEqual(result.returncode == 0, valid, value)

    def test_action_pinned_and_lock_matches(self):
        checkout = "actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1"
        self.assertEqual(WORKFLOW.count("uses: " + checkout), 2)
        lock = (ROOT / ".github/workflows/actions.lock").read_text()
        self.assertIn("'.github/workflows/preview.yml':\n        - '" + checkout + "'", lock)
        self.assertEqual(WORKFLOW.count("persist-credentials: false"), 2)

    def test_no_publication_and_fallback_explains_ci(self):
        for forbidden in ("id-token: write", "environment:", "releases/create",
                          "gh release create", "workflow run", "git tag"):
            self.assertNotIn(forbidden, WORKFLOW)
        self.assertIn("may not start required PR checks", WORKFLOW)
        self.assertIn("close the bot PR", WORKFLOW)
        self.assertIn("owner-authenticated", WORKFLOW)
        self.assertIn("required checks actually start and pass", WORKFLOW)


if __name__ == "__main__":
    unittest.main()
