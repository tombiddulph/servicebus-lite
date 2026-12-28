import hashlib
import json
import os
from pathlib import Path
import re
import tempfile
import types
import unittest
from urllib.parse import unquote
from unittest.mock import Mock, patch

import github_release as g


COMMIT = "1" * 40
VERSION = "0.1.0-preview.1"
TAG = "v" + VERSION


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def make_directory(test: unittest.TestCase, version: str = VERSION) -> Path:
    temporary = tempfile.TemporaryDirectory()
    test.addCleanup(temporary.cleanup)
    root = Path(temporary.name)
    names = g.artifact_names(version)
    hashes = {}
    for name in names:
        if name == "SHA256SUMS":
            continue
        content = f"content for {name}\n".encode()
        if name == "release-notes.md":
            content = b"# Service Bus Lite release notes\n\nVerified draft.\n"
        (root / name).write_bytes(content)
        hashes[name] = digest(content)
    lines = [f"{hashes[name]}  {name}" for name in names if name != "SHA256SUMS"]
    (root / "SHA256SUMS").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return root


class FakeGitHub:
    def __init__(self):
        self.main = COMMIT
        self.tags = {}
        self.releases = []
        self.assets = {}
        self.calls = []
        self.create_payloads = []
        self.publish_payloads = []
        self.uploaded = []
        self.next_release_id = 10
        self.next_asset_id = 100
        self.upload_fail = False
        self.publish_fail = False
        self.create_tag_fail = False
        self.published_immutable = True
        self.after_upload = None
        self.after_publish = None

    def release(self, release_id):
        for item in self.releases:
            if item["id"] == release_id:
                return item
        raise AssertionError(f"missing release {release_id}")

    def run(self, arguments, input_text=None, allow_not_found=False):
        arguments = list(arguments)
        self.calls.append((arguments, input_text))
        if arguments[:2] == ["release", "upload"]:
            self.upload(arguments)
            return ""
        self.assert_api_prefix(arguments)
        method = arguments[arguments.index("--method") + 1]
        endpoint = arguments[-1]
        payload = json.loads(input_text) if input_text is not None else None
        return json.dumps(self.api(method, endpoint, payload, allow_not_found))

    @staticmethod
    def assert_api_prefix(arguments):
        if arguments[:4] != ["api", "--hostname", "github.com", "--method"] or len(arguments) < 6:
            raise AssertionError(f"unexpected gh api arguments: {arguments}")
        if "immutable-releases" in " ".join(arguments):
            raise AssertionError("runner must not call the admin immutable-releases endpoint")

    def upload(self, arguments):
        if "--clobber" in arguments:
            raise AssertionError("upload must never use --clobber")
        tag = arguments[2]
        repo_index = arguments.index("--repo")
        if arguments[repo_index + 1] != f"github.com/{g.REPO}":
            raise AssertionError("wrong release upload repository")
        paths = [Path(item) for item in arguments[3:repo_index]]
        matches = [item for item in self.releases if item["tag_name"] == tag and item["draft"]]
        if len(matches) != 1:
            raise g.release.CheckError("no unique draft release for upload")
        release_id = matches[0]["id"]
        for index, path in enumerate(paths):
            if self.upload_fail and index == 1:
                raise g.release.CheckError("upload failed partway through")
            data = path.read_bytes()
            if any(item["name"] == path.name for item in self.assets[release_id]):
                raise g.release.CheckError(f"asset {path.name} already exists")
            self.assets[release_id].append(
                {
                    "id": self.next_asset_id,
                    "name": path.name,
                    "size": len(data),
                    "digest": "sha256:" + digest(data),
                    "state": "uploaded",
                }
            )
            self.next_asset_id += 1
            self.uploaded.append(path.name)
        if self.after_upload is not None:
            self.after_upload(self)

    def api(self, method, endpoint, payload, allow_not_found):
        if method == "GET" and endpoint == f"{g.REPO_API}/commits/main":
            return {"sha": self.main}
        tag_prefix = f"{g.REPO_API}/git/ref/tags/"
        if method == "GET" and endpoint.startswith(tag_prefix):
            tag = unquote(endpoint[len(tag_prefix):])
            if tag in self.tags:
                return self.tags[tag]
            if allow_not_found:
                return None
            raise g.release.CheckError("HTTP 404 not found")
        if method == "POST" and endpoint == f"{g.REPO_API}/git/refs":
            if self.create_tag_fail:
                raise g.release.CheckError("tag creation failed")
            ref = payload["ref"]
            tag = ref.removeprefix("refs/tags/")
            if tag in self.tags:
                raise g.release.CheckError("reference already exists")
            self.tags[tag] = {
                "ref": ref,
                "object": {"sha": payload["sha"], "type": "commit"},
            }
            return self.tags[tag]
        if method == "POST" and endpoint == f"{g.REPO_API}/releases":
            self.create_payloads.append(payload)
            release_id = self.next_release_id
            self.next_release_id += 1
            item = {
                "id": release_id,
                "tag_name": payload["tag_name"],
                "target_commitish": payload.get("target_commitish"),
                "name": payload.get("name"),
                "body": payload.get("body"),
                "draft": payload.get("draft"),
                "prerelease": payload.get("prerelease"),
                "immutable": False,
                "assets": [],
            }
            self.releases.append(item)
            self.assets[release_id] = []
            return item
        if method == "GET" and endpoint == f"{g.REPO_API}/releases{g.RELEASE_QUERY}":
            return [self.releases]
        assets_match = re.fullmatch(
            re.escape(f"{g.REPO_API}/releases") + r"/(\d+)/assets\?per_page=100", endpoint
        )
        if method == "GET" and assets_match:
            release_id = int(assets_match.group(1))
            self.release(release_id)
            return self.assets[release_id]
        release_match = re.fullmatch(
            re.escape(f"{g.REPO_API}/releases") + r"/(\d+)", endpoint
        )
        if method == "GET" and release_match:
            release_id = int(release_match.group(1))
            item = dict(self.release(release_id))
            item["assets"] = self.assets[release_id]
            return item
        if method == "PATCH" and release_match:
            release_id = int(release_match.group(1))
            self.publish_payloads.append(payload)
            if self.publish_fail:
                raise g.release.CheckError("publish request failed")
            item = self.release(release_id)
            published = item["draft"] and payload.get("draft") is False
            for key in ("draft", "prerelease", "name", "body"):
                if key in payload:
                    item[key] = payload[key]
            if published:
                item["immutable"] = self.published_immutable
                item["published_at"] = "2026-12-22T00:00:00Z"
                if self.after_publish is not None:
                    self.after_publish(self)
            result = dict(item)
            result["assets"] = self.assets[release_id]
            return result
        raise AssertionError(f"unexpected API call {method} {endpoint}")


class DirectoryTests(unittest.TestCase):
    def test_exact_directory_assets_and_checksums(self):
        root = make_directory(self)
        assets, notes = g.inspect_directory(root, VERSION)
        self.assertEqual(set(assets), set(g.artifact_names(VERSION)))
        self.assertIn(f"ServiceBusLite.Mcp.{VERSION}.nupkg", assets)
        self.assertIn(f"ServiceBusLite.Testcontainers.{VERSION}.nupkg", assets)
        self.assertIn("Verified draft", notes)
        self.assertEqual(assets["SHA256SUMS"]["sha256"], digest((root / "SHA256SUMS").read_bytes()))

    def test_rejects_missing_extra_symlink_empty_and_tampered_files(self):
        root = make_directory(self)
        (root / "extra.txt").write_text("extra", encoding="utf-8")
        with self.assertRaises(g.release.CheckError):
            g.inspect_directory(root, VERSION)
        (root / "extra.txt").unlink()
        (root / "LICENSE").write_text("tampered\n", encoding="utf-8")
        with self.assertRaises(g.release.CheckError):
            g.inspect_directory(root, VERSION)

        root = make_directory(self)
        (root / "LICENSE").unlink()
        (root / "LICENSE").symlink_to(root / "THIRD-PARTY-NOTICES.md")
        with self.assertRaises(g.release.CheckError):
            g.inspect_directory(root, VERSION)

        root = make_directory(self)
        (root / "LICENSE").write_bytes(b"")
        with self.assertRaises(g.release.CheckError):
            g.inspect_directory(root, VERSION)

        root = make_directory(self)
        (root / "multiarch.json").unlink()
        with self.assertRaises(g.release.CheckError):
            g.inspect_directory(root, VERSION)

        root = make_directory(self)
        (root / f"ServiceBusLite.Mcp.{VERSION}.nupkg").unlink()
        with self.assertRaises(g.release.CheckError):
            g.inspect_directory(root, VERSION)

        root = make_directory(self)
        (root / f"ServiceBusLite.Testcontainers.{VERSION}.nupkg").unlink()
        with self.assertRaises(g.release.CheckError):
            g.inspect_directory(root, VERSION)

    def test_rejects_malformed_duplicate_or_incomplete_checksums(self):
        root = make_directory(self)
        lines = (root / "SHA256SUMS").read_text(encoding="utf-8").splitlines()
        (root / "SHA256SUMS").write_text("\n".join(lines[:-1]) + "\n", encoding="utf-8")
        with self.assertRaises(g.release.CheckError):
            g.inspect_directory(root, VERSION)

        root = make_directory(self)
        lines = (root / "SHA256SUMS").read_text(encoding="utf-8").splitlines()
        (root / "SHA256SUMS").write_text(
            "\n".join([*lines, lines[0]]) + "\n", encoding="utf-8"
        )
        with self.assertRaises(g.release.CheckError):
            g.inspect_directory(root, VERSION)

        root = make_directory(self)
        (root / "SHA256SUMS").write_text("not a checksum line\n", encoding="utf-8")
        with self.assertRaises(g.release.CheckError):
            g.inspect_directory(root, VERSION)


class ValidationTests(unittest.TestCase):
    def expected(self):
        return {"a": {"size": 3, "sha256": "2" * 64}}

    def asset(self):
        return [{"name": "a", "size": 3, "digest": "sha256:" + "2" * 64, "state": "uploaded"}]

    def test_verify_assets_requires_exact_names_sizes_digests_and_states(self):
        g.verify_assets(self.asset(), self.expected())
        for assets in (
            [],
            self.asset() + [dict(self.asset()[0], name="b")],
            self.asset() + self.asset(),
            [dict(self.asset()[0], size=4)],
            [dict(self.asset()[0], digest="sha256:" + "3" * 64)],
            [dict(self.asset()[0], digest=None)],
            [dict(self.asset()[0], state="starter")],
            {"name": "a"},
            [{"name": "a", "size": 3, "digest": "sha256:" + "2" * 64}, "bad"],
        ):
            with self.assertRaises(g.release.CheckError):
                g.verify_assets(assets, self.expected())

    def test_run_gh_distinguishes_not_found_from_other_failures(self):
        with patch.object(g.subprocess, "run") as run:
            run.return_value = types.SimpleNamespace(
                returncode=1, stdout="", stderr="gh: Not Found (HTTP 404)"
            )
            self.assertIsNone(g.run_gh(["api", "x"], allow_not_found=True))
            with self.assertRaises(g.release.CheckError):
                g.run_gh(["api", "x"])
            run.return_value = types.SimpleNamespace(
                returncode=1, stdout="", stderr="gh: Server Error (HTTP 500)"
            )
            with self.assertRaises(g.release.CheckError):
                g.run_gh(["api", "x"], allow_not_found=True)
            run.side_effect = OSError("gh missing")
            with self.assertRaises(g.release.CheckError):
                g.run_gh(["api", "x"])

    def test_api_rejects_invalid_json(self):
        with patch.object(g, "run_gh", return_value="not-json"):
            with self.assertRaises(g.release.CheckError):
                g.api("GET", "repos/x/y")

    def test_immutability_confirmation_is_explicit_and_exact(self):
        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(g.release.CheckError):
                g.check_immutability_confirmation()
        for value in ("TRUE", "1", "yes", "true "):
            with patch.dict(os.environ, {"IMMUTABILITY_CONFIRMED": value}, clear=True):
                with self.assertRaises(g.release.CheckError):
                    g.check_immutability_confirmation()
        with patch.dict(os.environ, {"IMMUTABILITY_CONFIRMED": "true"}, clear=True):
            g.check_immutability_confirmation()

    def test_release_list_pagination_shapes(self):
        for response, expected in (([[]], []), ([[{"a": 1}]], [{"a": 1}]), ([{"a": 1}], [{"a": 1}])):
            with patch.object(g, "api", return_value=response):
                self.assertEqual(g.list_releases(), expected)
        for response in ({}, [[1]], [{"a": 1}, []]):
            with patch.object(g, "api", return_value=response):
                with self.assertRaises(g.release.CheckError):
                    g.list_releases()


class FinalizeTests(unittest.TestCase):
    def setUp(self):
        self.directory = make_directory(self)
        environment = patch.dict(os.environ, {"IMMUTABILITY_CONFIRMED": "true"})
        environment.start()
        self.addCleanup(environment.stop)

    def run_finalize(self, fake, directory=None):
        with patch.object(g, "run_gh", side_effect=fake.run):
            return g.finalize(directory or self.directory, VERSION, COMMIT)

    def assert_no_mutations(self, fake):
        mutating = [
            arguments for arguments, _ in fake.calls
            if arguments[:2] == ["release", "upload"]
            or any(item in arguments for item in ("POST", "PATCH", "DELETE", "PUT"))
        ]
        self.assertEqual([], mutating)

    def test_finalizes_immutable_prerelease_exact_assets(self):
        fake = FakeGitHub()
        final = self.run_finalize(fake)
        self.assertEqual(final["id"], 10)
        self.assertFalse(final["draft"])
        self.assertTrue(final["prerelease"])
        self.assertTrue(final["immutable"])
        self.assertEqual(fake.tags[TAG]["object"], {"sha": COMMIT, "type": "commit"})
        self.assertEqual(
            fake.create_payloads,
            [
                {
                    "tag_name": TAG,
                    "target_commitish": COMMIT,
                    "name": TAG,
                    "body": (self.directory / "release-notes.md").read_text(encoding="utf-8"),
                    "draft": True,
                    "prerelease": True,
                    "make_latest": "false",
                }
            ],
        )
        self.assertEqual(
            fake.publish_payloads,
            [{"draft": False, "prerelease": True, "make_latest": "false"}],
        )
        self.assertEqual(set(fake.uploaded), set(g.artifact_names(VERSION)))
        self.assertEqual({item["name"] for item in fake.assets[10]}, set(g.artifact_names(VERSION)))
        upload_call = next(
            arguments for arguments, _ in fake.calls if arguments[:2] == ["release", "upload"]
        )
        self.assertNotIn("--clobber", upload_call)
        self.assertFalse(any("immutable-releases" in " ".join(call) for call, _ in fake.calls))

    def test_requires_owner_immutability_confirmation_before_api(self):
        fake = FakeGitHub()
        called = Mock(side_effect=AssertionError("must not call gh"))
        with patch.dict(os.environ, {"IMMUTABILITY_CONFIRMED": "false"}):
            with patch.object(g, "run_gh", side_effect=called):
                with self.assertRaises(g.release.CheckError):
                    g.finalize(self.directory, VERSION, COMMIT)
        called.assert_not_called()
        with patch.dict(os.environ, {}, clear=True):
            with patch.object(g, "run_gh", side_effect=fake.run):
                with self.assertRaises(g.release.CheckError):
                    g.finalize(self.directory, VERSION, COMMIT)
        self.assertEqual([], fake.calls)

    def test_preflight_rejects_main_moved_existing_tag_or_release_without_mutation(self):
        cases = []
        fake = FakeGitHub()
        fake.main = "9" * 40
        cases.append(fake)
        fake = FakeGitHub()
        fake.tags[TAG] = {"ref": f"refs/tags/{TAG}", "object": {"sha": COMMIT, "type": "commit"}}
        cases.append(fake)
        for draft in (True, False):
            fake = FakeGitHub()
            fake.releases.append(
                {
                    "id": 99,
                    "tag_name": TAG,
                    "draft": draft,
                    "prerelease": True,
                }
            )
            cases.append(fake)
        for fake in cases:
            with self.assertRaises(g.release.CheckError):
                self.run_finalize(fake)
            self.assert_no_mutations(fake)

    def test_stable_release_becomes_latest_only_on_publication(self):
        fake = FakeGitHub()
        with patch.object(g, "run_gh", side_effect=fake.run):
            final = g.finalize(make_directory(self, "0.1.0"), "0.1.0", COMMIT)
        self.assertTrue(final["immutable"])
        self.assertFalse(final["prerelease"])
        self.assertEqual(final["tag_name"], "v0.1.0")
        self.assertFalse(fake.create_payloads[0]["prerelease"])
        self.assertEqual(fake.create_payloads[0]["make_latest"], "false")
        self.assertEqual(fake.publish_payloads, [{"draft": False, "prerelease": False, "make_latest": "true"}])
        self.assertEqual(set(fake.uploaded), set(g.artifact_names("0.1.0")))

    def test_rejects_unsupported_version_and_bad_commit_before_api(self):
        called = Mock(side_effect=AssertionError("must not call gh"))
        with patch.object(g, "run_gh", side_effect=called):
            for version, commit in (
                ("1.2.3", COMMIT),
                ("1.2.3+build", COMMIT),
                ("0.1.0+build", COMMIT),
                ("0.1.0-rc.1", COMMIT),
                (VERSION, "1" * 39),
                (VERSION, "A" * 40),
                (VERSION, "g" * 40),
            ):
                with self.subTest(version=version, commit=commit):
                    with self.assertRaises(g.release.CheckError):
                        g.finalize(self.directory, version, commit)
        called.assert_not_called()

    def test_partial_upload_fails_closed_without_publish(self):
        fake = FakeGitHub()
        fake.upload_fail = True
        with self.assertRaises(g.release.CheckError) as caught:
            self.run_finalize(fake)
        self.assertIn("not published", str(caught.exception))
        self.assertEqual(1, len(fake.uploaded))
        self.assertEqual([], fake.publish_payloads)
        self.assertTrue(fake.releases[0]["draft"])
        self.assertTrue(all("DELETE" not in call for call, _ in fake.calls))

    def test_server_asset_mismatch_fails_closed_without_publish(self):
        fake = FakeGitHub()

        def corrupt(server):
            server.assets[10][0]["digest"] = "sha256:" + "0" * 64

        fake.after_upload = corrupt
        with self.assertRaises(g.release.CheckError) as caught:
            self.run_finalize(fake)
        self.assertIn("Server SHA-256 mismatch", str(caught.exception))
        self.assertEqual([], fake.publish_payloads)

    def test_prepublish_rechecks_target_and_confirmation(self):
        for change in ("main", "confirmation"):
            with self.subTest(change=change):
                directory = make_directory(self)
                fake = FakeGitHub()

                def mutate(server, change=change):
                    if change == "main":
                        server.main = "8" * 40
                    else:
                        os.environ["IMMUTABILITY_CONFIRMED"] = "false"

                fake.after_upload = mutate
                with patch.dict(os.environ, {"IMMUTABILITY_CONFIRMED": "true"}):
                    with self.assertRaises(g.release.CheckError):
                        self.run_finalize(fake, directory)
                self.assertEqual([], fake.publish_payloads)
                self.assertTrue(fake.releases[0]["draft"])

    def test_publish_failure_is_reported_as_ambiguous(self):
        fake = FakeGitHub()
        fake.publish_fail = True
        with self.assertRaises(g.release.CheckError) as caught:
            self.run_finalize(fake)
        self.assertIn("ambiguous", str(caught.exception))
        self.assertEqual(1, len(fake.publish_payloads))

    def test_final_verification_rejects_false_immutable_flag(self):
        fake = FakeGitHub()
        fake.published_immutable = False
        with self.assertRaises(g.release.CheckError) as caught:
            self.run_finalize(fake)
        self.assertIn("immutable=true", str(caught.exception))

    def test_final_verification_rejects_wrong_tag_commit(self):
        fake = FakeGitHub()

        def retarget(server):
            server.tags[TAG]["object"]["sha"] = "7" * 40

        fake.after_publish = retarget
        with self.assertRaises(g.release.CheckError) as caught:
            self.run_finalize(fake)
        self.assertIn("does not point at commit", str(caught.exception))


if __name__ == "__main__":
    unittest.main()
