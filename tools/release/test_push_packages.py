from pathlib import Path
import subprocess
import tempfile
import unittest


class PackagePushTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        dotnet = self.root / "dotnet"
        dotnet.write_text("""#!/bin/sh
echo "$@" >> calls
if [ "$5" = github ]; then
    [ "$NuGetPackageSourceCredentials_github" = 'Username=owner;Password=test-key' ] || exit 2
fi
[ "$3" != "$FAIL_ON" ] || exit 42
""")
        dotnet.chmod(0o700)

    def push(self, registry, fail_on=""):
        return subprocess.run(
            ["/bin/bash", Path(__file__).with_name("push_packages.sh"), registry],
            env=dict(PATH=str(self.root), RUNNER_TEMP=str(self.root), KEY="test-key",
                     VERSION="1.0.0-preview.1", GITHUB_ACTOR="owner", FAIL_ON=fail_on),
            capture_output=True, text=True)

    def test_exact_packages_and_sources(self):
        for registry, source in (("nuget", "https://api.nuget.org/v3/index.json"),
                                 ("github-packages", "github")):
            with self.subTest(registry=registry):
                result = self.push(registry)
                self.assertEqual(result.returncode, 0, result.stderr)
                calls = self.root / "calls"
                self.assertEqual(calls.read_text().splitlines(), [
                    f"nuget push assets/{name}.1.0.0-preview.1.nupkg --source {source} --api-key test-key --no-symbols"
                    for name in ("ServiceBusLite", "ServiceBusLite.Aspire.Hosting", "ServiceBusLite.Testing",
                                 "ServiceBusLite.Mcp", "ServiceBusLite.Testcontainers")
                ])
                calls.unlink()
        config = (self.root / "NuGet.Config").read_text()
        self.assertIn("https://nuget.pkg.github.com/tombiddulph/index.json", config)
        self.assertNotIn("test-key", config)

    def test_stops_on_first_failure(self):
        result = self.push("nuget", "assets/ServiceBusLite.Aspire.Hosting.1.0.0-preview.1.nupkg")
        self.assertEqual(result.returncode, 42)
        self.assertEqual(len((self.root / "calls").read_text().splitlines()), 2)

    def test_unknown_registry_never_pushes(self):
        self.assertNotEqual(self.push("unknown").returncode, 0)
        self.assertFalse((self.root / "calls").exists())
