from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from test_report import report


def trx(method="Example", outcome="Passed", duration="00:00:02.5000000"):
    return f"""<TestRun xmlns="urn:trx">
      <TestDefinitions><UnitTest id="1" name="SECRET">
        <TestMethod className="ServiceBusLite.Tests.Sample" name="{method}"/>
      </UnitTest></TestDefinitions>
      <Results>
        <UnitTestResult testId="1" testName="Example(SECRET)" outcome="{outcome}" duration="{duration}">
          <Output><StdOut>SECRET</StdOut><ErrorInfo>
            <Message>System.Net.Sockets.SocketException : SECRET</Message>
            <StackTrace>in /SECRET.cs:line 99</StackTrace>
          </ErrorInfo></Output>
        </UnitTestResult>
      </Results>
    </TestRun>"""


class ReportTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def test_nested_files_and_safe_diagnostics(self):
        group = self.root / "sessions"
        group.mkdir()
        (group / "failed.trx").write_text(trx(outcome="Failed"))
        (self.root / "skipped.trx").write_text(trx(outcome="NotExecuted"))
        (self.root / "passed.trx").write_text(trx())
        text = report(self.root)
        self.assertIn("3 total · 1 passed · 1 failed · 1 skipped", text)
        self.assertIn("`ServiceBusLite.Tests.Sample.Example` — `System.Net.Sockets.SocketException`, line 99", text)
        self.assertNotIn("SECRET", text)

    def test_unsafe_names_and_unknown_errors(self):
        data = trx("Example(SECRET)", "Failed").replace("System.Net.Sockets.SocketException", "SECRET")
        (self.root / "unsafe.trx").write_text(data)
        text = report(self.root)
        self.assertIn("(name unavailable)", text)
        self.assertNotIn("SECRET", text)

    def test_twenty_slowest_results(self):
        for i in range(25):
            (self.root / f"{i}.trx").write_text(trx(f"Case_{i}", duration=f"00:00:{i:02}"))
        rows = [line for line in report(self.root).splitlines() if "Case_" in line]
        self.assertEqual(len(rows), 20)
        self.assertIn("24.000s", rows[0])
        self.assertIn("5.000s", rows[-1])

    def test_missing_symlinked_or_invalid_results_fail_without_disclosure(self):
        path = self.root / "SECRET.trx"
        path.symlink_to(__file__)
        with self.assertRaises(ValueError):
            report(self.root)
        path.unlink()
        for data in (None, "<SECRET>", "<TestRun/>", "<!DOCTYPE SECRET>" + trx(),
                     trx(duration="SECRET"), trx().replace('outcome="Passed"', "")):
            if data is not None:
                path.write_text(data)
            result = subprocess.run([sys.executable, Path(__file__).with_name("test_report.py"), self.root],
                                    capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(result.stdout, "")
            self.assertNotIn("SECRET", result.stderr)
            self.assertNotIn("Traceback", result.stderr)
