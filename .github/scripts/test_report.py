"""Summarise the VSTest TRX files without exposing arguments, messages or paths."""

from collections import Counter
from pathlib import Path
import re
import sys
import xml.etree.ElementTree as ET

IDENTIFIER = r"[A-Za-z_][A-Za-z0-9_]*"
DIAGNOSTICS = {
    "System.TimeoutException", "System.InvalidOperationException",
    "System.ObjectDisposedException", "System.ArgumentException",
    "System.ArgumentOutOfRangeException", "System.Net.Http.HttpRequestException",
    "System.Net.Sockets.SocketException", "System.OperationCanceledException",
    "System.Threading.Tasks.TaskCanceledException", "System.IO.IOException",
    "Azure.Messaging.ServiceBus.ServiceBusException", "Microsoft.Data.Sqlite.SqliteException",
    "ServiceBusLite.Management.Local.LocalChannelException", "ModelContextProtocol.McpException",
    "Xunit.Sdk.XunitException", "Xunit.Sdk.EqualException", "Xunit.Sdk.NotNullException",
    "Xunit.Sdk.NullException", "Xunit.Sdk.InRangeException", "Xunit.Sdk.SingleException",
    "Xunit.Sdk.EmptyException", "Xunit.Sdk.NotEmptyException", "Xunit.Sdk.ContainsException",
    "Xunit.Sdk.DoesNotContainException", "Xunit.Sdk.ThrowsException", "Xunit.Sdk.FailException",
    "Assert.Equal()", "Assert.NotEqual()", "Assert.True()", "Assert.False()",
    "Assert.Null()", "Assert.NotNull()", "Assert.InRange()", "Assert.Single()",
    "Assert.Empty()", "Assert.NotEmpty()", "Assert.Contains()", "Assert.DoesNotContain()",
    "Assert.Throws()", "Assert.ThrowsAsync()", "Assert.Same()", "Assert.NotSame()",
}
SERVICE_BUS_FAILURE_REASONS = {
    "GeneralError",
    "MessageLockLost",
    "MessageNotFound",
    "MessageSizeExceeded",
    "MessagingEntityAlreadyExists",
    "MessagingEntityDisabled",
    "MessagingEntityNotFound",
    "QuotaExceeded",
    "ServiceBusy",
    "ServiceCommunicationProblem",
    "ServiceTimeout",
    "SessionCannotBeLocked",
    "SessionLockLost",
}


def safe_name(method):
    # Display names can include theory data. Only emit validated source identifiers.
    if method is not None:
        cls, name = method.get("className", ""), method.get("name", "")
        if (re.fullmatch(rf"ServiceBusLite(?:\.{IDENTIFIER})+", cls)
                and re.fullmatch(IDENTIFIER, name) and len(cls) + len(name) <= 512):
            return f"`{cls}.{name}`"
    return "(name unavailable)"


def diagnostic(result):
    error = result.find("{*}Output/{*}ErrorInfo")
    if error is None:
        return ""
    message = error.findtext("{*}Message") or ""
    stack = error.findtext("{*}StackTrace") or ""
    # Only return known labels and numeric locations, never the underlying text.
    label = re.split(r"[:\s]", message.strip(), maxsplit=1)[0]
    details = [f"`{label}`"] if label in DIAGNOSTICS else []
    if label == "Azure.Messaging.ServiceBus.ServiceBusException":
        reasons = [reason for reason in re.findall(r"\(([A-Za-z]+)\)", message)
                   if reason in SERVICE_BUS_FAILURE_REASONS]
        if reasons:
            details.append(f"`{reasons[-1]}`")
    line = re.search(r":line ([0-9]{1,7})\b", stack)
    if line:
        details.append(f"line {line[1]}")
    return " — " + ", ".join(details) if details else ""


def cases(path):
    with path.open("rb") as source:
        data = source.read(64 * 1024 * 1024 + 1)
    if len(data) > 64 * 1024 * 1024 or "<!DOCTYPE" in data.decode("utf-8-sig"):
        raise ValueError
    root = ET.fromstring(data)
    names = {test.attrib["id"]: safe_name(test.find("{*}TestMethod"))
             for test in root.findall("{*}TestDefinitions/{*}UnitTest")}
    results = root.findall("{*}Results/{*}UnitTestResult")
    if not results:
        raise ValueError
    for result in results:
        name = names.get(result.get("testId"), "(name unavailable)")
        duration = result.get("duration", "00:00:00")
        if not re.fullmatch(r"[0-9]{2}:[0-5][0-9]:[0-5][0-9](?:\.[0-9]{1,7})?", duration):
            raise ValueError
        hours, minutes, seconds = duration.split(":")
        elapsed = int(hours) * 3600 + int(minutes) * 60 + float(seconds)
        yield name, elapsed, result


def report(directory):
    counts, failures, timings = Counter(), [], []
    for path in directory.rglob("*.trx"):
        if path.is_symlink() or not path.is_file():
            continue
        for name, elapsed, result in cases(path):
            outcome = result.attrib["outcome"]
            counts[outcome] += 1
            if outcome != "NotExecuted":
                timings.append((elapsed, name))
            if outcome not in {"Passed", "NotExecuted"}:
                failures.append(f"- {name}{diagnostic(result)}")
    if not counts:
        raise ValueError
    lines = [
        "## .NET test results", "",
        f"{sum(counts.values())} total · {counts['Passed']} passed · "
        f"{len(failures)} failed · {counts['NotExecuted']} skipped", "",
        "### Failed tests", "", *(sorted(failures) or ["None."]), "",
        "### Slowest tests", "", "| Duration | Test |", "| ---: | --- |",
    ]
    for elapsed, name in sorted(timings, reverse=True)[:20]:
        lines.append(f"| {elapsed:.3f}s | {name} |")
    return "\n".join(lines)


if __name__ == "__main__":
    try:
        directory, = sys.argv[1:]
        print(report(Path(directory)))
    except (OSError, ValueError, LookupError, ET.ParseError):
        sys.exit("Unable to summarise .NET test results.")
