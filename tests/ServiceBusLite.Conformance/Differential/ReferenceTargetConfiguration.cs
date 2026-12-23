using System.Globalization;
using System.Net;
using Xunit;

namespace ServiceBusLite.Conformance.Differential;

public enum ReferenceTargetKind
{
    MicrosoftEmulator,
    Azure
}

public sealed record ReferenceTargetConfiguration(
    ReferenceTargetKind Kind,
    string MessagingConnectionString,
    string AdministrationConnectionString,
    string? DedicatedNamespace,
    TimeSpan ScenarioTimeout);

public sealed class ReferenceTargetConfigurationException(string message) : Exception(message);

public static class ReferenceTargetEnvironment
{
    public const string TargetVariable = "SERVICEBUS_DIFFERENTIAL_TARGET";
    public const string TimeoutVariable = "SERVICEBUS_DIFFERENTIAL_TIMEOUT_SECONDS";
    public const string LongSessionVariable = "SERVICEBUS_DIFFERENTIAL_LONG_REFERENCE";

    public static readonly string[] OptInVariables =
    [
        TargetVariable,
        TimeoutVariable,
        "SERVICEBUS_EMULATOR_REFERENCE_CONNECTION_STRING",
        "SERVICEBUS_EMULATOR_REFERENCE_ADMIN_CONNECTION_STRING",
        "SERVICEBUS_EMULATOR_REFERENCE_ALLOW_DEDICATED_TARGET",
        "SERVICEBUS_AZURE_REFERENCE_CONNECTION_STRING",
        "SERVICEBUS_AZURE_REFERENCE_ADMIN_CONNECTION_STRING",
        "SERVICEBUS_AZURE_REFERENCE_DEDICATED_NAMESPACE",
        "SERVICEBUS_AZURE_REFERENCE_ALLOW_DEDICATED_TARGET"
    ];

    public static bool IsAnyOptInVariableSet(Func<string, string?>? getEnvironment = null)
    {
        getEnvironment ??= Environment.GetEnvironmentVariable;
        return OptInVariables.Any(name => !string.IsNullOrWhiteSpace(getEnvironment(name)));
    }

    public static ReferenceTargetKind? GetRequestedTargetKind(Func<string, string?>? getEnvironment = null)
    {
        getEnvironment ??= Environment.GetEnvironmentVariable;
        return getEnvironment(TargetVariable) switch
        {
            "MicrosoftEmulator" => ReferenceTargetKind.MicrosoftEmulator,
            "Azure" => ReferenceTargetKind.Azure,
            _ => null
        };
    }

    public static ReferenceTargetConfiguration Load(
        Func<string, string?>? getEnvironment = null, bool longSession = false)
    {
        getEnvironment ??= Environment.GetEnvironmentVariable;
        if (longSession && !IsYes(getEnvironment(LongSessionVariable)))
        {
            throw new ReferenceTargetConfigurationException(
                $"Set {LongSessionVariable}=YES to authorize a five-minute reference session handler.");
        }

        var kind = getEnvironment(TargetVariable) switch
        {
            "MicrosoftEmulator" => ReferenceTargetKind.MicrosoftEmulator,
            "Azure" => ReferenceTargetKind.Azure,
            _ => throw new ReferenceTargetConfigurationException(
                $"{TargetVariable} must be set to MicrosoftEmulator or Azure for an explicitly authorized dedicated target.")
        };
        var timeout = ReadTimeout(getEnvironment(TimeoutVariable));
        if (longSession)
        {
            timeout += SessionProcessorScenario.LongDelay;
        }

        return kind == ReferenceTargetKind.MicrosoftEmulator
            ? LoadEmulator(getEnvironment, timeout)
            : LoadAzure(getEnvironment, timeout);
    }

    private static ReferenceTargetConfiguration LoadEmulator(Func<string, string?> getEnvironment, TimeSpan timeout)
    {
        if (!IsYes(getEnvironment("SERVICEBUS_EMULATOR_REFERENCE_ALLOW_DEDICATED_TARGET")))
        {
            throw new ReferenceTargetConfigurationException(
                "Set SERVICEBUS_EMULATOR_REFERENCE_ALLOW_DEDICATED_TARGET=YES only for an authorized, dedicated, empty Microsoft emulator target.");
        }

        var messaging = getEnvironment("SERVICEBUS_EMULATOR_REFERENCE_CONNECTION_STRING");
        var administration = getEnvironment("SERVICEBUS_EMULATOR_REFERENCE_ADMIN_CONNECTION_STRING");
        var messagingEndpoint = ParseConnectionString("SERVICEBUS_EMULATOR_REFERENCE_CONNECTION_STRING", messaging);
        var adminEndpoint = ParseConnectionString("SERVICEBUS_EMULATOR_REFERENCE_ADMIN_CONNECTION_STRING", administration);
        if (!messagingEndpoint.UseDevelopmentEmulator || !adminEndpoint.UseDevelopmentEmulator)
        {
            throw new ReferenceTargetConfigurationException(
                "Microsoft emulator connection strings must contain UseDevelopmentEmulator=true.");
        }
        if (!IsLoopback(messagingEndpoint.Host) || !IsLoopback(adminEndpoint.Host))
        {
            throw new ReferenceTargetConfigurationException(
                "Microsoft emulator messaging and administration endpoints must use a loopback host.");
        }

        return new ReferenceTargetConfiguration(
            ReferenceTargetKind.MicrosoftEmulator, messaging!, administration!, null, timeout);
    }

    private static ReferenceTargetConfiguration LoadAzure(Func<string, string?> getEnvironment, TimeSpan timeout)
    {
        if (!IsYes(getEnvironment("SERVICEBUS_AZURE_REFERENCE_ALLOW_DEDICATED_TARGET")))
        {
            throw new ReferenceTargetConfigurationException(
                "Set SERVICEBUS_AZURE_REFERENCE_ALLOW_DEDICATED_TARGET=YES only for an authorized, dedicated, empty Azure Service Bus namespace.");
        }

        var expectedNamespace = getEnvironment("SERVICEBUS_AZURE_REFERENCE_DEDICATED_NAMESPACE");
        if (string.IsNullOrWhiteSpace(expectedNamespace))
        {
            throw new ReferenceTargetConfigurationException(
                "Set SERVICEBUS_AZURE_REFERENCE_DEDICATED_NAMESPACE to the exact dedicated namespace host.");
        }
        expectedNamespace = expectedNamespace.Trim().TrimEnd('/');
        var messaging = getEnvironment("SERVICEBUS_AZURE_REFERENCE_CONNECTION_STRING");
        var administration = getEnvironment("SERVICEBUS_AZURE_REFERENCE_ADMIN_CONNECTION_STRING");
        if (string.IsNullOrWhiteSpace(administration))
        {
            administration = messaging;
        }
        var messagingEndpoint = ParseConnectionString("SERVICEBUS_AZURE_REFERENCE_CONNECTION_STRING", messaging);
        var adminEndpoint = ParseConnectionString("SERVICEBUS_AZURE_REFERENCE_ADMIN_CONNECTION_STRING", administration);
        if (messagingEndpoint.UseDevelopmentEmulator || adminEndpoint.UseDevelopmentEmulator)
        {
            throw new ReferenceTargetConfigurationException(
                "Azure reference connection strings must not contain UseDevelopmentEmulator=true.");
        }
        if (IsLoopback(messagingEndpoint.Host) || IsLoopback(adminEndpoint.Host))
        {
            throw new ReferenceTargetConfigurationException(
                "Azure reference endpoints must not use a loopback host; use the MicrosoftEmulator target for local emulators.");
        }
        if (!string.Equals(messagingEndpoint.Host, expectedNamespace, StringComparison.OrdinalIgnoreCase) ||
            !string.Equals(adminEndpoint.Host, expectedNamespace, StringComparison.OrdinalIgnoreCase))
        {
            throw new ReferenceTargetConfigurationException(
                "Reference connection string endpoints must match SERVICEBUS_AZURE_REFERENCE_DEDICATED_NAMESPACE.");
        }

        return new ReferenceTargetConfiguration(
            ReferenceTargetKind.Azure, messaging!, administration!, expectedNamespace, timeout);
    }

    private static ParsedConnection ParseConnectionString(string variable, string? value)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            throw new ReferenceTargetConfigurationException($"Set {variable} to a dedicated target connection string.");
        }
        if (value.Length > 8192 || value.Any(char.IsControl))
        {
            throw new ReferenceTargetConfigurationException($"{variable} is not a valid connection string.");
        }

        var parts = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var segment in value.Split(';', StringSplitOptions.RemoveEmptyEntries))
        {
            var separator = segment.IndexOf('=');
            if (separator <= 0)
            {
                throw new ReferenceTargetConfigurationException($"{variable} is not a valid connection string.");
            }
            parts[segment[..separator].Trim()] = segment[(separator + 1)..].Trim();
        }

        if (!parts.TryGetValue("Endpoint", out var endpointValue) ||
            !Uri.TryCreate(endpointValue, UriKind.Absolute, out var endpoint) ||
            !string.Equals(endpoint.Scheme, "sb", StringComparison.OrdinalIgnoreCase) ||
            string.IsNullOrWhiteSpace(endpoint.Host))
        {
            throw new ReferenceTargetConfigurationException($"{variable} must contain a valid sb:// Endpoint.");
        }
        var developmentEmulator = parts.TryGetValue("UseDevelopmentEmulator", out var flag) &&
            string.Equals(flag, "true", StringComparison.OrdinalIgnoreCase);
        return new ParsedConnection(endpoint.Host, developmentEmulator);
    }

    private static TimeSpan ReadTimeout(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            return TimeSpan.FromSeconds(60);
        }
        if (!int.TryParse(raw, NumberStyles.None, CultureInfo.InvariantCulture, out var seconds) ||
            seconds is < 10 or > 120)
        {
            throw new ReferenceTargetConfigurationException(
                $"{TimeoutVariable} must be an integer from 10 to 120 seconds.");
        }
        return TimeSpan.FromSeconds(seconds);
    }

    private static bool IsYes(string? value) =>
        string.Equals(value, "YES", StringComparison.Ordinal);

    private static bool IsLoopback(string host) =>
        string.Equals(host, "localhost", StringComparison.OrdinalIgnoreCase) ||
        IPAddress.TryParse(host.Trim('[', ']'), out var address) && IPAddress.IsLoopback(address);

    private sealed record ParsedConnection(string Host, bool UseDevelopmentEmulator);
}

public sealed class ReferenceConformanceFactAttribute : FactAttribute
{
    public ReferenceConformanceFactAttribute(bool longSession) : this()
    {
        if (longSession && Environment.GetEnvironmentVariable(ReferenceTargetEnvironment.LongSessionVariable) != "YES")
        {
            Skip = $"Set {ReferenceTargetEnvironment.LongSessionVariable}=YES in addition to the reference target opt-in.";
        }
    }

    public ReferenceConformanceFactAttribute() : this(0, null)
    {
    }

    public ReferenceConformanceFactAttribute(int emulatorKnownIssue, string? emulatorSkipReason)
    {
        if (!ReferenceTargetEnvironment.IsAnyOptInVariableSet())
        {
            Skip = "Set SERVICEBUS_DIFFERENTIAL_TARGET=MicrosoftEmulator or Azure and the target-specific dedicated-target opt-in variables; see docs/maintainers/differential-conformance.md. Normal CI uses local memory and SQLite targets only.";
            return;
        }
        if (emulatorKnownIssue > 0 &&
            ReferenceTargetEnvironment.GetRequestedTargetKind() == ReferenceTargetKind.MicrosoftEmulator)
        {
            Skip = emulatorSkipReason ?? $"Known Microsoft emulator deviation tracked in issue #{emulatorKnownIssue}.";
        }
    }
}
