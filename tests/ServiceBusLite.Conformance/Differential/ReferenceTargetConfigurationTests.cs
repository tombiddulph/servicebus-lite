using Xunit;

namespace ServiceBusLite.Conformance.Differential;

public sealed class ReferenceTargetConfigurationTests
{
    private const string Secret = "private-secret-marker-9182";
    private const string EmulatorMessaging =
        "Endpoint=sb://127.0.0.1:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
    private const string EmulatorAdmin =
        "Endpoint=sb://127.0.0.1:5300;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
    private const string AzureNamespace = "sbl-differential-test.servicebus.windows.net";
    private const string AzureConnection =
        $"Endpoint=sb://{AzureNamespace}/;SharedAccessKeyName=policy;SharedAccessKey={Secret};";
    private const string AzureAdminConnection =
        $"Endpoint=sb://{AzureNamespace}/;SharedAccessKeyName=policy;SharedAccessKey={Secret};";

    [Fact]
    public void No_opt_in_variables_skip_reference_discovery_without_connecting()
    {
        var environment = new Dictionary<string, string?>();
        Assert.False(ReferenceTargetEnvironment.IsAnyOptInVariableSet(Get(environment)));
        Assert.Null(ReferenceTargetEnvironment.GetRequestedTargetKind(Get(environment)));
    }

    [Fact]
    public void Long_run_flags_alone_never_enable_reference_discovery_or_authorize_a_target()
    {
        var environment = new Dictionary<string, string?>
        {
            ["SERVICEBUS_DIFFERENTIAL_LONG_LOCAL"] = "YES",
            [ReferenceTargetEnvironment.LongSessionVariable] = "YES"
        };
        Assert.False(ReferenceTargetEnvironment.IsAnyOptInVariableSet(Get(environment)));
        Assert.Throws<ReferenceTargetConfigurationException>(
            () => ReferenceTargetEnvironment.Load(Get(environment), longSession: true));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("yes")]
    [InlineData("NO")]
    public void Long_reference_session_requires_separate_exact_consent(string? consent)
    {
        foreach (var environment in new[] { AzureEnvironment(), EmulatorEnvironment() })
        {
            environment["SERVICEBUS_DIFFERENTIAL_LONG_LOCAL"] = "YES";
            environment[ReferenceTargetEnvironment.LongSessionVariable] = consent;
            var error = Assert.Throws<ReferenceTargetConfigurationException>(
                () => ReferenceTargetEnvironment.Load(Get(environment), longSession: true));
            Assert.Contains(ReferenceTargetEnvironment.LongSessionVariable, error.Message);
            Assert.DoesNotContain(Secret, error.Message);
        }
    }

    [Fact]
    public void Long_reference_session_only_extends_its_own_validated_timeout_and_keeps_target_guards()
    {
        foreach (var environment in new[] { AzureEnvironment(), EmulatorEnvironment() })
        {
            environment[ReferenceTargetEnvironment.LongSessionVariable] = "YES";
            environment[ReferenceTargetEnvironment.TimeoutVariable] = "120";
            Assert.Equal(TimeSpan.FromSeconds(120), ReferenceTargetEnvironment.Load(Get(environment)).ScenarioTimeout);
            Assert.Equal(TimeSpan.FromSeconds(425),
                ReferenceTargetEnvironment.Load(Get(environment), longSession: true).ScenarioTimeout);

            environment[ReferenceTargetEnvironment.TimeoutVariable] = "121";
            Assert.Throws<ReferenceTargetConfigurationException>(
                () => ReferenceTargetEnvironment.Load(Get(environment), longSession: true));
            environment.Remove(ReferenceTargetEnvironment.TimeoutVariable);
            environment.Remove("SERVICEBUS_AZURE_REFERENCE_ALLOW_DEDICATED_TARGET");
            environment.Remove("SERVICEBUS_EMULATOR_REFERENCE_ALLOW_DEDICATED_TARGET");
            Assert.Throws<ReferenceTargetConfigurationException>(
                () => ReferenceTargetEnvironment.Load(Get(environment), longSession: true));
        }
    }

    [Fact]
    public void Any_partial_opt_in_variable_is_detected_for_refusal_instead_of_silent_skip()
    {
        var environment = new Dictionary<string, string?>
        {
            ["SERVICEBUS_AZURE_REFERENCE_CONNECTION_STRING"] = AzureConnection
        };
        Assert.True(ReferenceTargetEnvironment.IsAnyOptInVariableSet(Get(environment)));
    }

    [Fact]
    public void Unknown_or_missing_target_is_refused_without_echoing_values()
    {
        foreach (var target in new[] { null, "Production", "Shared" })
        {
            var environment = new Dictionary<string, string?>
            {
                [ReferenceTargetEnvironment.TargetVariable] = target,
                ["SERVICEBUS_AZURE_REFERENCE_CONNECTION_STRING"] = AzureConnection
            };
            var error = Assert.Throws<ReferenceTargetConfigurationException>(
                () => ReferenceTargetEnvironment.Load(Get(environment)));
            Assert.Contains(ReferenceTargetEnvironment.TargetVariable, error.Message);
            Assert.DoesNotContain(Secret, error.Message);
        }
    }

    [Fact]
    public void Emulator_requires_explicit_dedicated_consent_loopback_and_development_flag()
    {
        var valid = EmulatorEnvironment();
        var configuration = ReferenceTargetEnvironment.Load(Get(valid));
        Assert.Equal(ReferenceTargetKind.MicrosoftEmulator, configuration.Kind);
        Assert.Equal(TimeSpan.FromSeconds(60), configuration.ScenarioTimeout);
        Assert.Equal(EmulatorMessaging, configuration.MessagingConnectionString);
        Assert.Equal(EmulatorAdmin, configuration.AdministrationConnectionString);

        var noConsent = EmulatorEnvironment();
        noConsent.Remove("SERVICEBUS_EMULATOR_REFERENCE_ALLOW_DEDICATED_TARGET");
        var consentError = Assert.Throws<ReferenceTargetConfigurationException>(
            () => ReferenceTargetEnvironment.Load(Get(noConsent)));
        Assert.Contains("SERVICEBUS_EMULATOR_REFERENCE_ALLOW_DEDICATED_TARGET", consentError.Message);

        var remote = EmulatorEnvironment();
        remote["SERVICEBUS_EMULATOR_REFERENCE_CONNECTION_STRING"] =
            $"Endpoint=sb://example.servicebus.windows.net/;SharedAccessKeyName=policy;SharedAccessKey={Secret};UseDevelopmentEmulator=true;";
        var remoteError = Assert.Throws<ReferenceTargetConfigurationException>(
            () => ReferenceTargetEnvironment.Load(Get(remote)));
        Assert.Contains("loopback", remoteError.Message);
        Assert.DoesNotContain(Secret, remoteError.Message);

        var notDevelopment = EmulatorEnvironment();
        notDevelopment["SERVICEBUS_EMULATOR_REFERENCE_ADMIN_CONNECTION_STRING"] =
            "Endpoint=sb://127.0.0.1:5300;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;";
        var developmentError = Assert.Throws<ReferenceTargetConfigurationException>(
            () => ReferenceTargetEnvironment.Load(Get(notDevelopment)));
        Assert.Contains("UseDevelopmentEmulator", developmentError.Message);
    }

    [Fact]
    public void Azure_requires_named_isolated_namespace_explicit_consent_and_remote_endpoints()
    {
        var valid = AzureEnvironment();
        var configuration = ReferenceTargetEnvironment.Load(Get(valid));
        Assert.Equal(ReferenceTargetKind.Azure, configuration.Kind);
        Assert.Equal(AzureNamespace, configuration.DedicatedNamespace);
        Assert.Equal(AzureConnection, configuration.MessagingConnectionString);
        Assert.Equal(AzureConnection, configuration.AdministrationConnectionString);

        var withAdmin = AzureEnvironment();
        withAdmin["SERVICEBUS_AZURE_REFERENCE_ADMIN_CONNECTION_STRING"] = AzureAdminConnection;
        withAdmin[ReferenceTargetEnvironment.TimeoutVariable] = "45";
        var configured = ReferenceTargetEnvironment.Load(Get(withAdmin));
        Assert.Equal(TimeSpan.FromSeconds(45), configured.ScenarioTimeout);
        Assert.Equal(AzureAdminConnection, configured.AdministrationConnectionString);

        var noConsent = AzureEnvironment();
        noConsent.Remove("SERVICEBUS_AZURE_REFERENCE_ALLOW_DEDICATED_TARGET");
        Assert.Throws<ReferenceTargetConfigurationException>(
            () => ReferenceTargetEnvironment.Load(Get(noConsent)));

        var wrongNamespace = AzureEnvironment();
        wrongNamespace["SERVICEBUS_AZURE_REFERENCE_DEDICATED_NAMESPACE"] = "other.servicebus.windows.net";
        var namespaceError = Assert.Throws<ReferenceTargetConfigurationException>(
            () => ReferenceTargetEnvironment.Load(Get(wrongNamespace)));
        Assert.Contains("SERVICEBUS_AZURE_REFERENCE_DEDICATED_NAMESPACE", namespaceError.Message);
        Assert.DoesNotContain(Secret, namespaceError.Message);

        var loopback = AzureEnvironment();
        loopback["SERVICEBUS_AZURE_REFERENCE_CONNECTION_STRING"] =
            $"Endpoint=sb://127.0.0.1/;SharedAccessKeyName=policy;SharedAccessKey={Secret};";
        loopback["SERVICEBUS_AZURE_REFERENCE_DEDICATED_NAMESPACE"] = "127.0.0.1";
        var loopbackError = Assert.Throws<ReferenceTargetConfigurationException>(
            () => ReferenceTargetEnvironment.Load(Get(loopback)));
        Assert.Contains("loopback", loopbackError.Message);

        var development = AzureEnvironment();
        development["SERVICEBUS_AZURE_REFERENCE_CONNECTION_STRING"] =
            $"Endpoint=sb://{AzureNamespace}/;SharedAccessKeyName=policy;SharedAccessKey={Secret};UseDevelopmentEmulator=true;";
        var developmentError = Assert.Throws<ReferenceTargetConfigurationException>(
            () => ReferenceTargetEnvironment.Load(Get(development)));
        Assert.Contains("UseDevelopmentEmulator", developmentError.Message);
    }

    [Fact]
    public void Azure_and_emulator_opt_in_variables_are_separate()
    {
        var emulatorWithAzureVars = new Dictionary<string, string?>
        {
            [ReferenceTargetEnvironment.TargetVariable] = "MicrosoftEmulator"
        };
        Copy(AzureEnvironment(), emulatorWithAzureVars);
        var emulatorError = Assert.Throws<ReferenceTargetConfigurationException>(
            () => ReferenceTargetEnvironment.Load(Get(emulatorWithAzureVars)));
        Assert.Contains("SERVICEBUS_EMULATOR_REFERENCE_ALLOW_DEDICATED_TARGET", emulatorError.Message);

        var azureWithEmulatorVars = new Dictionary<string, string?>
        {
            [ReferenceTargetEnvironment.TargetVariable] = "Azure"
        };
        Copy(EmulatorEnvironment(), azureWithEmulatorVars);
        var azureError = Assert.Throws<ReferenceTargetConfigurationException>(
            () => ReferenceTargetEnvironment.Load(Get(azureWithEmulatorVars)));
        Assert.Contains("SERVICEBUS_AZURE_REFERENCE_ALLOW_DEDICATED_TARGET", azureError.Message);
    }

    [Fact]
    public void Both_target_selection_and_target_specific_consent_are_required()
    {
        var missingTarget = AzureEnvironment();
        missingTarget.Remove(ReferenceTargetEnvironment.TargetVariable);
        var targetError = Assert.Throws<ReferenceTargetConfigurationException>(
            () => ReferenceTargetEnvironment.Load(Get(missingTarget)));
        Assert.Contains(ReferenceTargetEnvironment.TargetVariable, targetError.Message);

        var azureWithoutConsent = AzureEnvironment();
        azureWithoutConsent.Remove("SERVICEBUS_AZURE_REFERENCE_ALLOW_DEDICATED_TARGET");
        var azureError = Assert.Throws<ReferenceTargetConfigurationException>(
            () => ReferenceTargetEnvironment.Load(Get(azureWithoutConsent)));
        Assert.Contains("SERVICEBUS_AZURE_REFERENCE_ALLOW_DEDICATED_TARGET", azureError.Message);

        var emulatorWithoutConsent = EmulatorEnvironment();
        emulatorWithoutConsent.Remove("SERVICEBUS_EMULATOR_REFERENCE_ALLOW_DEDICATED_TARGET");
        var emulatorError = Assert.Throws<ReferenceTargetConfigurationException>(
            () => ReferenceTargetEnvironment.Load(Get(emulatorWithoutConsent)));
        Assert.Contains("SERVICEBUS_EMULATOR_REFERENCE_ALLOW_DEDICATED_TARGET", emulatorError.Message);
    }

    [Theory]
    [InlineData("9")]
    [InlineData("121")]
    [InlineData("not-a-number")]
    [InlineData("-1")]
    public void Reference_timeout_is_bounded(string timeout)
    {
        var environment = EmulatorEnvironment();
        environment[ReferenceTargetEnvironment.TimeoutVariable] = timeout;
        var error = Assert.Throws<ReferenceTargetConfigurationException>(
            () => ReferenceTargetEnvironment.Load(Get(environment)));
        Assert.Contains(ReferenceTargetEnvironment.TimeoutVariable, error.Message);
    }

    [Theory]
    [InlineData("10")]
    [InlineData("120")]
    public void Reference_timeout_accepts_boundary_values(string timeout)
    {
        var environment = EmulatorEnvironment();
        environment[ReferenceTargetEnvironment.TimeoutVariable] = timeout;
        Assert.Equal(TimeSpan.FromSeconds(int.Parse(timeout, System.Globalization.CultureInfo.InvariantCulture)),
            ReferenceTargetEnvironment.Load(Get(environment)).ScenarioTimeout);
    }

    [Fact]
    public void Invalid_connection_strings_are_refused_without_leaking_secrets()
    {
        var environment = EmulatorEnvironment();
        environment["SERVICEBUS_EMULATOR_REFERENCE_CONNECTION_STRING"] = $"not-a-connection-string;secret={Secret}";
        var error = Assert.Throws<ReferenceTargetConfigurationException>(
            () => ReferenceTargetEnvironment.Load(Get(environment)));
        Assert.Contains("SERVICEBUS_EMULATOR_REFERENCE_CONNECTION_STRING", error.Message);
        Assert.DoesNotContain(Secret, error.Message);
    }

    private static Dictionary<string, string?> EmulatorEnvironment() => new()
    {
        [ReferenceTargetEnvironment.TargetVariable] = "MicrosoftEmulator",
        ["SERVICEBUS_EMULATOR_REFERENCE_CONNECTION_STRING"] = EmulatorMessaging,
        ["SERVICEBUS_EMULATOR_REFERENCE_ADMIN_CONNECTION_STRING"] = EmulatorAdmin,
        ["SERVICEBUS_EMULATOR_REFERENCE_ALLOW_DEDICATED_TARGET"] = "YES"
    };

    private static Dictionary<string, string?> AzureEnvironment() => new()
    {
        [ReferenceTargetEnvironment.TargetVariable] = "Azure",
        ["SERVICEBUS_AZURE_REFERENCE_CONNECTION_STRING"] = AzureConnection,
        ["SERVICEBUS_AZURE_REFERENCE_DEDICATED_NAMESPACE"] = AzureNamespace,
        ["SERVICEBUS_AZURE_REFERENCE_ALLOW_DEDICATED_TARGET"] = "YES"
    };

    private static void Copy(Dictionary<string, string?> source, Dictionary<string, string?> destination)
    {
        foreach (var (key, value) in source)
        {
            if (key != ReferenceTargetEnvironment.TargetVariable)
            {
                destination[key] = value;
            }
        }
    }

    private static Func<string, string?> Get(Dictionary<string, string?> environment) =>
        name => environment.TryGetValue(name, out var value) ? value : null;
}
