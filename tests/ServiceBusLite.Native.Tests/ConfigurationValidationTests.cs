using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using ServiceBusLite.Broker.Filters;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class ConfigurationValidationTests
{
    private static string Config(string entities) =>
        "{\"UserConfig\":{\"Namespaces\":[{\"Name\":\"local\"," + entities + "}]}}";

    [Fact]
    public void Valid_and_empty_topic()
    {
        Assert.Empty(
            ConfigurationValidationCommand.Validate(
                Config("\"Queues\":[{\"Name\":\"q\"}]"),
                new SqlOptions()
            )
        );
        var warnings = ConfigurationValidationCommand.Validate(
            Config("\"Topics\":[{\"Name\":\"t\"}]"),
            new SqlOptions()
        );
        var warning = Assert.Single(warnings);
        Assert.Equal("warning", warning.Severity);
        Assert.Equal("SBLV101", warning.Code);
        Assert.Equal("$.UserConfig.Namespaces[0].Topics[0].Subscriptions", warning.Path);
    }

    [Theory]
    [InlineData("{", "SBLV001")]
    [InlineData(
        """{"UserConfig":{"Namespaces":[{"Name":"n","Queues":[{"Name":"q"},{"Name":"Q"}]}]}}""",
        "SBLV003"
    )]
    [InlineData(
        """{"UserConfig":{"Namespaces":[{"Name":"n","Queues":[{"Name":"q","Properties":{"ForwardTo":"missing"}}]}]}}""",
        "SBLV004"
    )]
    [InlineData(
        """{"UserConfig":{"Namespaces":[{"Name":"n","Queues":[{"Name":"q","Properties":{"ForwardTo":"q"}}]}]}}""",
        "SBLV005"
    )]
    [InlineData(
        """{"UserConfig":{"Namespaces":[{"Name":"n","Topics":[{"Name":"t","Subscriptions":[{"Name":"s","Rules":[{"Name":"r","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"("}}}]}]}]}]}}""",
        "SBLV006"
    )]
    public void Invalid_configs_are_structural_errors(string input, string code)
    {
        var error = Assert.Single(ConfigurationValidationCommand.Validate(input, new SqlOptions()));
        Assert.Equal("error", error.Severity);
        Assert.Equal(code, error.Code);
        Assert.StartsWith("$", error.Path);
    }

    [Fact]
    public void Secrets_in_parser_messages_and_unknown_property_names_are_not_exposed()
    {
        string input = Config(
            "\"Queues\":[{\"Name\":\"secret-entity\",\"Properties\":{\"secret-property\":\"secret-value\"}}]"
        );
        var error = Assert.Single(ConfigurationValidationCommand.Validate(input, new SqlOptions()));
        Assert.Equal("$.UserConfig.Namespaces[0].Queues[0].Properties", error.Path);
        Assert.DoesNotContain("secret", error.ToString(), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(4, false)]
    [InlineData(5, true)]
    public void Forwarding_hop_advisory_has_correct_boundary(int hops, bool warned)
    {
        var queues = Enumerable
            .Range(0, hops + 1)
            .Select(i =>
                i == hops
                    ? $"{{\"Name\":\"q{i}\"}}"
                    : $"{{\"Name\":\"q{i}\",\"Properties\":{{\"ForwardTo\":\"q{i + 1}\"}}}}"
            );
        var diagnostics = ConfigurationValidationCommand.Validate(
            Config($@"""Queues"":[{string.Join(",", queues)}]"),
            new SqlOptions()
        );
        Assert.Equal(warned, diagnostics.Any(d => d.Code == "SBLV102"));
        if (warned)
        {
            Assert.Equal(
                "$.UserConfig.Namespaces[0].Queues[0].Properties.ForwardTo",
                Assert.Single(diagnostics).Path
            );
        }
    }

    [Fact]
    public async Task Command_is_offline_and_json_has_stable_contract()
    {
        string directory = Path.Combine("/tmp/opencode", $"validation-{Guid.NewGuid():N}");
        Directory.CreateDirectory(directory);
        try
        {
            string config = Path.Combine(directory, "Config.json");
            string database = Path.Combine(directory, "broker.db");
            await File.WriteAllTextAsync(
                config,
                Config("\"Topics\":[{\"Name\":\"secret-topic\"}]")
            );
            await File.WriteAllTextAsync(database, "unchanged");
            using var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            int port = ((IPEndPoint)listener.LocalEndpoint).Port;

            var start = new ProcessStartInfo("dotnet")
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
            };
            start.ArgumentList.Add(typeof(Program).Assembly.Location);
            start.ArgumentList.Add("validate");
            start.ArgumentList.Add(config);
            start.ArgumentList.Add("--json");
            start.Environment["SERVICEBUSLITE_AMQP_PORT"] = port.ToString(
                CultureInfo.InvariantCulture
            );
            start.Environment["SERVICEBUSLITE_ADMIN_PORT"] = port.ToString(
                CultureInfo.InvariantCulture
            );
            start.Environment["SERVICEBUSLITE_METADATA_PATH"] = database;
            start.Environment["SERVICEBUSLITE_IDENTITY_PORT"] = "invalid";
            using var process = Process.Start(start)!;
            string output = await process.StandardOutput.ReadToEndAsync();
            string error = await process.StandardError.ReadToEndAsync();
            await process.WaitForExitAsync();
            Assert.True(process.ExitCode == 0, error);
            using var result = JsonDocument.Parse(output);
            var diagnostic = Assert.Single(
                result.RootElement.GetProperty("diagnostics").EnumerateArray()
            );
            Assert.Equal("SBLV101", diagnostic.GetProperty("code").GetString());
            Assert.DoesNotContain("secret-topic", output);
            Assert.Equal("unchanged", await File.ReadAllTextAsync(database));
            Assert.Equal(2, Directory.GetFiles(directory).Length);
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }
}
