using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class ConfigurationValidationTests
{
    private static string Config(string entities) =>
        "{\"UserConfig\":{\"Namespaces\":[{\"Name\":\"local\"," + entities + "}]}}";

    [Fact]
    public void Original_exception_constructor_remains_public_and_compatible()
    {
        var constructor = typeof(ConfigurationParseException).GetConstructor([
            typeof(string),
            typeof(string),
            typeof(Exception),
        ]);
        Assert.NotNull(constructor);
        var inner = new InvalidOperationException("inner");
        var exception = Assert.IsType<ConfigurationParseException>(
            constructor.Invoke(["message", "$.path", inner])
        );
        Assert.Equal("message (at $.path)", exception.Message);
        Assert.Equal("$.path", exception.Path);
        Assert.Same(inner, exception.InnerException);
        Assert.Equal("SBLV001", exception.DiagnosticCode);
        Assert.Equal("$.path", exception.SafePath);
    }

    [Fact]
    public void Wide_fanout_hop_analysis_visits_edges_at_most_five_times()
    {
        const int width = 12;
        const int layers = 6;
        var topics = new List<string>();
        for (int layer = 0; layer < layers; layer++)
        {
            for (int node = 0; node < width; node++)
            {
                var subscriptions = new List<string>();
                if (layer == layers - 1)
                {
                    subscriptions.Add("{\"Name\":\"terminal\"}");
                }
                else
                {
                    for (int target = 0; target < width; target++)
                    {
                        subscriptions.Add(
                            $"{{\"Name\":\"s{target}\",\"Properties\":{{\"ForwardTo\":\"t{layer + 1}-{target}\"}}}}"
                        );
                    }
                }
                topics.Add(
                    $"{{\"Name\":\"t{layer}-{node}\",\"Subscriptions\":[{string.Join(",", subscriptions)}]}}"
                );
            }
        }

        int visits = 0;
        var diagnostics = ConfigurationValidationCommand.Validate(
            Config($"\"Topics\":[{string.Join(",", topics)}]"),
            new SqlOptions(),
            () => visits++
        );
        int edges = (layers - 1) * width * width;
        Assert.InRange(visits, edges, 5 * edges);
        Assert.Equal(width * width, diagnostics.Count(item => item.Code == "SBLV102"));
        Assert.All(diagnostics, item => Assert.Equal("warning", item.Severity));
    }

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
    public void Hop_advisory_follows_topic_subscription_and_dead_letter_links()
    {
        const string entities = """
            "Queues":[
              {"Name":"q0","Properties":{"ForwardDeadLetteredMessagesTo":"t"}},
              {"Name":"q1","Properties":{"ForwardTo":"q2"}},
              {"Name":"q2","Properties":{"ForwardTo":"q3"}},
              {"Name":"q3","Properties":{"ForwardTo":"q4"}},
              {"Name":"q4"}
            ],
            "Topics":[{"Name":"t","Subscriptions":[{"Name":"s","Properties":{"ForwardTo":"q1"}}]}]
            """;
        var warning = Assert.Single(
            ConfigurationValidationCommand.Validate(Config(entities), new SqlOptions())
        );
        Assert.Equal("SBLV102", warning.Code);
        Assert.Equal(
            "$.UserConfig.Namespaces[0].Queues[0].Properties.ForwardDeadLetteredMessagesTo",
            warning.Path
        );
    }

    [Fact]
    public async Task Command_is_offline_and_json_has_stable_contract()
    {
        string directory = Path.Combine(AppContext.BaseDirectory, $"validation-{Guid.NewGuid():N}");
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

    [Fact]
    public async Task Command_exit_codes_and_output_cover_valid_invalid_and_usage()
    {
        string directory = Path.Combine(AppContext.BaseDirectory, $"validation-{Guid.NewGuid():N}");
        Directory.CreateDirectory(directory);
        try
        {
            string file = Path.Combine(directory, "Config.json");
            await File.WriteAllTextAsync(file, Config("\"Queues\":[{\"Name\":\"q\"}]"));
            var valid = await RunCommand("validate", file);
            Assert.Equal(0, valid.Code);
            Assert.Contains("valid", valid.Output, StringComparison.OrdinalIgnoreCase);
            var validJson = await RunCommand("validate", file, "--json");
            Assert.Equal(0, validJson.Code);
            using (var document = JsonDocument.Parse(validJson.Output))
            {
                Assert.Empty(document.RootElement.GetProperty("diagnostics").EnumerateArray());
            }

            await File.WriteAllTextAsync(
                file,
                Config(
                    "\"Queues\":[{\"Name\":\"private\",\"Properties\":{\"ForwardTo\":\"secret\"}}]"
                )
            );
            var invalid = await RunCommand("validate", file, "--json");
            Assert.Equal(1, invalid.Code);
            using (var document = JsonDocument.Parse(invalid.Output))
            {
                var item = Assert.Single(
                    document.RootElement.GetProperty("diagnostics").EnumerateArray()
                );
                Assert.Equal("SBLV004", item.GetProperty("code").GetString());
                Assert.Equal(
                    "$.UserConfig.Namespaces[0].Queues[0].Properties.ForwardTo",
                    item.GetProperty("path").GetString()
                );
            }
            Assert.DoesNotContain("secret", invalid.Output);
            Assert.DoesNotContain("private", invalid.Output);

            var missing = await RunCommand(
                "validate",
                Path.Combine(directory, "does-not-exist"),
                "--json"
            );
            Assert.Equal(1, missing.Code);
            Assert.Contains("SBLV002", missing.Output);
            var usage = await RunCommand("validate");
            Assert.Equal(2, usage.Code);
            Assert.Contains("Usage:", usage.Error);
            Assert.Single(Directory.GetFiles(directory));
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    private static async Task<(int Code, string Output, string Error)> RunCommand(
        params string[] args
    )
    {
        var start = new ProcessStartInfo("dotnet")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        start.ArgumentList.Add(typeof(Program).Assembly.Location);
        foreach (string arg in args)
        {
            start.ArgumentList.Add(arg);
        }
        using var process = Process.Start(start)!;
        Task<string> stdout = process.StandardOutput.ReadToEndAsync();
        Task<string> stderr = process.StandardError.ReadToEndAsync();
        await process.WaitForExitAsync();
        return (process.ExitCode, await stdout, await stderr);
    }
}
