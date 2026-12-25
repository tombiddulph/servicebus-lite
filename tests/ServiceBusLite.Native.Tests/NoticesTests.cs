using System.Runtime.CompilerServices;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class NoticesTests
{
    [Fact]
    public void Third_party_notices_match_native_broker_dependency_graph()
    {
        var root = RepoRoot();
        var notices = File.ReadAllText(Path.Combine(root, "THIRD-PARTY-NOTICES.md"));

        foreach (var package in new[]
        {
            "Microsoft.Azure.Amqp",
            "Microsoft.Data.Sqlite",
            "Microsoft.DotNet.ILCompiler",
            "Microsoft.NET.ILLink.Tasks",
            "Microsoft.AspNetCore.App.Runtime.<rid>",
            "Microsoft.NETCore.App.Runtime.<rid>",
            "Microsoft.NETCore.App.Runtime.NativeAOT.<rid>",
            "runtime.<rid>.Microsoft.DotNet.ILCompiler",
            "Microsoft.Extensions.Hosting",
            "Microsoft.Extensions.AI.Abstractions",
            "ModelContextProtocol",
            "ModelContextProtocol.Core",
            "System.Diagnostics.EventLog",
        })
        {
            Assert.Contains($"`{package}`", notices, StringComparison.Ordinal);
        }

        Assert.Contains("servicebus-lite-mcp", notices, StringComparison.Ordinal);
        Assert.Contains("ServiceBusLite.Mcp.<version>.nupkg", notices, StringComparison.Ordinal);

        var bundledEnd = notices.IndexOf("## Not bundled in the broker, tool or OCI application layer", StringComparison.Ordinal);
        Assert.True(bundledEnd > 0, "Bundled notices section boundary was not found.");
        var bundled = notices[..bundledEnd];
        foreach (var legacy in new[] { "AMQPNetLite", "Amqp.Net.dll" })
        {
            Assert.DoesNotContain(legacy, notices, StringComparison.OrdinalIgnoreCase);
        }
        foreach (var explorerOnly in new[] { "Microsoft.AspNetCore.App.Internal.Assets", "json-editor.js" })
        {
            Assert.DoesNotContain(explorerOnly, bundled, StringComparison.OrdinalIgnoreCase);
        }
        Assert.Contains("ServiceBusLite.Explorer.Host", notices, StringComparison.Ordinal);
        Assert.Contains("src/ServiceBusLite.Native/obj/project.assets.json", notices, StringComparison.Ordinal);
    }

    [Fact]
    public void Notice_generator_targets_native_restore_assets()
    {
        var root = RepoRoot();
        var generator = File.ReadAllText(Path.Combine(root, "tools", "release", "generate_notices.py"));

        Assert.Contains("src/ServiceBusLite.Native/obj/project.assets.json", generator, StringComparison.Ordinal);
        Assert.Contains("src/ServiceBusLite.Mcp/obj/project.assets.json", generator, StringComparison.Ordinal);
        Assert.Contains("MCP_PACKAGES", generator, StringComparison.Ordinal);
        Assert.Contains("SUPPORTED_RIDS = (\"linux-x64\", \"linux-arm64\")", generator, StringComparison.Ordinal);
        Assert.DoesNotContain("AMQPNetLite", generator, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("src/ServiceBusLite/ServiceBusLite.csproj", generator, StringComparison.Ordinal);
        Assert.DoesNotContain("src/ServiceBusLite/obj/project.assets.json", generator, StringComparison.Ordinal);
    }

    private static string RepoRoot([CallerFilePath] string source = "")
    {
        var directory = new DirectoryInfo(Path.GetDirectoryName(source)!);
        while (directory is not null)
        {
            if (File.Exists(Path.Combine(directory.FullName, "ServiceBusLite.slnx")))
            {
                return directory.FullName;
            }
            directory = directory.Parent;
        }
        throw new InvalidOperationException("Run this test from the repository.");
    }
}
