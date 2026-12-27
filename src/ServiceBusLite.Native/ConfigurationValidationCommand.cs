using System.Text;
using System.Text.Json;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;

namespace ServiceBusLite.Native;

internal static class ConfigurationValidationCommand
{
    internal sealed record Diagnostic(string Severity, string Code, string Path, string Message);

    internal static async Task<int> RunAsync(string[] args)
    {
        bool json = args.Length == 3 && args[2] == "--json";
        if (
            args.Length < 2
            || args.Length > 3
            || args[1].StartsWith('-')
            || (args.Length == 3 && !json)
        )
        {
            Console.Error.WriteLine("Usage: servicebus-lite validate <Config.json> [--json]");
            return 2;
        }

        List<Diagnostic> diagnostics;
        try
        {
            string text = await File.ReadAllTextAsync(args[1]).ConfigureAwait(false);
            var sql = SqlOptions.FromEnvironment(Environment.GetEnvironmentVariable);
            diagnostics = Validate(text, sql);
        }
        catch (Exception ex)
            when (ex
                    is IOException
                        or UnauthorizedAccessException
                        or ArgumentException
                        or InvalidOperationException
            )
        {
            diagnostics =
            [
                new(
                    "error",
                    "SBLV002",
                    "$",
                    "Unable to read the configuration or validation settings."
                ),
            ];
        }

        if (json)
        {
            using var stream = new MemoryStream();
            using (var writer = new Utf8JsonWriter(stream))
            {
                writer.WriteStartObject();
                writer.WriteStartArray("diagnostics");
                foreach (var item in diagnostics)
                {
                    writer.WriteStartObject();
                    writer.WriteString("severity", item.Severity);
                    writer.WriteString("code", item.Code);
                    writer.WriteString("path", item.Path);
                    writer.WriteString("message", item.Message);
                    writer.WriteEndObject();
                }
                writer.WriteEndArray();
                writer.WriteEndObject();
            }
            Console.WriteLine(Encoding.UTF8.GetString(stream.ToArray()));
        }
        else if (diagnostics.Count == 0)
        {
            Console.WriteLine("Configuration is valid.");
        }
        else
        {
            foreach (var item in diagnostics)
            {
                Console.WriteLine($"{item.Severity}: {item.Code} {item.Path}: {item.Message}");
            }
        }

        return diagnostics.Any(item => item.Severity == "error") ? 1 : 0;
    }

    internal static List<Diagnostic> Validate(
        string json,
        SqlOptions sql,
        Action? onHopEdgeVisited = null
    )
    {
        BrokerConfiguration config;
        try
        {
            config = ConfigJsonParser.Parse(json, sql);
        }
        catch (ConfigurationParseException ex)
        {
            string message = ex.DiagnosticCode switch
            {
                "SBLV003" => "Duplicate entity, subscription or rule name.",
                "SBLV004" => "Forwarding target was not found.",
                "SBLV005" => "Forwarding cycle detected.",
                "SBLV006" => "Invalid SQL filter or action.",
                _ => "Configuration is invalid.",
            };
            return [new("error", ex.DiagnosticCode, SafePath(ex), message)];
        }

        var diagnostics = new List<Diagnostic>();
        const string root = "$.UserConfig.Namespaces[0]";
        var edges = new Dictionary<string, List<(string Target, string Path)>>(
            StringComparer.OrdinalIgnoreCase
        );
        for (int i = 0; i < config.Queues.Count; i++)
        {
            var queue = config.Queues[i];
            var links = new List<(string, string)>();
            Add(links, queue.Properties.ForwardTo, $"{root}.Queues[{i}].Properties.ForwardTo");
            Add(
                links,
                queue.Properties.ForwardDeadLetteredMessagesTo,
                $"{root}.Queues[{i}].Properties.ForwardDeadLetteredMessagesTo"
            );
            edges.Add(queue.Name, links);
        }
        for (int i = 0; i < config.Topics.Count; i++)
        {
            var topic = config.Topics[i];
            var links = new List<(string, string)>();
            if (topic.Subscriptions.Count == 0)
            {
                diagnostics.Add(
                    new(
                        "warning",
                        "SBLV101",
                        $"{root}.Topics[{i}].Subscriptions",
                        "Topic has no subscriptions."
                    )
                );
            }
            for (int j = 0; j < topic.Subscriptions.Count; j++)
            {
                var properties = topic.Subscriptions[j].Properties;
                string path = $"{root}.Topics[{i}].Subscriptions[{j}].Properties";
                Add(links, properties.ForwardTo, $"{path}.ForwardTo");
                Add(
                    links,
                    properties.ForwardDeadLetteredMessagesTo,
                    $"{path}.ForwardDeadLetteredMessagesTo"
                );
            }
            edges.Add(topic.Name, links);
        }

        // The parser already rejects cycles and missing targets. Memoizing each
        // node/depth pair bounds edge visits to at most five times the edge count.
        var memo = new Dictionary<(string Node, int Depth), bool>();
        foreach (var links in edges.Values)
        {
            foreach (var link in links)
            {
                onHopEdgeVisited?.Invoke();
                if (ReachesFifthHop(link.Target, 1))
                {
                    diagnostics.Add(
                        new(
                            "warning",
                            "SBLV102",
                            link.Path,
                            "A forwarding path exceeds four hops; this may not be portable to Azure Service Bus."
                        )
                    );
                }
            }
        }
        return diagnostics;

        bool ReachesFifthHop(string node, int depth)
        {
            if (depth > 4)
            {
                return true;
            }
            var key = (node, depth);
            if (!memo.TryGetValue(key, out bool found))
            {
                found = edges[node]
                    .Any(link =>
                    {
                        onHopEdgeVisited?.Invoke();
                        return ReachesFifthHop(link.Target, depth + 1);
                    });
                memo[key] = found;
            }
            return found;
        }
        static void Add(List<(string Target, string Path)> links, string? target, string path)
        {
            if (target is not null)
            {
                links.Add((target, path));
            }
        }
    }

    // Parser paths can include untrusted JSON property names. Keep only known schema
    // segments and numeric indices; never copy an arbitrary property into output.
    private static string SafePath(ConfigurationParseException exception)
    {
        if (exception.InnerException is JsonException)
        {
            return "$";
        }
        string path = exception.SafePath;
        if (!path.StartsWith('$'))
        {
            return "$";
        }
        var result = new StringBuilder("$");
        int i = 1;
        while (i < path.Length)
        {
            int start = i;
            if (path[i] == '.')
            {
                i++;
                int nameStart = i;
                while (i < path.Length && char.IsAsciiLetterOrDigit(path[i]))
                {
                    i++;
                }
                string name = path[nameStart..i];
                if (!KnownSegments.Contains(name))
                {
                    break;
                }
            }
            else if (path[i] == '[')
            {
                i++;
                int digits = i;
                while (i < path.Length && char.IsAsciiDigit(path[i]))
                {
                    i++;
                }
                if (i == digits || i >= path.Length || path[i] != ']' || i - digits > 10)
                {
                    break;
                }
                i++;
            }
            else
            {
                break;
            }
            result.Append(path.AsSpan(start, i - start));
        }
        return result.ToString();
    }

    private static readonly HashSet<string> KnownSegments =
    [
        "UserConfig",
        "Namespaces",
        "Name",
        "Queues",
        "Topics",
        "Subscriptions",
        "Rules",
        "Properties",
        "Logging",
        "Type",
        "FilterType",
        "SqlFilter",
        "CorrelationFilter",
        "Action",
        "SqlExpression",
        "ForwardTo",
        "ForwardDeadLetteredMessagesTo",
        "LockDuration",
        "DefaultMessageTimeToLive",
        "DuplicateDetectionHistoryTimeWindow",
        "AutoDeleteOnIdle",
        "MaxDeliveryCount",
        "RequiresSession",
        "RequiresDuplicateDetection",
        "Status",
        "EnablePartitioning",
        "EnableBatchedOperations",
        "UserMetadata",
        "DeadLetteringOnMessageExpiration",
        "DeadLetteringOnFilterEvaluationExceptions",
    ];
}
