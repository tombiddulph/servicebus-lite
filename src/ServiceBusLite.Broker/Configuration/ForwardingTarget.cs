namespace ServiceBusLite.Broker.Configuration;

/// <summary>Parses the local queue or topic target of a forwarding setting.</summary>
public static class ForwardingTarget
{
    /// <summary>
    /// Accepts a bare local entity name or a loopback URI with a single path segment.
    /// Empty values clear forwarding. Cross-namespace and malformed targets are rejected.
    /// </summary>
    public static string? Parse(string? value, out string? error)
    {
        error = null;
        if (string.IsNullOrWhiteSpace(value))
        {
            return null;
        }

        string candidate;
        if (value.Contains("://", StringComparison.Ordinal) || value.StartsWith('/'))
        {
            if (!Uri.TryCreate(value, UriKind.Absolute, out var uri) ||
                uri.Scheme is not ("sb" or "http" or "https"))
            {
                error = "must be a local queue or topic name or a loopback URI.";
                return null;
            }

            if (!uri.IsLoopback)
            {
                error = "cross-namespace forwarding is not supported; use a local queue or topic name.";
                return null;
            }

            if (!string.IsNullOrEmpty(uri.UserInfo) || uri.Query.Length != 0 || uri.Fragment.Length != 0)
            {
                error = "must not include credentials, a query or a fragment.";
                return null;
            }

            var path = uri.AbsolutePath;
            if (!path.StartsWith('/') || path.Length <= 1 || path.IndexOf('/', 1) >= 0)
            {
                error = "must name exactly one local queue or topic.";
                return null;
            }

            candidate = Uri.UnescapeDataString(path[1..]);
        }
        else
        {
            if (value.Contains(':') || value.StartsWith('/'))
            {
                error = "must be a local queue or topic name or a loopback URI.";
                return null;
            }

            candidate = value;
        }

        if (!IsValidEntityName(candidate))
        {
            error = "must be a valid local queue or topic name.";
            return null;
        }

        return candidate;
    }

    private static bool IsValidEntityName(string name) =>
        !string.IsNullOrWhiteSpace(name) &&
        !name.StartsWith('$') &&
        !name.Equals("health", StringComparison.OrdinalIgnoreCase) &&
        !name.Contains('/') &&
        !name.Contains('\\') &&
        !name.Any(character => char.IsWhiteSpace(character) || char.IsControl(character));
}

public sealed record ForwardingLink(string Target, string Property);

/// <summary>A queue or topic node. Topic links come from its subscriptions.</summary>
public sealed record ForwardingNode(string Name, IReadOnlyList<ForwardingLink> Links);

public sealed record ForwardingProblem(
    string SourceName,
    string Property,
    string Target,
    bool IsCycle,
    IReadOnlyList<string> Cycle);

/// <summary>Checks missing targets and cycles across local forwarding links.</summary>
public static class ForwardingValidator
{
    public static ForwardingProblem? FindProblem(IReadOnlyList<ForwardingNode> nodes)
    {
        ArgumentNullException.ThrowIfNull(nodes);
        var indexByName = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
        for (var index = 0; index < nodes.Count; index++)
        {
            indexByName[nodes[index].Name] = index;
        }

        var edges = new List<(int To, ForwardingLink Link)>[nodes.Count];
        for (var index = 0; index < nodes.Count; index++)
        {
            edges[index] = [];
            foreach (var link in nodes[index].Links)
            {
                if (!indexByName.TryGetValue(link.Target, out var target))
                {
                    return new(nodes[index].Name, link.Property, link.Target, false, []);
                }

                edges[index].Add((target, link));
            }
        }

        var state = new byte[nodes.Count];
        var stack = new List<int>();
        for (var index = 0; index < nodes.Count; index++)
        {
            if (state[index] == 0 && Visit(index, out var problem))
            {
                return problem;
            }
        }
        return null;

        bool Visit(int index, out ForwardingProblem? problem)
        {
            state[index] = 1;
            stack.Add(index);
            foreach (var (to, link) in edges[index])
            {
                if (state[to] == 1)
                {
                    var start = stack.FindIndex(item => item == to);
                    var cycle = stack.Skip(start).Append(to).Select(item => nodes[item].Name).ToArray();
                    problem = new(nodes[index].Name, link.Property, link.Target, true, cycle);
                    return true;
                }

                if (state[to] == 0 && Visit(to, out problem))
                {
                    return true;
                }
            }
            stack.RemoveAt(stack.Count - 1);
            state[index] = 2;
            problem = null;
            return false;
        }
    }
}
