using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;

namespace ServiceBusLite.Broker.Routing;

/// <summary>A conclusion about one rule path, not about all paths to an entity.</summary>
public sealed record ForwardingFinding(
    string Classification,
    IReadOnlyList<string> Path,
    IReadOnlyList<string> Rules,
    string Detail
);

public sealed record ForwardingAnalysisResult(
    IReadOnlyList<ForwardingFinding> Findings,
    bool Truncated
);

/// <summary>
/// Conservative, bounded analysis of individual forwarding rule paths. Unsupported
/// syntax taints the path; it must never be used to prove a contradiction.
/// </summary>
public static class ForwardingAnalysis
{
    public static ForwardingAnalysisResult Analyze(
        RoutingTopologySnapshot topology,
        string topicName,
        RoutingPreviewLimits? limits = null,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(topology);
        ArgumentException.ThrowIfNullOrWhiteSpace(topicName);
        var effective = limits ?? new RoutingPreviewLimits();
        effective.Validate();
        var topics = new Dictionary<string, TopicConfiguration>(
            topology.Topics,
            StringComparer.OrdinalIgnoreCase
        );
        var queues = new Dictionary<string, QueueConfiguration>(
            topology.Queues,
            StringComparer.OrdinalIgnoreCase
        );
        if (!topics.TryGetValue(topicName, out var root))
        {
            throw new KeyNotFoundException(
                $"Topic '{topicName}' was not found in the topology snapshot."
            );
        }

        var state = new State(topics, queues, effective, cancellationToken);
        state.Topic(
            root,
            new Constraints(),
            [root.Name],
            [],
            0,
            [with(StringComparer.OrdinalIgnoreCase), "t:" + root.Name]
        );
        return new(state.Findings, state.Truncated);
    }

    private sealed class Constraints
    {
        public Dictionary<string, HashSet<string>> Values { get; } = [with(StringComparer.Ordinal)];
        public bool Unknown { get; set; }

        public Constraints Clone()
        {
            var result = new Constraints { Unknown = Unknown };
            foreach (var (key, values) in Values)
            {
                result.Values.Add(key, new HashSet<string>(values, StringComparer.Ordinal));
            }

            return result;
        }
    }

    private sealed class State(
        Dictionary<string, TopicConfiguration> topics,
        Dictionary<string, QueueConfiguration> queues,
        RoutingPreviewLimits limits,
        CancellationToken cancellationToken
    )
    {
        private int _hops;
        private int _rules;
        private int _branches;
        public List<ForwardingFinding> Findings { get; } = [];
        public bool Truncated { get; private set; }

        public void Topic(
            TopicConfiguration topic,
            Constraints input,
            List<string> path,
            List<string> rules,
            int depth,
            HashSet<string> ancestors
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (Truncated)
            {
                return;
            }

            if (topic.Subscriptions.Count == 0)
            {
                Findings.Add(
                    new("EmptyTopic", [.. path], [.. rules], "The topic has no subscriptions.")
                );
                return;
            }
            foreach (var subscription in topic.Subscriptions)
            {
                if (Truncated)
                {
                    return;
                }

                if (subscription.Rules.Count == 0 && ++_rules > limits.MaxEvaluatedRules)
                {
                    Truncated = true;
                    return;
                }

                var subPath = new List<string>(path) { topic.Name + "/" + subscription.Name };
                if (subscription.Rules.Count == 0 && subscription.CreateDefaultRuleWhenEmpty)
                {
                    Follow(
                        subscription.Properties.ForwardTo,
                        input.Clone(),
                        subPath,
                        [with(rules), topic.Name + "/" + subscription.Name + ": $Default"],
                        depth,
                        ancestors
                    );
                    continue;
                }
                foreach (var rule in subscription.Rules)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    if (++_rules > limits.MaxEvaluatedRules || ++_branches > limits.MaxCopies)
                    {
                        Truncated = true;
                        return;
                    }
                    var next = input.Clone();
                    var nextRules = new List<string>(rules)
                    {
                        topic.Name
                            + "/"
                            + subscription.Name
                            + "/"
                            + rule.Name
                            + ": "
                            + (
                                rule.Filter is SqlRuleFilter sql
                                    ? Display(sql.Expression)
                                    : "<unsupported filter>"
                            )
                            + (
                                rule.ActionExpression is null
                                    ? ""
                                    : " [" + Display(rule.ActionExpression) + "]"
                            ),
                    };
                    bool contradiction = false;
                    bool supported =
                        rule.Filter is SqlRuleFilter filter
                        && TryFilter(filter.Expression, next, out contradiction);
                    if (!supported)
                    {
                        next.Unknown = true;
                        Findings.Add(
                            new(
                                "Unknown",
                                [.. subPath],
                                [.. nextRules],
                                "The filter is outside the supported proof subset."
                            )
                        );
                    }
                    else if (contradiction)
                    {
                        Findings.Add(
                            new(
                                next.Unknown ? "Unknown" : "Contradiction",
                                [.. subPath],
                                [.. nextRules],
                                next.Unknown
                                    ? "A prior unsupported expression prevents a proof."
                                    : "The supported filters on this rule path cannot match the same message."
                            )
                        );
                        continue;
                    }
                    if (
                        rule.ActionExpression is not null
                        && !TryAction(rule.ActionExpression, next)
                    )
                    {
                        next.Values.Clear();
                        next.Unknown = true;
                        Findings.Add(
                            new(
                                "Unknown",
                                [.. subPath],
                                [.. nextRules],
                                "The action is outside the supported proof subset."
                            )
                        );
                    }
                    Follow(
                        subscription.Properties.ForwardTo,
                        next,
                        subPath,
                        nextRules,
                        depth,
                        ancestors
                    );
                }
            }
        }

        private void Follow(
            string? raw,
            Constraints input,
            List<string> path,
            List<string> rules,
            int depth,
            HashSet<string> ancestors
        )
        {
            if (string.IsNullOrWhiteSpace(raw) || Truncated)
            {
                return;
            }

            cancellationToken.ThrowIfCancellationRequested();
            if (++_hops > limits.MaxHops || depth + 1 > limits.MaxDepth)
            {
                Truncated = true;
                return;
            }
            var target = ForwardingTarget.Parse(raw, out _);
            if (target is null)
            {
                return;
            }

            var nextPath = new List<string>(path) { target };
            if (queues.TryGetValue(target, out var queue))
            {
                string key = "q:" + queue.Name;
                if (!ancestors.Add(key))
                {
                    return;
                }

                Follow(queue.Properties.ForwardTo, input, nextPath, rules, depth + 1, ancestors);
                ancestors.Remove(key);
            }
            else if (topics.TryGetValue(target, out var topic))
            {
                string key = "t:" + topic.Name;
                if (!ancestors.Add(key))
                {
                    return;
                }

                Topic(topic, input, nextPath, rules, depth + 1, ancestors);
                ancestors.Remove(key);
            }
        }
    }

    // Restrict the grammar deliberately: application property = string or IN
    // (string, ...), optionally conjoined with AND. No implicit conversions.
    private static bool TryFilter(
        string expression,
        Constraints constraints,
        out bool contradiction
    )
    {
        contradiction = false;
        if (expression.Length > 4096)
        {
            return false;
        }

        List<Tok> tokens;
        try
        {
            tokens = Lexer.Lex(expression);
        }
        catch (SqlParseException)
        {
            return false;
        }
        int i = 0;
        var additions = new List<(string Name, HashSet<string> Values)>();
        while (true)
        {
            if (!Property(tokens, ref i, out string name))
            {
                return false;
            }

            var values = new HashSet<string>(StringComparer.Ordinal);
            if (tokens[i].Kind == TokKind.Operator && tokens[i].Text == "=")
            {
                i++;
                if (tokens[i].Kind != TokKind.String)
                {
                    return false;
                }

                values.Add(tokens[i++].Text);
            }
            else if (Keyword(tokens[i], "IN"))
            {
                i++;
                if (tokens[i++].Kind != TokKind.LParen)
                {
                    return false;
                }

                do
                {
                    if (tokens[i].Kind != TokKind.String)
                    {
                        return false;
                    }

                    values.Add(tokens[i++].Text);
                    if (tokens[i].Kind != TokKind.Comma)
                    {
                        break;
                    }

                    i++;
                } while (true);
                if (tokens[i++].Kind != TokKind.RParen)
                {
                    return false;
                }
            }
            else
            {
                return false;
            }

            additions.Add((name, values));
            if (tokens[i].Kind == TokKind.End)
            {
                break;
            }

            if (!Keyword(tokens[i++], "AND"))
            {
                return false;
            }
        }
        foreach (var (name, values) in additions)
        {
            if (constraints.Values.TryGetValue(name, out var existing))
            {
                existing.IntersectWith(values);
                if (existing.Count == 0)
                {
                    contradiction = true;
                }
            }
            else
            {
                constraints.Values.Add(name, values);
            }
        }
        return true;
    }

    private static bool TryAction(string expression, Constraints constraints)
    {
        if (expression.Length > 4096)
        {
            return false;
        }

        List<Tok> tokens;
        try
        {
            tokens = Lexer.Lex(expression);
        }
        catch (SqlParseException)
        {
            return false;
        }
        int i = 0;
        if (
            !Keyword(tokens[i++], "SET")
            || !Property(tokens, ref i, out string name)
            || tokens[i].Kind != TokKind.Operator
            || tokens[i++].Text != "="
            || tokens[i].Kind != TokKind.String
        )
        {
            return false;
        }

        string value = tokens[i++].Text;
        if (tokens[i].Kind == TokKind.Semicolon)
        {
            i++;
        }

        if (tokens[i].Kind != TokKind.End)
        {
            return false;
        }

        foreach (
            string key in constraints
                .Values.Keys.Where(key =>
                    string.Equals(key, name, StringComparison.OrdinalIgnoreCase)
                )
                .ToArray()
        )
        {
            constraints.Values.Remove(key);
        }
        constraints.Values[name] = [with(StringComparer.Ordinal), value];
        return true;
    }

    private static bool Property(List<Tok> tokens, ref int i, out string name)
    {
        name = "";
        if (tokens[i].Kind is not (TokKind.Identifier or TokKind.QuotedIdentifier))
        {
            return false;
        }

        var first = tokens[i++];
        if (tokens[i].Kind == TokKind.Dot)
        {
            if (!Keyword(first, "user"))
            {
                return false;
            }

            i++;
            if (tokens[i].Kind is not (TokKind.Identifier or TokKind.QuotedIdentifier))
            {
                return false;
            }

            first = tokens[i++];
        }
        name = first.Text;
        return true;
    }

    private static bool Keyword(Tok token, string value) =>
        token.Kind == TokKind.Identifier
        && token.Text.Equals(value, StringComparison.OrdinalIgnoreCase);

    private static string Display(string text) => text.Length <= 256 ? text : text[..256] + "…";
}
