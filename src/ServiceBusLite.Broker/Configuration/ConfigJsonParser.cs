using System.Text.Json;
using System.Xml;
using ServiceBusLite.Broker.Filters;

namespace ServiceBusLite.Broker.Configuration;

public static class ConfigJsonParser
{
    private static readonly JsonDocumentOptions JsonOptions = new()
    {
        CommentHandling = JsonCommentHandling.Skip,
        AllowTrailingCommas = true,
        AllowDuplicateProperties = false,
    };

    public static BrokerConfiguration Parse(string json) => Parse(json, new SqlOptions());

    public static BrokerConfiguration Parse(string json, SqlOptions sqlOptions)
    {
        ArgumentNullException.ThrowIfNull(json);
        ArgumentNullException.ThrowIfNull(sqlOptions);

        JsonDocument document;
        try
        {
            document = JsonDocument.Parse(json, JsonOptions);
        }
        catch (JsonException exception)
        {
            var path = string.IsNullOrEmpty(exception.Path) ? "$" : exception.Path;
            throw new ConfigurationParseException(
                $"Invalid JSON: {exception.Message}",
                path,
                exception
            );
        }

        using (document)
        {
            var root = Object(document.RootElement, "$");
            Only(root, "$", "UserConfig");
            var userConfig = Required(root, "UserConfig", "$");
            var userPath = "$.UserConfig";
            var user = Object(userConfig, userPath);
            Only(user, userPath, "Namespaces", "Logging");

            var namespaceArray = Array(
                Required(user, "Namespaces", userPath),
                "$.UserConfig.Namespaces"
            );
            if (namespaceArray.GetArrayLength() != 1)
            {
                throw Error("$.UserConfig.Namespaces", "exactly one namespace is supported");
            }

            var logging = user.TryGetProperty("Logging", out var loggingElement)
                ? ParseLogging(loggingElement, "$.UserConfig.Logging")
                : null;
            return ParseNamespace(
                namespaceArray[0],
                "$.UserConfig.Namespaces[0]",
                logging,
                sqlOptions
            );
        }
    }

    private static BrokerConfiguration ParseNamespace(
        JsonElement element,
        string path,
        LoggingConfiguration? logging,
        SqlOptions sqlOptions
    )
    {
        var obj = Object(element, path);
        Only(obj, path, "Name", "Queues", "Topics");
        var name = RequiredString(obj, "Name", path);
        var queues = ReadArray(obj, "Queues", path, ParseQueue);
        var topics = ReadArray(obj, "Topics", path, (topic, topicPath) =>
            ParseTopic(topic, topicPath, sqlOptions)
        );

        var names = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var queue in queues)
        {
            AddUnique(names, queue.Name, $"{path}.Queues");
        }

        foreach (var topic in topics)
        {
            AddUnique(names, topic.Name, $"{path}.Topics");
        }

        (queues, topics) = ValidateForwarding(queues, topics, path);

        return new BrokerConfiguration(name, queues, topics, logging);
    }

    private static QueueConfiguration ParseQueue(JsonElement element, string path)
    {
        var obj = Object(element, path);
        Only(obj, path, "Name", "Properties");
        var name = RequiredString(obj, "Name", path);
        var properties = OptionalObject(obj, "Properties", path);
        Only(
            properties,
            $"{path}.Properties",
            "AutoDeleteOnIdle",
            "DeadLetteringOnMessageExpiration",
            "DefaultMessageTimeToLive",
            "DuplicateDetectionHistoryTimeWindow",
            "EnablePartitioning",
            "ForwardDeadLetteredMessagesTo",
            "ForwardTo",
            "LockDuration",
            "MaxDeliveryCount",
            "RequiresDuplicateDetection",
            "RequiresSession",
            "Status"
        );

        var result = new QueueProperties(
            OptionalBoolean(properties, "DeadLetteringOnMessageExpiration", $"{path}.Properties"),
            OptionalDuration(
                properties,
                "DefaultMessageTimeToLive",
                $"{path}.Properties",
                mustBePositive: true
            ),
            OptionalDuration(
                properties,
                "DuplicateDetectionHistoryTimeWindow",
                $"{path}.Properties",
                mustBePositive: true
            ),
            OptionalDuration(
                properties,
                "LockDuration",
                $"{path}.Properties",
                mustBePositive: true
            ),
            OptionalInteger(properties, "MaxDeliveryCount", $"{path}.Properties"),
            OptionalBoolean(properties, "RequiresDuplicateDetection", $"{path}.Properties"),
            OptionalBoolean(properties, "RequiresSession", $"{path}.Properties"),
            OptionalForwarding(properties, "ForwardDeadLetteredMessagesTo", $"{path}.Properties"),
            OptionalForwarding(properties, "ForwardTo", $"{path}.Properties"),
            OptionalStatus(
                properties,
                "Status",
                $"{path}.Properties",
                MessagingStatusParser.ParseQueue
            ),
            OptionalAutoDeleteOnIdle(properties, $"{path}.Properties"),
            OptionalBoolean(properties, "EnablePartitioning", $"{path}.Properties")
        );

        return new QueueConfiguration(name, result);
    }

    private static TopicConfiguration ParseTopic(
        JsonElement element,
        string path,
        SqlOptions sqlOptions
    )
    {
        var obj = Object(element, path);
        Only(obj, path, "Name", "Properties", "Subscriptions");
        var name = RequiredString(obj, "Name", path);
        var properties = OptionalObject(obj, "Properties", path);
        Only(
            properties,
            $"{path}.Properties",
            "AutoDeleteOnIdle",
            "DefaultMessageTimeToLive",
            "DuplicateDetectionHistoryTimeWindow",
            "EnablePartitioning",
            "RequiresDuplicateDetection",
            "Status"
        );
        var topicProperties = new TopicProperties(
            OptionalDuration(
                properties,
                "DefaultMessageTimeToLive",
                $"{path}.Properties",
                mustBePositive: true
            ),
            OptionalDuration(
                properties,
                "DuplicateDetectionHistoryTimeWindow",
                $"{path}.Properties",
                mustBePositive: true
            ),
            OptionalBoolean(properties, "RequiresDuplicateDetection", $"{path}.Properties"),
            OptionalStatus(
                properties,
                "Status",
                $"{path}.Properties",
                MessagingStatusParser.ParseTopic
            ),
            OptionalAutoDeleteOnIdle(properties, $"{path}.Properties"),
            OptionalBoolean(properties, "EnablePartitioning", $"{path}.Properties")
        );

        var subscriptions = ReadArray(
            obj,
            "Subscriptions",
            path,
            (subscription, subscriptionPath) =>
                ParseSubscription(subscription, subscriptionPath, sqlOptions)
        );
        EnsureUnique(
            subscriptions.Select(subscription => subscription.Name),
            $"{path}.Subscriptions"
        );
        return new TopicConfiguration(name, topicProperties, subscriptions);
    }

    private static SubscriptionConfiguration ParseSubscription(
        JsonElement element,
        string path,
        SqlOptions sqlOptions
    )
    {
        var obj = Object(element, path);
        Only(obj, path, "Name", "Properties", "Rules");
        var name = RequiredString(obj, "Name", path);
        var properties = OptionalObject(obj, "Properties", path);
        Only(
            properties,
            $"{path}.Properties",
            "AutoDeleteOnIdle",
            "DeadLetteringOnMessageExpiration",
            "DefaultMessageTimeToLive",
            "ForwardDeadLetteredMessagesTo",
            "ForwardTo",
            "LockDuration",
            "MaxDeliveryCount",
            "RequiresSession",
            "Status"
        );
        var subscriptionProperties = new SubscriptionProperties(
            OptionalBoolean(properties, "DeadLetteringOnMessageExpiration", $"{path}.Properties"),
            OptionalDuration(
                properties,
                "DefaultMessageTimeToLive",
                $"{path}.Properties",
                mustBePositive: true
            ),
            OptionalDuration(
                properties,
                "LockDuration",
                $"{path}.Properties",
                mustBePositive: true
            ),
            OptionalInteger(properties, "MaxDeliveryCount", $"{path}.Properties"),
            OptionalBoolean(properties, "RequiresSession", $"{path}.Properties"),
            OptionalForwarding(properties, "ForwardDeadLetteredMessagesTo", $"{path}.Properties"),
            OptionalForwarding(properties, "ForwardTo", $"{path}.Properties"),
            OptionalStatus(
                properties,
                "Status",
                $"{path}.Properties",
                MessagingStatusParser.ParseSubscription
            ),
            AutoDeleteOnIdle: OptionalAutoDeleteOnIdle(properties, $"{path}.Properties")
        );

        var rules = ReadArray(obj, "Rules", path, (rule, rulePath) =>
            ParseRule(rule, rulePath, sqlOptions)
        );
        EnsureUnique(rules.Select(rule => rule.Name), $"{path}.Rules");
        return new SubscriptionConfiguration(name, subscriptionProperties, rules);
    }

    private static RuleConfiguration ParseRule(
        JsonElement element,
        string path,
        SqlOptions sqlOptions
    )
    {
        var obj = Object(element, path);
        Only(obj, path, "Name", "Properties");
        var name = RequiredString(obj, "Name", path);
        var propertiesPath = $"{path}.Properties";
        var properties = Object(Required(obj, "Properties", path), propertiesPath);
        Only(properties, propertiesPath, "FilterType", "CorrelationFilter", "SqlFilter", "Action");
        var filterType = RequiredString(properties, "FilterType", propertiesPath);

        if (filterType.Equals("Correlation", StringComparison.OrdinalIgnoreCase))
        {
            if (properties.TryGetProperty("SqlFilter", out _))
            {
                throw Error($"{propertiesPath}.SqlFilter", "is not valid for a Correlation rule");
            }

            var filterPath = $"{propertiesPath}.CorrelationFilter";
            var filter = Object(
                Required(properties, "CorrelationFilter", propertiesPath),
                filterPath
            );
            Only(
                filter,
                filterPath,
                "CorrelationId",
                "ContentType",
                "Label",
                "MessageId",
                "Properties",
                "ReplyTo",
                "ReplyToSessionId",
                "SessionId",
                "To"
            );
            var appProperties = new Dictionary<string, JsonElement>(StringComparer.Ordinal);
            if (filter.TryGetProperty("Properties", out var appPropertiesElement))
            {
                var appPropertiesObject = Object(appPropertiesElement, $"{filterPath}.Properties");
                foreach (var property in appPropertiesObject.EnumerateObject())
                {
                    if (
                        property.Value.ValueKind
                        is JsonValueKind.Null
                            or JsonValueKind.Object
                            or JsonValueKind.Array
                    )
                    {
                        throw new ConfigurationParseException(
                            "must be a non-null JSON scalar",
                            $"{filterPath}.Properties.{property.Name}",
                            safePath: $"{filterPath}.Properties"
                        );
                    }

                    if (
                        property.Value.ValueKind == JsonValueKind.Number
                        && !property.Value.TryGetDecimal(out _)
                        && (
                            !property.Value.TryGetDouble(out var number) || !double.IsFinite(number)
                        )
                    )
                    {
                        throw new ConfigurationParseException(
                            "number is outside the supported finite range",
                            $"{filterPath}.Properties.{property.Name}",
                            safePath: $"{filterPath}.Properties"
                        );
                    }

                    appProperties.Add(property.Name, property.Value.Clone());
                }
            }

            var action = OptionalObject(properties, "Action", propertiesPath);
            if (action.ValueKind != JsonValueKind.Undefined)
            {
                throw Error(
                    $"{propertiesPath}.Action",
                    "SQL actions are only supported with SQL rules"
                );
            }

            return new RuleConfiguration(
                name,
                new CorrelationRuleFilter(
                    OptionalString(filter, "CorrelationId", filterPath),
                    OptionalString(filter, "ContentType", filterPath),
                    OptionalString(filter, "Label", filterPath),
                    OptionalString(filter, "MessageId", filterPath),
                    OptionalString(filter, "ReplyTo", filterPath),
                    OptionalString(filter, "ReplyToSessionId", filterPath),
                    OptionalString(filter, "SessionId", filterPath),
                    OptionalString(filter, "To", filterPath),
                    appProperties
                ),
                null
            );
        }

        if (filterType.Equals("Sql", StringComparison.OrdinalIgnoreCase))
        {
            if (properties.TryGetProperty("CorrelationFilter", out _))
            {
                throw Error($"{propertiesPath}.CorrelationFilter", "is not valid for a SQL rule");
            }

            var filterPath = $"{propertiesPath}.SqlFilter";
            var filter = Object(Required(properties, "SqlFilter", propertiesPath), filterPath);
            Only(filter, filterPath, "SqlExpression");
            var expression = RequiredString(filter, "SqlExpression", filterPath);
            ValidateSql(
                () => SqlFilter.Parse(expression, sqlOptions),
                $"{filterPath}.SqlExpression",
                "filter"
            );
            string? actionExpression = null;
            if (properties.TryGetProperty("Action", out var actionElement))
            {
                var actionPath = $"{propertiesPath}.Action";
                var action = Object(actionElement, actionPath);
                Only(action, actionPath, "SqlExpression");
                actionExpression = RequiredString(action, "SqlExpression", actionPath);
                ValidateSql(
                    () => SqlAction.Parse(actionExpression, sqlOptions),
                    $"{actionPath}.SqlExpression",
                    "action"
                );
            }

            return new RuleConfiguration(name, new SqlRuleFilter(expression), actionExpression);
        }

        throw Error(
            $"{propertiesPath}.FilterType",
            $"unsupported filter type '{filterType}'; supported values are Correlation and Sql"
        );
    }

    private static LoggingConfiguration ParseLogging(JsonElement element, string path)
    {
        var obj = Object(element, path);
        Only(obj, path, "Type");
        return new LoggingConfiguration(RequiredString(obj, "Type", path));
    }

    private static List<T> ReadArray<T>(
        JsonElement obj,
        string propertyName,
        string path,
        Func<JsonElement, string, T> parse
    )
    {
        if (!obj.TryGetProperty(propertyName, out var element))
        {
            return [];
        }

        var arrayPath = $"{path}.{propertyName}";
        var array = Array(element, arrayPath);
        var result = new List<T>(array.GetArrayLength());
        for (var index = 0; index < array.GetArrayLength(); index++)
        {
            result.Add(parse(array[index], $"{arrayPath}[{index}]"));
        }

        return result;
    }

    private static JsonElement OptionalObject(JsonElement obj, string propertyName, string path) =>
        obj.TryGetProperty(propertyName, out var element)
            ? Object(element, $"{path}.{propertyName}")
            : default;

    private static JsonElement Object(JsonElement element, string path)
    {
        if (element.ValueKind != JsonValueKind.Object)
        {
            throw Error(path, "must be a JSON object");
        }

        return element;
    }

    private static JsonElement Array(JsonElement element, string path)
    {
        if (element.ValueKind != JsonValueKind.Array)
        {
            throw Error(path, "must be a JSON array");
        }

        return element;
    }

    private static void Only(JsonElement obj, string path, params ReadOnlySpan<string> allowed)
    {
        if (obj.ValueKind == JsonValueKind.Undefined)
        {
            return;
        }

        foreach (var property in obj.EnumerateObject())
        {
            if (!allowed.Contains(property.Name, StringComparer.Ordinal))
            {
                throw new ConfigurationParseException(
                    $"unsupported property '{property.Name}'; remove it or add support before loading",
                    $"{path}.{property.Name}",
                    safePath: path
                );
            }
        }
    }

    private static JsonElement Required(JsonElement obj, string name, string path)
    {
        if (!obj.TryGetProperty(name, out var value))
        {
            throw Error($"{path}.{name}", "is required");
        }

        return value;
    }

    private static string RequiredString(JsonElement obj, string name, string path) =>
        String(Required(obj, name, path), $"{path}.{name}");

    private static string String(JsonElement element, string path)
    {
        if (
            element.ValueKind != JsonValueKind.String
            || string.IsNullOrWhiteSpace(element.GetString())
        )
        {
            throw Error(path, "must be a non-empty string");
        }

        return element.GetString()!;
    }

    private static string? OptionalString(JsonElement obj, string name, string path)
    {
        if (!TryGet(obj, name, out var element))
        {
            return null;
        }

        if (element.ValueKind != JsonValueKind.String)
        {
            throw Error($"{path}.{name}", "must be a string");
        }

        return element.GetString();
    }

    private static string? OptionalForwarding(JsonElement obj, string name, string path)
    {
        var raw = OptionalString(obj, name, path);
        if (raw is null)
        {
            return null;
        }

        var target = ForwardingTarget.Parse(raw, out var error);
        if (error is not null)
        {
            throw Error($"{path}.{name}", error);
        }

        return target;
    }

    private static bool? OptionalBoolean(JsonElement obj, string name, string path)
    {
        if (!TryGet(obj, name, out var element))
        {
            return null;
        }

        if (element.ValueKind is not (JsonValueKind.True or JsonValueKind.False))
        {
            throw Error($"{path}.{name}", "must be true or false");
        }

        return element.GetBoolean();
    }

    private static int? OptionalInteger(JsonElement obj, string name, string path)
    {
        if (!TryGet(obj, name, out var element))
        {
            return null;
        }

        if (
            element.ValueKind != JsonValueKind.Number
            || !element.TryGetInt32(out var value)
            || value <= 0
        )
        {
            throw Error($"{path}.{name}", "must be a positive 32-bit integer");
        }

        return value;
    }

    private static TimeSpan? OptionalAutoDeleteOnIdle(JsonElement obj, string path)
    {
        var duration = OptionalDuration(obj, "AutoDeleteOnIdle", path, mustBePositive: true);
        if (duration is { } value && !AutoDeleteOnIdlePolicy.IsValid(value))
        {
            throw Error(
                $"{path}.AutoDeleteOnIdle",
                "must be at least 5 minutes (PT5M) or P10675199DT2H48M5.4775807S"
            );
        }

        return duration;
    }

    private static TimeSpan? OptionalDuration(
        JsonElement obj,
        string name,
        string path,
        bool mustBePositive = false
    )
    {
        if (!TryGet(obj, name, out var element))
        {
            return null;
        }

        var value = String(element, $"{path}.{name}");
        try
        {
            var duration = XmlConvert.ToTimeSpan(value);
            if (duration < TimeSpan.Zero || mustBePositive && duration == TimeSpan.Zero)
            {
                throw Error(
                    $"{path}.{name}",
                    mustBePositive ? "must be greater than zero" : "must not be negative"
                );
            }

            return duration;
        }
        catch (Exception exception)
            when (exception
                    is (FormatException or OverflowException)
                        and not ConfigurationParseException
            )
        {
            throw new ConfigurationParseException(
                $"must be an ISO-8601 duration, got '{value}'",
                $"{path}.{name}",
                exception
            );
        }
    }

    private static MessagingStatus OptionalStatus(
        JsonElement obj,
        string name,
        string path,
        Func<string?, MessagingStatus> parse
    )
    {
        if (!TryGet(obj, name, out var element))
        {
            return MessagingStatus.Active;
        }

        var value = String(element, $"{path}.{name}");
        try
        {
            return parse(value);
        }
        catch (FormatException exception)
        {
            throw Error($"{path}.{name}", exception.Message);
        }
    }

    private static (
        List<QueueConfiguration> Queues,
        List<TopicConfiguration> Topics
    ) ValidateForwarding(
        List<QueueConfiguration> queues,
        List<TopicConfiguration> topics,
        string path
    )
    {
        var canonical = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var queue in queues)
        {
            canonical[queue.Name] = queue.Name;
        }

        foreach (var topic in topics)
        {
            canonical[topic.Name] = topic.Name;
        }

        var nodes = new List<ForwardingNode>();
        var sourcePaths = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        var updatedQueues = new List<QueueConfiguration>(queues.Count);
        for (var index = 0; index < queues.Count; index++)
        {
            var queue = queues[index];
            var basePath = $"{path}.Queues[{index}]";
            sourcePaths[queue.Name] = basePath;
            var properties = queue.Properties;
            var forwardTo = CanonicalTarget(
                properties.ForwardTo,
                $"{basePath}.Properties.ForwardTo"
            );
            var deadLetterTo = CanonicalTarget(
                properties.ForwardDeadLetteredMessagesTo,
                $"{basePath}.Properties.ForwardDeadLetteredMessagesTo"
            );
            var links = new List<ForwardingLink>();
            if (forwardTo is not null)
            {
                links.Add(new(forwardTo, "Properties.ForwardTo"));
            }

            if (deadLetterTo is not null)
            {
                links.Add(new(deadLetterTo, "Properties.ForwardDeadLetteredMessagesTo"));
            }

            nodes.Add(new(queue.Name, links));
            updatedQueues.Add(
                queue with
                {
                    Properties = properties with
                    {
                        ForwardTo = forwardTo,
                        ForwardDeadLetteredMessagesTo = deadLetterTo,
                    },
                }
            );
        }

        var updatedTopics = new List<TopicConfiguration>(topics.Count);
        for (var topicIndex = 0; topicIndex < topics.Count; topicIndex++)
        {
            var topic = topics[topicIndex];
            var basePath = $"{path}.Topics[{topicIndex}]";
            sourcePaths[topic.Name] = basePath;
            var links = new List<ForwardingLink>();
            var updatedSubscriptions = new List<SubscriptionConfiguration>(
                topic.Subscriptions.Count
            );
            for (
                var subscriptionIndex = 0;
                subscriptionIndex < topic.Subscriptions.Count;
                subscriptionIndex++
            )
            {
                var subscription = topic.Subscriptions[subscriptionIndex];
                var subscriptionPath = $"{basePath}.Subscriptions[{subscriptionIndex}].Properties";
                var properties = subscription.Properties;
                var forwardTo = CanonicalTarget(
                    properties.ForwardTo,
                    $"{subscriptionPath}.ForwardTo"
                );
                var deadLetterTo = CanonicalTarget(
                    properties.ForwardDeadLetteredMessagesTo,
                    $"{subscriptionPath}.ForwardDeadLetteredMessagesTo"
                );
                if (forwardTo is not null)
                {
                    links.Add(
                        new(forwardTo, $"Subscriptions[{subscriptionIndex}].Properties.ForwardTo")
                    );
                }

                if (deadLetterTo is not null)
                {
                    links.Add(
                        new(
                            deadLetterTo,
                            $"Subscriptions[{subscriptionIndex}].Properties.ForwardDeadLetteredMessagesTo"
                        )
                    );
                }

                updatedSubscriptions.Add(
                    subscription with
                    {
                        Properties = properties with
                        {
                            ForwardTo = forwardTo,
                            ForwardDeadLetteredMessagesTo = deadLetterTo,
                        },
                    }
                );
            }
            nodes.Add(new(topic.Name, links));
            updatedTopics.Add(topic with { Subscriptions = updatedSubscriptions });
        }

        if (ForwardingValidator.FindProblem(nodes) is { } problem)
        {
            var sourcePath = sourcePaths[problem.SourceName];
            var propertyPath = $"{sourcePath}.{problem.Property}";
            if (problem.IsCycle)
            {
                throw Error(
                    propertyPath,
                    $"forwarding cycle detected: {string.Join(" -> ", problem.Cycle)}",
                    "SBLV005"
                );
            }

            throw Error(
                propertyPath,
                $"forwarding target '{problem.Target}' was not found in this namespace",
                "SBLV004"
            );
        }

        return (updatedQueues, updatedTopics);

        string? CanonicalTarget(string? target, string targetPath)
        {
            if (target is null)
            {
                return null;
            }

            if (!canonical.TryGetValue(target, out var resolved))
            {
                throw Error(
                    targetPath,
                    $"forwarding target '{target}' was not found in this namespace",
                    "SBLV004"
                );
            }

            return resolved;
        }
    }

    private static void EnsureUnique(IEnumerable<string> values, string path)
    {
        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var value in values)
        {
            AddUnique(seen, value, path);
        }
    }

    private static void AddUnique(HashSet<string> names, string name, string path)
    {
        if (!names.Add(name))
        {
            throw Error(path, $"contains duplicate name '{name}'", "SBLV003");
        }
    }

    private static bool TryGet(JsonElement obj, string name, out JsonElement value)
    {
        if (obj.ValueKind == JsonValueKind.Object)
        {
            return obj.TryGetProperty(name, out value);
        }

        value = default;
        return false;
    }

    private static ConfigurationParseException Error(
        string path,
        string message,
        string code = "SBLV001"
    ) => new(message, path, code: code);

    private static void ValidateSql(Action parse, string path, string kind)
    {
        try
        {
            parse();
        }
        catch (SqlParseException exception)
        {
            throw new ConfigurationParseException(
                $"invalid SQL {kind}: {exception.Message}",
                path,
                exception,
                "SBLV006"
            );
        }
    }
}
