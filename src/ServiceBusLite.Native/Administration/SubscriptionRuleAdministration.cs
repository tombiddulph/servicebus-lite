using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Xml;
using System.Xml.Linq;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;

namespace ServiceBusLite.Administration;

internal static class SubscriptionRuleAdministration
{
    private const string AtomNamespace = "http://www.w3.org/2005/Atom";
    private const string ServiceBusNamespace = "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";
    private const string XmlSchemaNamespace = "http://www.w3.org/2001/XMLSchema";
    private static readonly XNamespace Atom = AtomNamespace;
    private static readonly XNamespace ServiceBus = ServiceBusNamespace;
    private static readonly XNamespace Xsi = "http://www.w3.org/2001/XMLSchema-instance";
    private static readonly XNamespace Xsd = XmlSchemaNamespace;

    public static async Task<bool> TryHandleAsync(
        HttpContext context,
        QueueMetadataStore store,
        Action<MissingEntityOperation, MissingEntityType, string>? recordMissing = null)
    {
        var path = context.Request.Path.Value?.Trim('/');
        if (string.IsNullOrWhiteSpace(path))
        {
            return false;
        }

        var parts = path.Split('/');
        if (parts.Length is < 2 or > 5 || !parts[1].Equals("Subscriptions", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        var topic = store.GetTopic(parts[0]);
        if (parts.Length == 2)
        {
            if (context.Request.Method != HttpMethods.Get)
            {
                context.Response.StatusCode = StatusCodes.Status405MethodNotAllowed;
                return true;
            }

            if (topic is null)
            {
                context.Response.StatusCode = StatusCodes.Status404NotFound;
                recordMissing?.Invoke(MissingEntityOperation.AdminLookup, MissingEntityType.Topic, parts[0]);
            }
            else
            {
                await WriteFeedAsync(context, "subscriptions", topic.Configuration.Subscriptions,
                    sub => SubscriptionEntry(context, store, topic.Name, sub), GetSkip(context), GetTop(context),
                    $"{AtomFeed.Segment(topic.Name)}/Subscriptions");
            }

            return true;
        }

        if (topic is null)
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            RecordMissingParentTopic(context.Request, parts, recordMissing);
            return true;
        }

        var subscriptionName = parts[2];
        if (parts.Length == 3)
        {
            await HandleSubscriptionAsync(context, store, topic, subscriptionName, recordMissing);
            return true;
        }

        if (parts.Length == 4 && parts[3].Equals("Rules", StringComparison.OrdinalIgnoreCase))
        {
            if (context.Request.Method != HttpMethods.Get)
            {
                context.Response.StatusCode = StatusCodes.Status405MethodNotAllowed;
                return true;
            }

            var subscription = Find(topic.Configuration.Subscriptions, subscriptionName);
            if (subscription is null)
            {
                context.Response.StatusCode = StatusCodes.Status404NotFound;
                recordMissing?.Invoke(MissingEntityOperation.AdminLookup, MissingEntityType.Subscription,
                    $"{topic.Name}/Subscriptions/{subscriptionName}");
            }
            else
            {
                var effectiveRules = EffectiveRules(subscription);
                await WriteFeedAsync(context, "rules", effectiveRules,
                    rule => RuleEntry(context, store, topic.Name, subscription.Name, rule),
                    GetSkip(context), GetTop(context),
                    $"{AtomFeed.Segment(topic.Name)}/Subscriptions/{AtomFeed.Segment(subscription.Name)}/Rules");
            }

            return true;
        }

        if (parts.Length == 5 && parts[3].Equals("Rules", StringComparison.OrdinalIgnoreCase))
        {
            await HandleRuleAsync(context, store, topic, subscriptionName, parts[4], recordMissing);
            return true;
        }

        return false;
    }

    private static async Task HandleSubscriptionAsync(
        HttpContext context,
        QueueMetadataStore store,
        TopicMetadata topic,
        string name,
        Action<MissingEntityOperation, MissingEntityType, string>? recordMissing)
    {
        var subscription = Find(topic.Configuration.Subscriptions, name);
        switch (context.Request.Method)
        {
            case "GET" when subscription is not null:
                store.TouchSubscription(topic.Name, subscription.Name);
                await WriteEntryAsync(context, SubscriptionEntry(context, store, topic.Name, subscription));
                return;
            case "DELETE" when subscription is not null:
                context.Response.StatusCode = MutationStatus(store.TryRemoveSubscription(topic.Name, name));
                return;
            case "PUT":
                try
                {
                    var parsed = SubscriptionRuleXmlParser.ParseSubscription(name, await ReadBodyAsync(context), store.SqlOptions);
                    var updating = context.Request.Headers.ContainsKey("If-Match");
                    var result = updating
                        ? store.TryUpdateSubscription(topic.Name, parsed)
                        : store.TryAddSubscription(topic.Name, parsed);
                    if (result != TopicMutationResult.Success)
                    {
                        context.Response.StatusCode = MutationStatus(result);
                        if (updating && result == TopicMutationResult.NotFound)
                        {
                            recordMissing?.Invoke(MissingEntityOperation.AdminUpdate, MissingEntityType.Subscription,
                                $"{topic.Name}/Subscriptions/{name}");
                        }
                        return;
                    }

                    var current = store.GetTopic(topic.Name);
                    var updated = current is null ? parsed : Find(current.Configuration.Subscriptions, name) ?? parsed;
                    await WriteEntryAsync(context, SubscriptionEntry(context, store, topic.Name, updated));
                }
                catch (Exception ex) when (IsBadRequest(ex))
                {
                    context.Response.StatusCode = StatusCodes.Status400BadRequest;
                }
                return;
            default:
                context.Response.StatusCode = StatusCodes.Status404NotFound;
                if (AdminOperationForMissing(context.Request) is { } missingOperation)
                {
                    recordMissing?.Invoke(missingOperation, MissingEntityType.Subscription,
                        $"{topic.Name}/Subscriptions/{name}");
                }
                return;
        }
    }

    private static async Task HandleRuleAsync(
        HttpContext context,
        QueueMetadataStore store,
        TopicMetadata topic,
        string subscriptionName,
        string ruleName,
        Action<MissingEntityOperation, MissingEntityType, string>? recordMissing)
    {
        var subscription = Find(topic.Configuration.Subscriptions, subscriptionName);
        if (subscription is null)
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            if (AdminOperationForMissing(context.Request) is { } missingOperation)
            {
                recordMissing?.Invoke(missingOperation, MissingEntityType.Subscription,
                    $"{topic.Name}/Subscriptions/{subscriptionName}");
            }
            return;
        }

        var existing = Find(EffectiveRules(subscription), ruleName);
        switch (context.Request.Method)
        {
            case "GET" when existing is not null:
                store.TouchSubscription(topic.Name, subscription.Name);
                await WriteEntryAsync(context, RuleEntry(context, store, topic.Name, subscription.Name, existing));
                return;
            case "DELETE" when existing is not null:
                context.Response.StatusCode = MutationStatus(
                    store.TryRemoveRule(topic.Name, subscriptionName, ruleName));
                return;
            case "PUT":
                try
                {
                    var parsed = SubscriptionRuleXmlParser.ParseRule(await ReadBodyAsync(context), store.SqlOptions);
                    if (!parsed.Name.Equals(ruleName, StringComparison.OrdinalIgnoreCase))
                    {
                        context.Response.StatusCode = StatusCodes.Status400BadRequest;
                        return;
                    }

                    var updating = context.Request.Headers.ContainsKey("If-Match");
                    var materializingSyntheticDefault = updating &&
                        subscription.Rules.Count == 0 && subscription.CreateDefaultRuleWhenEmpty &&
                        parsed.Name.Equals("$Default", StringComparison.OrdinalIgnoreCase);
                    var result = updating && !materializingSyntheticDefault
                        ? store.TryUpdateRule(topic.Name, subscriptionName, parsed)
                        : store.TryAddRule(topic.Name, subscriptionName, parsed);
                    if (result != TopicMutationResult.Success)
                    {
                        context.Response.StatusCode = MutationStatus(result);
                        return;
                    }

                    await WriteEntryAsync(context, RuleEntry(context, store, topic.Name, subscriptionName, parsed));
                }
                catch (Exception ex) when (IsBadRequest(ex))
                {
                    context.Response.StatusCode = StatusCodes.Status400BadRequest;
                }
                return;
            default:
                context.Response.StatusCode = StatusCodes.Status404NotFound;
                return;
        }
    }

    private static void RecordMissingParentTopic(
        HttpRequest request,
        string[] parts,
        Action<MissingEntityOperation, MissingEntityType, string>? recordMissing)
    {
        if (recordMissing is null || parts.Length < 3)
        {
            return;
        }

        if (parts.Length == 3)
        {
            if (HttpMethods.IsPut(request.Method) && !request.Headers.ContainsKey("If-Match"))
            {
                recordMissing(MissingEntityOperation.AdminCreate, MissingEntityType.Topic, parts[0]);
            }
            else if (AdminOperationForMissing(request) is { } operation)
            {
                recordMissing(operation, MissingEntityType.Subscription, $"{parts[0]}/Subscriptions/{parts[2]}");
            }

            return;
        }

        if (parts.Length == 4 && parts[3].Equals("Rules", StringComparison.OrdinalIgnoreCase))
        {
            if (HttpMethods.IsGet(request.Method))
            {
                recordMissing(MissingEntityOperation.AdminLookup, MissingEntityType.Subscription,
                    $"{parts[0]}/Subscriptions/{parts[2]}");
            }

            return;
        }

        if (parts.Length == 5 && parts[3].Equals("Rules", StringComparison.OrdinalIgnoreCase) &&
            AdminOperationForMissing(request) is { } ruleOperation)
        {
            recordMissing(ruleOperation, MissingEntityType.Subscription, $"{parts[0]}/Subscriptions/{parts[2]}");
        }
    }

    private static MissingEntityOperation? AdminOperationForMissing(HttpRequest request) => request.Method switch
    {
        "GET" => MissingEntityOperation.AdminLookup,
        "DELETE" => MissingEntityOperation.AdminDelete,
        "PUT" => request.Headers.ContainsKey("If-Match")
            ? MissingEntityOperation.AdminUpdate
            : MissingEntityOperation.AdminCreate,
        _ => null
    };

    private static bool IsBadRequest(Exception exception) =>
        exception is XmlException or FormatException or OverflowException or ArgumentException or InvalidOperationException or NotSupportedException;

    private static int MutationStatus(TopicMutationResult result) => result switch
    {
        TopicMutationResult.Success => StatusCodes.Status200OK,
        TopicMutationResult.AlreadyExists or TopicMutationResult.ConfigurationOwned => StatusCodes.Status409Conflict,
        _ => StatusCodes.Status404NotFound
    };

    private static async Task<string> ReadBodyAsync(HttpContext context)
    {
        using var reader = new StreamReader(context.Request.Body, Encoding.UTF8, detectEncodingFromByteOrderMarks: true, leaveOpen: true);
        return await reader.ReadToEndAsync(context.RequestAborted);
    }

    private static int GetSkip(HttpContext context) =>
        int.TryParse(context.Request.Query["$skip"], NumberStyles.None, CultureInfo.InvariantCulture, out var skip)
            ? skip
            : 0;

    private static int GetTop(HttpContext context) =>
        int.TryParse(context.Request.Query["$top"], NumberStyles.None, CultureInfo.InvariantCulture, out var top)
            ? top
            : 100;

    private static async Task WriteFeedAsync<T>(
        HttpContext context,
        string collection,
        IEnumerable<T> items,
        Func<T, XElement> entry,
        int skip,
        int top,
        string endpointPath)
    {
        var feed = AtomFeed.Create(context, collection, [.. items], skip, top, entry, endpointPath);
        context.Response.ContentType = "application/atom+xml;type=feed;charset=utf-8";
        await context.Response.WriteAsync(new XDocument(feed).ToString(SaveOptions.DisableFormatting), context.RequestAborted);
    }

    private static Task WriteEntryAsync(HttpContext context, XElement entry)
    {
        context.Response.ContentType = "application/atom+xml;type=entry;charset=utf-8";
        return context.Response.WriteAsync(entry.ToString(SaveOptions.DisableFormatting), context.RequestAborted);
    }

    private static IReadOnlyList<RuleConfiguration> EffectiveRules(SubscriptionConfiguration subscription)
    {
        if (subscription.Rules.Count == 0 && subscription.CreateDefaultRuleWhenEmpty)
        {
            return [new RuleConfiguration("$Default", new SqlRuleFilter("1=1"), null)];
        }

        return subscription.Rules;
    }

    private static XElement SubscriptionEntry(
        HttpContext context,
        QueueMetadataStore store,
        string topic,
        SubscriptionConfiguration subscription)
    {
        var now = store.Clock.GetUtcNow();
        var accessedAt = store.GetSubscriptionLastActivity(topic, subscription.Name) ?? now;
        var counts = store.ReadCounts?.Invoke($"{topic}/Subscriptions/{subscription.Name}") ?? default;
        var description = counts.Apply(SubscriptionResponseDescription(subscription), now, accessedAt);
        string relativePath =
            $"{AtomFeed.Segment(topic)}/Subscriptions/{AtomFeed.Segment(subscription.Name)}";
        return AtomFeed.CreateEntry(context, subscription.Name, relativePath, description, now, store.NamespaceName);
    }

    private static XElement SubscriptionEntry(SubscriptionConfiguration subscription) =>
        Entry(subscription.Name, SubscriptionDescription(subscription));

    private static XElement RuleEntry(RuleConfiguration rule) =>
        Entry(rule.Name, RuleDescription(rule));

    private static XElement RuleEntry(
        HttpContext context,
        QueueMetadataStore store,
        string topic,
        string subscription,
        RuleConfiguration rule)
    {
        var now = store.Clock.GetUtcNow();
        string relativePath =
            $"{AtomFeed.Segment(topic)}/Subscriptions/{AtomFeed.Segment(subscription)}/Rules/{AtomFeed.Segment(rule.Name)}";
        return AtomFeed.CreateEntry(context, rule.Name, relativePath, RuleDescription(rule), now, store.NamespaceName);
    }

    internal static string SerializeSubscription(SubscriptionConfiguration subscription) =>
        SubscriptionEntry(subscription).ToString(SaveOptions.DisableFormatting);

    internal static string SerializeRule(RuleConfiguration rule) =>
        RuleEntry(rule).ToString(SaveOptions.DisableFormatting);

    private static XElement Entry(string title, XElement description) =>
        new(Atom + "entry",
            new XElement(Atom + "title", title),
            new XElement(Atom + "content", new XAttribute("type", "application/xml"), description));

    private static XElement SubscriptionResponseDescription(SubscriptionConfiguration subscription)
    {
        var description = SubscriptionDescription(subscription);
        void Default(string name, object value)
        {
            var field = ServiceBus + name;
            if (description.Element(field) is null)
            {
                description.Add(new XElement(field, value));
            }
        }

        Default("LockDuration", TimeSpan.FromMinutes(1));
        Default("DefaultMessageTimeToLive", TimeSpan.MaxValue);
        Default("AutoDeleteOnIdle", TimeSpan.MaxValue);
        Default("DeadLetteringOnMessageExpiration", false);
        Default("DeadLetteringOnFilterEvaluationExceptions", true);
        Default("MaxDeliveryCount", 10);
        Default("RequiresSession", false);
        Default("EnableBatchedOperations", true);
        Default("Status", "Active");
        Default("EntityAvailabilityStatus", "Available");
        if (description.Element(ServiceBus + "DefaultRuleDescription") is null &&
            EffectiveRules(subscription).FirstOrDefault(rule =>
                rule.Name.Equals("$Default", StringComparison.OrdinalIgnoreCase)) is { } defaultRule)
        {
            var defaultDescription = RuleDescription(defaultRule);
            defaultDescription.Name = ServiceBus + "DefaultRuleDescription";
            description.Add(defaultDescription);
        }

        return description;
    }

    private static XElement SubscriptionDescription(SubscriptionConfiguration subscription)
    {
        var properties = subscription.Properties;
        var description = new XElement(ServiceBus + "SubscriptionDescription",
            Duration("LockDuration", properties.LockDuration),
            Duration("DefaultMessageTimeToLive", properties.DefaultMessageTimeToLive),
            Duration("AutoDeleteOnIdle", properties.AutoDeleteOnIdle),
            Boolean("DeadLetteringOnMessageExpiration", properties.DeadLetteringOnMessageExpiration),
            Boolean("DeadLetteringOnFilterEvaluationExceptions", properties.DeadLetteringOnFilterEvaluationExceptions),
            Integer("MaxDeliveryCount", properties.MaxDeliveryCount),
            Boolean("RequiresSession", properties.RequiresSession),
            Boolean("EnableBatchedOperations", properties.EnableBatchedOperations),
            new XElement(ServiceBus + "Status", properties.Status));
        if (properties.UserMetadata is not null)
        {
            description.Add(new XElement(ServiceBus + "UserMetadata", properties.UserMetadata));
        }

        if (properties.ForwardTo is not null)
        {
            description.Add(new XElement(ServiceBus + "ForwardTo", properties.ForwardTo));
        }

        if (properties.ForwardDeadLetteredMessagesTo is not null)
        {
            description.Add(new XElement(ServiceBus + "ForwardDeadLetteredMessagesTo", properties.ForwardDeadLetteredMessagesTo));
        }

        if (subscription.Rules.FirstOrDefault(rule => rule.Name.Equals("$Default", StringComparison.OrdinalIgnoreCase)) is { } defaultRule)
        {
            var defaultDescription = RuleDescription(defaultRule);
            defaultDescription.Name = ServiceBus + "DefaultRuleDescription";
            description.Add(defaultDescription);
        }
        return description;
    }

    private static XElement RuleDescription(RuleConfiguration rule)
    {
        XElement filter;
        XElement action;
        switch (rule.Filter)
        {
            case SqlRuleFilter sql:
                var filterType = (rule.ActionExpression, sql.Expression) switch
                {
                    (null, "1=1") => "TrueFilter",
                    (null, "1=0") => "FalseFilter",
                    _ => "SqlFilter"
                };
                filter = new XElement(ServiceBus + "Filter",
                    new XAttribute(Xsi + "type", filterType),
                    new XElement(ServiceBus + "SqlExpression", sql.Expression));
                action = rule.ActionExpression is { } expression
                    ? new XElement(ServiceBus + "Action",
                        new XAttribute(Xsi + "type", "SqlRuleAction"),
                        new XElement(ServiceBus + "SqlExpression", expression))
                    : new XElement(ServiceBus + "Action",
                        new XAttribute(Xsi + "type", "EmptyRuleAction"));
                break;
            case CorrelationRuleFilter correlation:
                filter = CorrelationFilter(correlation);
                action = new XElement(ServiceBus + "Action",
                    new XAttribute(Xsi + "type", "EmptyRuleAction"));
                break;
            default:
                throw new NotSupportedException($"Rule filter '{rule.Filter.GetType().Name}' cannot be represented as Service Bus XML.");
        }

        return new XElement(ServiceBus + "RuleDescription",
            new XAttribute(XNamespace.Xmlns + "i", Xsi.NamespaceName),
            new XElement(ServiceBus + "Name", rule.Name),
            filter,
            action);
    }

    private static XElement CorrelationFilter(CorrelationRuleFilter filter)
    {
        var element = new XElement(ServiceBus + "Filter",
            new XAttribute(Xsi + "type", "CorrelationFilter"));
        Add(element, "CorrelationId", filter.CorrelationId);
        Add(element, "ContentType", filter.ContentType);
        Add(element, "Label", filter.Label);
        Add(element, "MessageId", filter.MessageId);
        Add(element, "ReplyTo", filter.ReplyTo);
        Add(element, "ReplyToSessionId", filter.ReplyToSessionId);
        Add(element, "SessionId", filter.SessionId);
        Add(element, "To", filter.To);
        if (filter.Properties.Count > 0)
        {
            element.Add(new XElement(ServiceBus + "Properties", filter.Properties.Select(pair =>
                new XElement(ServiceBus + "KeyValueOfstringanyType",
                    new XElement(ServiceBus + "Key", pair.Key),
                    ScalarElement(pair.Value)))));
        }

        return element;
    }

    private static XElement ScalarElement(JsonElement value)
    {
        var (type, text) = value.ValueKind switch
        {
            JsonValueKind.String => ("string", value.GetString()!),
            JsonValueKind.True => ("boolean", XmlConvert.ToString(true)),
            JsonValueKind.False => ("boolean", XmlConvert.ToString(false)),
            JsonValueKind.Number when value.TryGetInt32(out var number) => ("int", XmlConvert.ToString(number)),
            JsonValueKind.Number when value.TryGetInt64(out var number) => ("long", XmlConvert.ToString(number)),
            JsonValueKind.Number when value.TryGetDecimal(out var number) => ("decimal", XmlConvert.ToString(number)),
            JsonValueKind.Number => ("double", XmlConvert.ToString(value.GetDouble())),
            _ => throw new NotSupportedException($"Correlation property kind '{value.ValueKind}' cannot be represented as Service Bus XML.")
        };
        // JS expects the xsi:type attribute prefix to be "i" and the value type prefix
        // to be four characters before the colon; Python reads the namespace URI.
        return new XElement(ServiceBus + "Value",
            new XAttribute(XNamespace.Xmlns + "d6p1", Xsd.NamespaceName),
            new XAttribute(Xsi + "type", "d6p1:" + type),
            text);
    }

    private static void Add(XElement parent, string name, string? value)
    {
        if (value is not null)
        {
            parent.Add(new XElement(ServiceBus + name, value));
        }
    }

    private static XElement? Duration(string name, TimeSpan? value) =>
        value is { } duration ? new XElement(ServiceBus + name, XmlConvert.ToString(duration)) : null;

    private static XElement? Boolean(string name, bool? value) =>
        value is { } boolean ? new XElement(ServiceBus + name, XmlConvert.ToString(boolean)) : null;

    private static XElement? Integer(string name, int? value) =>
        value is { } integer ? new XElement(ServiceBus + name, XmlConvert.ToString(integer)) : null;

    private static SubscriptionConfiguration? Find(IReadOnlyList<SubscriptionConfiguration> subscriptions, string name) =>
        subscriptions.FirstOrDefault(subscription => subscription.Name.Equals(name, StringComparison.OrdinalIgnoreCase));

    private static RuleConfiguration? Find(IReadOnlyList<RuleConfiguration> rules, string name) =>
        rules.FirstOrDefault(rule => rule.Name.Equals(name, StringComparison.OrdinalIgnoreCase));
}
