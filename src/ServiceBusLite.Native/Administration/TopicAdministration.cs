using System.Globalization;
using System.Xml;
using System.Xml.Linq;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Management;

namespace ServiceBusLite.Administration;

internal static class TopicAdministration
{
    private const string AtomNamespace = "http://www.w3.org/2005/Atom";
    private const string ServiceBusNamespace = "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";

    public static async Task<bool> TryHandleAsync(
        HttpContext context,
        QueueMetadataStore topics,
        Action<MissingEntityOperation, MissingEntityType, string>? recordMissing = null)
    {
        var path = context.Request.Path.Value?.Trim('/');
        if (string.Equals(path, "$Resources/topics", StringComparison.OrdinalIgnoreCase))
        {
            if (context.Request.Method != HttpMethods.Get)
            {
                context.Response.StatusCode = StatusCodes.Status405MethodNotAllowed;
                return true;
            }

            await WriteFeedAsync(context, topics);
            return true;
        }

        if (string.IsNullOrWhiteSpace(path) || path.Contains('/') || path.StartsWith('$') ||
            path.Equals("health", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        if (context.Request.Method == HttpMethods.Put &&
            await IsTopicDescriptionAsync(context.Request))
        {
            await PutTopicAsync(context, topics, path, recordMissing);
            return true;
        }

        var existing = topics.GetTopic(path);
        switch (context.Request.Method)
        {
            case "GET" when existing is not null:
                topics.TouchTopic(existing.Name);
                await WriteEntryAsync(context, topics, existing);
                return true;
            case "DELETE" when existing is not null:
                try
                {
                    context.Response.StatusCode = topics.TryRemoveTopic(path) switch
                    {
                        TopicMutationResult.Success => StatusCodes.Status200OK,
                        TopicMutationResult.ConfigurationOwned => StatusCodes.Status409Conflict,
                        _ => StatusCodes.Status404NotFound
                    };
                }
                catch (InvalidOperationException)
                {
                    context.Response.StatusCode = StatusCodes.Status409Conflict;
                }
                return true;
            default:
                return false;
        }
    }

    private static async Task<bool> IsTopicDescriptionAsync(HttpRequest request)
    {
        request.EnableBuffering();
        try
        {
            using var reader = XmlReader.Create(request.Body, new XmlReaderSettings
            {
                Async = true,
                DtdProcessing = DtdProcessing.Prohibit
            });
            var document = await XDocument.LoadAsync(reader, LoadOptions.None, request.HttpContext.RequestAborted);
            XNamespace atom = AtomNamespace;
            return document.Elements(atom + "entry").Elements(atom + "content")
                .Elements(XName.Get("TopicDescription", ServiceBusNamespace)).Any();
        }
        catch (XmlException)
        {
            return false;
        }
        finally
        {
            if (request.Body.CanSeek)
            {
                request.Body.Position = 0;
            }
        }
    }

    private static async Task PutTopicAsync(
        HttpContext context,
        QueueMetadataStore topics,
        string name,
        Action<MissingEntityOperation, MissingEntityType, string>? recordMissing)
    {
        try
        {
            using var reader = XmlReader.Create(context.Request.Body, new XmlReaderSettings
            {
                Async = true,
                DtdProcessing = DtdProcessing.Prohibit
            });
            var document = await XDocument.LoadAsync(reader, LoadOptions.None, context.RequestAborted);
            XNamespace atom = AtomNamespace;
            var descriptions = document.Elements(atom + "entry").Elements(atom + "content")
                .Elements(XName.Get("TopicDescription", ServiceBusNamespace)).Take(2).ToArray();
            if (descriptions.Length != 1)
            {
                context.Response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }

            XElement description = descriptions[0];
            foreach (string runtimeField in new[]
                     {
                         "SubscriptionCount", "SqlFilterCount", "CorrelationFilterCount", "SizeInBytes",
                         "MessageCount", "CountDetails", "CreatedAt", "UpdatedAt", "AccessedAt"
                     })
            {
                description.Elements(XName.Get(runtimeField, ServiceBusNamespace)).Remove();
            }

            var updating = context.Request.Headers.ContainsKey("If-Match");
            var topic = TopicMetadataOptionsMapper.FromDescription(name, description);
            TopicMutationResult result = updating ? topics.TryUpdateTopic(topic) : topics.TryAddTopic(topic);
            if (result != TopicMutationResult.Success)
            {
                context.Response.StatusCode = result switch
                {
                    TopicMutationResult.ConfigurationOwned or TopicMutationResult.AlreadyExists => StatusCodes.Status409Conflict,
                    _ => StatusCodes.Status404NotFound
                };
                if (updating && result == TopicMutationResult.NotFound)
                {
                    recordMissing?.Invoke(MissingEntityOperation.AdminUpdate, MissingEntityType.Topic, name);
                }
                return;
            }

            if (!updating && topic.Configuration.Properties.EnablePartitioning == true)
            {
                WarnPartitioning($"Topic '{name}' enables partitioning; partitioning is accepted as compatibility metadata and is not simulated.");
            }

            await WriteEntryAsync(context, topics, topic);
        }
        catch (Exception ex) when (ex is XmlException or FormatException or OverflowException or ArgumentException or InvalidOperationException)
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
        }
    }

    private static async Task WriteFeedAsync(HttpContext context, QueueMetadataStore topics)
    {
        var all = topics.GetTopics();
        if (!int.TryParse(context.Request.Query["$skip"], NumberStyles.None, CultureInfo.InvariantCulture, out var skip))
        {
            skip = 0;
        }

        if (!int.TryParse(context.Request.Query["$top"], NumberStyles.None, CultureInfo.InvariantCulture, out var top))
        {
            top = 100;
        }

        var feed = AtomFeed.Create(context, "topics", all, skip, top, topic => ToEntry(context, topics, topic));
        context.Response.ContentType = "application/atom+xml;type=feed;charset=utf-8";
        await context.Response.WriteAsync(new XDocument(feed).ToString(SaveOptions.DisableFormatting), context.RequestAborted);
    }

    private static Task WriteEntryAsync(HttpContext context, QueueMetadataStore topics, TopicMetadata topic)
    {
        context.Response.ContentType = "application/atom+xml;type=entry;charset=utf-8";
        return context.Response.WriteAsync(ToEntry(context, topics, topic).ToString(SaveOptions.DisableFormatting), context.RequestAborted);
    }

    private static XElement ToEntry(HttpContext context, QueueMetadataStore topics, TopicMetadata topic)
    {
        var now = topics.Clock.GetUtcNow();
        var accessedAt = topics.GetTopicLastActivity(topic.Name) ?? now;
        var description = XElement.Parse(topic.DescriptionXml);
        XNamespace ns = ServiceBusNamespace;
        var subscriptions = topic.Configuration.Subscriptions;
        var rules = subscriptions.SelectMany(sub => sub.Rules);
        description.SetElementValue(ns + "SubscriptionCount", subscriptions.Count);
        description.SetElementValue(ns + "SqlFilterCount", rules.Count(rule => rule.Filter is SqlRuleFilter));
        description.SetElementValue(ns + "CorrelationFilterCount", rules.Count(rule => rule.Filter is CorrelationRuleFilter));
        void Default(string name, object value)
        {
            var field = XName.Get(name, ServiceBusNamespace);
            if (description.Element(field) is null)
            {
                description.Add(new XElement(field, value));
            }
        }

        Default("DefaultMessageTimeToLive", TimeSpan.MaxValue);
        Default("MaxSizeInMegabytes", 1024);
        Default("RequiresDuplicateDetection", false);
        Default("DuplicateDetectionHistoryTimeWindow", TimeSpan.FromMinutes(1));
        Default("EnableBatchedOperations", true);
        Default("FilteringMessagesBeforePublishing", false);
        Default("IsAnonymousAccessible", false);
        if (description.Element(ns + "AuthorizationRules") is null)
        {
            description.Add(new XElement(ns + "AuthorizationRules"));
        }
        Default("Status", "Active");
        Default("SupportOrdering", false);
        Default("AutoDeleteOnIdle", TimeSpan.MaxValue);
        Default("EnablePartitioning", false);
        Default("EntityAvailabilityStatus", "Available");
        Default("EnableSubscriptionPartitioning", false);
        Default("EnableExpress", false);
        Default("MaxMessageSizeInKilobytes", 256L);
        var counted = (topics.ReadCounts?.Invoke(topic.Name) ?? default)
            .Apply(description, now, accessedAt);
        string relativePath = AtomFeed.Segment(topic.Name);
        return AtomFeed.CreateEntry(context, topic.Name, relativePath, counted, now, topics.NamespaceName);
    }

    internal static void WarnPartitioning(string message) => Console.Error.WriteLine(message);
}
