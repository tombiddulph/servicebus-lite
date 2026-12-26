using System.Globalization;
using System.Xml;
using System.Xml.Linq;
using Microsoft.AspNetCore.Http;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Management;

namespace ServiceBusLite.Native.Administration;

/// <summary>
/// Headless counterpart of the queue Atom routes in the managed administration server.
/// It reuses the shared metadata store, mapper, Atom feed and response contract.
/// </summary>
internal static class NativeQueueAtomAdministration
{
    private const string AtomNamespace = "http://www.w3.org/2005/Atom";
    private const string ServiceBusNamespace = "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";

    public static async Task<bool> TryHandleAsync(
        HttpContext context,
        QueueMetadataStore store,
        Action<MissingEntityOperation, MissingEntityType, string>? recordMissing = null)
    {
        string? path = context.Request.Path.Value?.Trim('/');
        if (string.Equals(path, "$Resources/queues", StringComparison.OrdinalIgnoreCase))
        {
            if (context.Request.Method != HttpMethods.Get)
            {
                context.Response.StatusCode = StatusCodes.Status405MethodNotAllowed;
                return true;
            }

            await WriteFeedAsync(context, store);
            return true;
        }

        if (string.IsNullOrWhiteSpace(path) || path.Contains('/') || path.StartsWith('$') ||
            path.Equals("health", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        switch (context.Request.Method)
        {
            case "GET":
                QueueMetadata? existing = store.Get(path);
                if (existing is null)
                {
                    context.Response.StatusCode = StatusCodes.Status404NotFound;
                    recordMissing?.Invoke(MissingEntityOperation.AdminLookup, MissingEntityType.Unknown, path);
                    return true;
                }

                store.TouchQueue(existing.Name);
                await WriteEntryAsync(context, store, existing);
                return true;

            case "PUT":
                await PutQueueAsync(context, store, path, recordMissing);
                return true;

            case "DELETE":
                try
                {
                    if (store.TryRemove(path))
                    {
                        context.Response.StatusCode = StatusCodes.Status200OK;
                    }
                    else
                    {
                        context.Response.StatusCode = StatusCodes.Status404NotFound;
                        recordMissing?.Invoke(MissingEntityOperation.AdminDelete, MissingEntityType.Unknown, path);
                    }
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

    private static async Task PutQueueAsync(
        HttpContext context,
        QueueMetadataStore store,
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
            XDocument document = await XDocument.LoadAsync(reader, LoadOptions.None, context.RequestAborted);
            XNamespace atom = AtomNamespace;
            XElement[] descriptions = [.. document.Elements(atom + "entry").Elements(atom + "content")
                .Elements(XName.Get("QueueDescription", ServiceBusNamespace)).Take(2)];
            if (descriptions.Length != 1)
            {
                context.Response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }

            XElement root = descriptions[0];
            root.Elements(XName.Get("MessageCount", ServiceBusNamespace)).Remove();
            root.Elements(XName.Get("CountDetails", ServiceBusNamespace)).Remove();
            root.Elements(XName.Get("SizeInBytes", ServiceBusNamespace)).Remove();
            root.Elements(XName.Get("CreatedAt", ServiceBusNamespace)).Remove();
            root.Elements(XName.Get("UpdatedAt", ServiceBusNamespace)).Remove();
            root.Elements(XName.Get("AccessedAt", ServiceBusNamespace)).Remove();
            QueueOptions options = QueueMetadataOptionsMapper.Parse(root);
            QueueMetadataOptionsMapper.NormalizeForwarding(root, options);
            var queue = new QueueMetadata(name, root.ToString(SaveOptions.DisableFormatting));
            bool updating = context.Request.Headers.ContainsKey("If-Match");
            bool succeeded = updating ? store.TryUpdate(queue) : store.TryAdd(queue);
            if (!succeeded)
            {
                context.Response.StatusCode = updating
                    ? StatusCodes.Status404NotFound
                    : StatusCodes.Status409Conflict;
                if (updating)
                {
                    recordMissing?.Invoke(MissingEntityOperation.AdminUpdate, MissingEntityType.Queue, name);
                }
                return;
            }

            if (!updating && options.EnablePartitioning)
            {
                TopicAdministration.WarnPartitioning(
                    $"Queue '{name}' enables partitioning; partitioning is accepted as compatibility metadata and is not simulated.");
            }

            await WriteEntryAsync(context, store, queue);
        }
        catch (Exception ex) when (ex is XmlException or FormatException or OverflowException or
            ArgumentException or InvalidOperationException)
        {
            context.Response.StatusCode = StatusCodes.Status400BadRequest;
        }
    }

    private static async Task WriteFeedAsync(HttpContext context, QueueMetadataStore store)
    {
        IReadOnlyList<QueueMetadata> queues = store.GetAll();
        if (!int.TryParse(context.Request.Query["$skip"], NumberStyles.None, CultureInfo.InvariantCulture, out int skip))
        {
            skip = 0;
        }

        if (!int.TryParse(context.Request.Query["$top"], NumberStyles.None, CultureInfo.InvariantCulture, out int top))
        {
            top = 100;
        }

        XElement feed = AtomFeed.Create(context, "queues", queues, skip, top, queue => ToEntry(context, store, queue));
        context.Response.ContentType = "application/atom+xml;type=feed;charset=utf-8";
        await context.Response.WriteAsync(new XDocument(feed).ToString(SaveOptions.DisableFormatting),
            context.RequestAborted);
    }

    private static Task WriteEntryAsync(HttpContext context, QueueMetadataStore store, QueueMetadata queue)
    {
        context.Response.ContentType = "application/atom+xml;type=entry;charset=utf-8";
        return context.Response.WriteAsync(ToEntry(context, store, queue).ToString(SaveOptions.DisableFormatting),
            context.RequestAborted);
    }

    private static XElement ToEntry(HttpContext context, QueueMetadataStore store, QueueMetadata queue)
    {
        var now = store.Clock.GetUtcNow();
        var accessedAt = store.GetQueueLastActivity(queue.Name) ?? now;
        var description = (store.ReadCounts?.Invoke(queue.Name) ?? default)
            .Apply(ResponseDescription(queue), now, accessedAt);
        // The JS client derives the name from the Atom ID. Never reflect the request Host.
        string relativePath = AtomFeed.Segment(queue.Name);
        return AtomFeed.CreateEntry(context, queue.Name, relativePath, description, now, store.NamespaceName);
    }

    private static XElement ResponseDescription(QueueMetadata queue)
    {
        // Sparse PUTs and configured queues omit fields required by the JS deserializer.
        // Fill only missing response values; keep persisted metadata and explicit settings intact.
        var description = XElement.Parse(queue.DescriptionXml);
        var defaults = new QueueOptions();
        void Default(string name, object value)
        {
            var field = XName.Get(name, ServiceBusNamespace);
            if (description.Element(field) is null)
            {
                description.Add(new XElement(field, value));
            }
        }

        Default("LockDuration", defaults.LockDuration);
        Default("MaxSizeInMegabytes", 1024);
        Default("RequiresDuplicateDetection", false);
        Default("RequiresSession", false);
        Default("DefaultMessageTimeToLive", TimeSpan.MaxValue);
        Default("AutoDeleteOnIdle", TimeSpan.MaxValue);
        Default("DeadLetteringOnMessageExpiration", defaults.DeadLetterOnExpiration);
        Default("DuplicateDetectionHistoryTimeWindow", TimeSpan.FromMinutes(10));
        Default("MaxDeliveryCount", defaults.MaxDeliveryCount);
        Default("EnableBatchedOperations", true);
        Default("Status", "Active");
        Default("EntityAvailabilityStatus", "Available");
        Default("EnablePartitioning", false);
        Default("EnableExpress", false);
        Default("IsAnonymousAccessible", false);
        if (description.Element(XName.Get("AuthorizationRules", ServiceBusNamespace)) is null)
        {
            description.Add(new XElement(XName.Get("AuthorizationRules", ServiceBusNamespace)));
        }
        Default("SupportOrdering", true);
        Default("MaxMessageSizeInKilobytes", 256L);
        return description;
    }
}
