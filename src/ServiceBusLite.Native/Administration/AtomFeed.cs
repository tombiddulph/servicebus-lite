using System.Xml;
using System.Xml.Linq;

namespace ServiceBusLite.Administration;

internal static class AtomFeed
{
    internal static readonly XNamespace Atom = "http://www.w3.org/2005/Atom";

    internal static string SafeBaseUri(HttpContext context) =>
        $"{context.Request.Scheme}://127.0.0.1:{context.Connection.LocalPort}";

    internal static string SafeUrl(HttpContext context, string relativePath) =>
        $"{SafeBaseUri(context)}/{relativePath}";

    internal static string Segment(string value) =>
        Uri.EscapeDataString(value).Replace("%24", "$", StringComparison.OrdinalIgnoreCase);

    internal static string Timestamp(DateTimeOffset value) =>
        XmlConvert.ToString(value.UtcDateTime, XmlDateTimeSerializationMode.Utc);

    internal static XElement CreateEntry(
        HttpContext context,
        string title,
        string relativePath,
        XElement description,
        DateTimeOffset timestamp,
        string authorName)
    {
        string url = SafeUrl(context, relativePath);
        return new XElement(Atom + "entry",
            new XElement(Atom + "id", url),
            new XElement(Atom + "title", title),
            new XElement(Atom + "published", Timestamp(timestamp)),
            new XElement(Atom + "updated", Timestamp(timestamp)),
            new XElement(Atom + "author", new XElement(Atom + "name", authorName)),
            new XElement(Atom + "link",
                new XAttribute("rel", "self"),
                new XAttribute("href", url)),
            new XElement(Atom + "content",
                new XAttribute("type", "application/xml"),
                description));
    }

    public static XElement Create<T>(HttpContext context, string collection, IReadOnlyList<T> items,
        int skip, int top, Func<T, XElement> entry, string? endpointPath = null)
    {
        var endpoint = SafeUrl(context, endpointPath ?? $"$Resources/{collection}");
        XElement Link(string relation, int offset) => new(Atom + "link",
            new XAttribute("rel", relation),
            new XAttribute("href", FormattableString.Invariant($"{endpoint}?$skip={offset}&$top={top}")));

        // The .NET SDK treats a self-closing feed as a missing entity, including the
        // final request after a full page. JS follows the next link for additional pages.
        return new XElement(Atom + "feed",
            new XElement(Atom + "title", collection),
            new XElement(Atom + "id", endpoint),
            new XElement(Atom + "updated", Timestamp(DateTimeOffset.UtcNow)),
            Link("self", skip),
            top > 0 && top < items.Count - skip ? Link("next", skip + top) : null,
            items.Skip(skip).Take(top).Select(entry));
    }
}
