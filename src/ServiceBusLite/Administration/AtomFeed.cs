using System.Xml.Linq;
using Microsoft.AspNetCore.Http;

namespace ServiceBusLite.Administration;

internal static class AtomFeed
{
    private static readonly XNamespace Atom = "http://www.w3.org/2005/Atom";

    public static XElement Create<T>(HttpContext context, string collection, IReadOnlyList<T> items,
        int skip, int top, Func<T, XElement> entry)
    {
        var endpoint = $"{context.Request.Scheme}://127.0.0.1:{context.Connection.LocalPort}/$Resources/{collection}";
        XElement Link(string relation, int offset) => new(Atom + "link",
            new XAttribute("rel", relation),
            new XAttribute("href", FormattableString.Invariant($"{endpoint}?$skip={offset}&$top={top}")));

        // The .NET SDK treats a self-closing feed as a missing entity, including the
        // final request after a full page. JS follows the next link for additional pages.
        return new XElement(Atom + "feed",
            new XElement(Atom + "title", collection),
            new XElement(Atom + "id", endpoint),
            Link("self", skip),
            top > 0 && top < items.Count - skip ? Link("next", skip + top) : null,
            items.Skip(skip).Take(top).Select(entry));
    }
}
