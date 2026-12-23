using System.Xml.Linq;
using ServiceBusLite.Native.Administration;

namespace ServiceBusLite.Native.Tests;

internal static class AdministrationTestSupport
{
    internal static readonly XNamespace Atom = "http://www.w3.org/2005/Atom";
    internal static readonly XNamespace ServiceBus = "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";
    internal static readonly XNamespace Xsi = "http://www.w3.org/2001/XMLSchema-instance";

    internal static HttpClient Client(NativeAdministrationServer server)
    {
        return new HttpClient { BaseAddress = server.Endpoint };
    }

    internal static string QueueEntry(string? maxDeliveryCount = null)
    {
        XElement description = new(ServiceBus + "QueueDescription");
        if (maxDeliveryCount is not null)
        {
            description.Add(new XElement(ServiceBus + "MaxDeliveryCount", maxDeliveryCount));
        }

        return new XDocument(Entry(description)).ToString(SaveOptions.DisableFormatting);
    }

    internal static string TopicEntry(string? defaultMessageTimeToLive = null)
    {
        XElement description = new(ServiceBus + "TopicDescription");
        if (defaultMessageTimeToLive is not null)
        {
            description.Add(new XElement(ServiceBus + "DefaultMessageTimeToLive", defaultMessageTimeToLive));
        }

        return new XDocument(Entry(description)).ToString(SaveOptions.DisableFormatting);
    }

    internal static string SubscriptionEntry()
    {
        XElement description = new(ServiceBus + "SubscriptionDescription",
            new XElement(ServiceBus + "Status", "Active"));
        return new XDocument(Entry(description)).ToString(SaveOptions.DisableFormatting);
    }

    internal static string RuleEntry(string name, string expression = "1=1")
    {
        XElement description = new(ServiceBus + "RuleDescription",
            new XElement(ServiceBus + "Name", name),
            new XElement(ServiceBus + "Filter",
                new XAttribute(Xsi + "type", "SqlFilter"),
                new XElement(ServiceBus + "SqlExpression", expression)));
        return new XDocument(Entry(description)).ToString(SaveOptions.DisableFormatting);
    }

    internal static XElement Entry(XElement description) =>
        new(Atom + "entry",
            new XElement(Atom + "content",
                new XAttribute("type", "application/xml"),
                description));

    internal static async Task<HttpResponseMessage> PutAtomAsync(
        HttpClient client,
        string path,
        string xml,
        bool ifMatch = false,
        CancellationToken cancellationToken = default)
    {
        using var request = new HttpRequestMessage(HttpMethod.Put, path)
        {
            Content = new StringContent(xml)
        };
        if (ifMatch)
        {
            request.Headers.TryAddWithoutValidation("If-Match", "*");
        }

        return await client.SendAsync(request, cancellationToken);
    }
}
