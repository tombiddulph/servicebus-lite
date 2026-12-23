using Amqp.Framing;
using Amqp.Listener;
using Amqp.Types;

namespace ServiceBusLite;
internal static class ManagementResponse
{
    internal static void Complete(RequestContext requestContext, Map body, ApplicationProperties properties)
    {
        var request = requestContext.Message;
        var response = new Amqp.Message(body)
        {
            Properties = new Properties(),
            ApplicationProperties = properties,
        };
        // AMQPNetLite's RequestContext.Complete reads Properties.MessageId as a string and
        // corrupts unsigned IDs used by the Java management channel. Preserve the actual
        // AMQP message-id type and complete the request without that string cast.
        if (request.Properties?.GetMessageId() is { } messageId)
        {
            response.Properties.SetCorrelationId(messageId);
        }

        try
        {
            requestContext.ResponseLink.SendMessage(response);
        }
        finally
        {
            request.Dispose();
        }
    }
}
