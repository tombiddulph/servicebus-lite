using System.ComponentModel;
using System.Text.Json;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;

namespace ServiceBusLite.Mcp;

[McpServerToolType]
internal sealed class NamespaceTools(ManagementConnection connection)
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private const string UnavailableMessage =
        "The local management endpoint is unavailable. Start the broker with " +
        "SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true and try again.";

    [McpServerTool(Name = "get_namespace", Title = "Get namespace",
        ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false,
        UseStructuredContent = true, OutputSchemaType = typeof(NamespaceResult))]
    [Description("Returns the local ServiceBusLite namespace readiness, version, storage mode and " +
        "negotiated local management feature names. Read-only; accepts no arguments.")]
    public async Task<CallToolResult> GetNamespaceAsync(CancellationToken cancellationToken)
    {
        try
        {
            var result = await connection.GetNamespaceAsync(cancellationToken).ConfigureAwait(false);
            var element = JsonSerializer.SerializeToElement(result, JsonOptions);
            return new CallToolResult
            {
                Content = [new TextContentBlock { Text = element.GetRawText() }],
                StructuredContent = element
            };
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return Error(SafeErrorMessage(ex));
        }
    }

    private static string SafeErrorMessage(Exception exception) => exception switch
    {
        ManagementException { Error: ManagementError.Unavailable } => UnavailableMessage,
        LocalChannelException { Error: LocalChannelError.Unavailable } => UnavailableMessage,
        LocalChannelException { Error: LocalChannelError.Unauthorized } =>
            "The local management endpoint rejected the local connection.",
        LocalChannelException { Error: LocalChannelError.VersionMismatch } =>
            "The local management endpoint uses an incompatible protocol version.",
        LocalChannelException { Error: LocalChannelError.Busy } =>
            "The local management endpoint is busy. Try again later.",
        LocalChannelException { Error: LocalChannelError.UnsupportedOperation } =>
            "The local management operation is not available on this endpoint.",
        ManagementException { Error: ManagementError.Busy } =>
            "The local management endpoint is busy. Try again later.",
        TimeoutException => "The local management request timed out.",
        NotSupportedException => "The broker does not advertise the capability required for this request.",
        IOException or ObjectDisposedException => UnavailableMessage,
        _ => "The local management request failed."
    };

    private static CallToolResult Error(string message) => new()
    {
        IsError = true,
        Content = [new TextContentBlock { Text = message }]
    };
}
