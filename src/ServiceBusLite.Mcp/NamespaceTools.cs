using System.ComponentModel;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;

namespace ServiceBusLite.Mcp;

[McpServerToolType]
internal sealed class NamespaceTools(ManagementConnection connection)
{
    [McpServerTool(Name = "get_namespace", Title = "Get namespace",
        ReadOnly = true, Destructive = false, Idempotent = true, OpenWorld = false,
        UseStructuredContent = true, OutputSchemaType = typeof(NamespaceResult))]
    [Description("Returns the local ServiceBusLite namespace readiness, version, storage mode, " +
        "clock mode, current broker UTC time and negotiated local management feature names. " +
        "Read-only; accepts no arguments.")]
    public async Task<CallToolResult> GetNamespaceAsync(CancellationToken cancellationToken)
    {
        try
        {
            var result = await connection.GetNamespaceAsync(cancellationToken).ConfigureAwait(false);
            return DiagnosticTools.SuccessResult(result);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return DiagnosticTools.ErrorResult(ex);
        }
    }
}
