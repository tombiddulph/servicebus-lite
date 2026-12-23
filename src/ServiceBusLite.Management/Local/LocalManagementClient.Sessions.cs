namespace ServiceBusLite.Management.Local;

public sealed partial class LocalManagementClient
{
    private sealed class LocalReceiveSession(LocalManagementClient client) : IReceiveSession
    {
        private int _disposed;

        public Task<ReceiveResult> ReceiveAsync(ReceiveRequest request, CancellationToken cancellationToken)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            return client.InvokeAsync(LocalOperation.Receive,
                LocalPayload.Encode(request, LocalManagementJsonContext.Default.ReceiveRequest),
                LocalManagementJsonContext.Default.ReceiveResult, cancellationToken);
        }

        public Task<ReceiveResult> ReceiveDeferredAsync(DeferredRequest request, CancellationToken cancellationToken)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            return client.InvokeAsync(LocalOperation.ReceiveDeferred,
                LocalPayload.Encode(request, LocalManagementJsonContext.Default.DeferredRequest),
                LocalManagementJsonContext.Default.ReceiveResult, cancellationToken);
        }

        public async Task<IReadOnlyList<SettlementResult>> SettleAsync(SettlementRequest request,
            CancellationToken cancellationToken)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            var results = await client.InvokeAsync(LocalOperation.Settle,
                LocalPayload.Encode(request, LocalManagementJsonContext.Default.SettlementRequest),
                LocalManagementJsonContext.Default.LocalSettlementResults, cancellationToken).ConfigureAwait(false);
            return results.Items;
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            client.DisposeAsync().AsTask().GetAwaiter().GetResult();
        }
    }

    private sealed class LocalRemovalSession(LocalManagementClient client) : IRemovalSession
    {
        public RemovalReview Preview(RemovalSelection selection, CancellationToken cancellationToken) =>
            client.InvokeAsync(LocalOperation.PreviewRemoval,
                LocalPayload.Encode(selection, LocalManagementJsonContext.Default.RemovalSelection),
                LocalManagementJsonContext.Default.LocalRemovalReview, cancellationToken)
                .GetAwaiter().GetResult().ToContract();

        public RemovalOutcome Remove(ConfirmRemoval confirmation, CancellationToken cancellationToken) =>
            client.InvokeAsync(LocalOperation.RemoveMessages,
                LocalPayload.Encode(confirmation, LocalManagementJsonContext.Default.ConfirmRemoval),
                LocalManagementJsonContext.Default.LocalRemovalOutcome, cancellationToken)
                .GetAwaiter().GetResult().ToContract();

        public RedriveReview PreviewRedrive(RemovalSelection selection, CancellationToken cancellationToken) =>
            client.InvokeAsync(LocalOperation.PreviewRedrive,
                LocalPayload.Encode(selection, LocalManagementJsonContext.Default.RemovalSelection),
                LocalManagementJsonContext.Default.LocalRedriveReview, cancellationToken)
                .GetAwaiter().GetResult().ToContract();

        public IReadOnlyList<RedriveResult> Redrive(ConfirmRemoval confirmation, CancellationToken cancellationToken,
            Action<RedriveResult>? progress = null)
        {
            var results = client.InvokeAsync(LocalOperation.RedriveBatch,
                LocalPayload.Encode(confirmation, LocalManagementJsonContext.Default.ConfirmRemoval),
                LocalManagementJsonContext.Default.LocalRedriveResults, cancellationToken)
                .GetAwaiter().GetResult();
            var converted = results.Items.Select(item => item.ToContract()).ToArray();
            // This channel is final-only for batch redrive. Preserve callback order after completion.
            if (progress is not null)
            {
                foreach (var result in converted)
                {
                    progress(result);
                }
            }

            return converted;
        }
    }
}
