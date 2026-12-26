using System.Runtime.CompilerServices;
using ServiceBusLite.Management;

[assembly: InternalsVisibleTo("ServiceBusLite.UI.Tests")]
[assembly: InternalsVisibleTo("ServiceBusLite.Explorer.Host.Tests")]

namespace ServiceBusLite.Explorer;

internal sealed record MessageBatch(int Confirmed, SendResult? Last, string? Error = null,
    bool Unknown = false, bool Stopped = false)
{
    public int Failed => Error is not null && !Unknown ? 1 : 0;

    public static async Task<MessageBatch> SendAsync(IMessageSender sender, MessageDraft draft, SendRequest first,
        TimeProvider clock, Action<int> progress, CancellationToken stop, CancellationToken lifetime)
    {
        var interval = TimeSpan.FromMilliseconds(Math.Ceiling(1000d / draft.Rate!.Value));
        var confirmed = 0;
        SendResult? last = null;
        while (confirmed < draft.Count)
        {
            if (stop.IsCancellationRequested)
            {
                break;
            }

            if (confirmed > 0)
            {
                try { await Task.Delay(interval, clock, stop); }
                catch (OperationCanceledException) when (stop.IsCancellationRequested) { break; }
            }
            SendRequest request;
            try
            {
                request = confirmed == 0 ? first : draft.Prepare(first.Destination, clock.GetUtcNow(), confirmed + 1);
            }
            catch (FormatException ex) { return new(confirmed, last, ex.Message); }

            if (stop.IsCancellationRequested)
            {
                break;
            }

            try
            {
                // Stop only prevents new sends. Wait for any outstanding acknowledgement.
                last = await sender.SendAsync(request, lifetime);
            }
            catch (ManagementException ex) when (ex.Error != ManagementError.Uncertain)
            {
                return new(confirmed, last, ex.Error switch
                {
                    ManagementError.InvalidRequest => ex.Message,
                    ManagementError.NotFound or ManagementError.StaleTarget => "Destination changed. Select it again.",
                    _ => "The broker could not accept the message. Check the destination and broker status."
                });
            }
            catch (Exception ex) when (ex is ManagementException or IOException or OperationCanceledException or TimeoutException)
            {
                return new(confirmed, last, $"Outcome uncertain for ID {request.MessageId}. Check the destination before sending again.",
                    Unknown: true);
            }
            progress(++confirmed);
        }
        return new(confirmed, last, Stopped: confirmed < draft.Count);
    }
}
