using System.Globalization;
using System.Text;
using Microsoft.AspNetCore.Components;
using Microsoft.JSInterop;
using ServiceBusLite.Management;

namespace ServiceBusLite.Explorer;

public partial class ReceivePanel
{
    [Parameter, EditorRequired] public required EntityId Entity { get; set; }
    [Parameter] public EventCallback Changed { get; set; }

    private ElementReference panel, cancelButton, receiveButton;
    private bool focusConfirmation;
    private IReceiveSession? session;
    private CancellationTokenSource? pending;
    private bool open, watching, busy, deferred, confirming, autoRenew;
    private DateTimeOffset renewLimit;
    private Subqueue subqueue;
    private DeliveryMode mode;
    private int maximum = 1, wait;
    private string sequences = "", reason = "", description = "";
    private string? status, error, body, encoding;
    private Row[] rows = [];
    private Row? viewing;
    private bool HasLocks => rows.Any(r => r.Active);

    protected override void OnInitialized() =>
        session = ExplorerServices.Require<IManagementReceiver>(Services, Reader).CreateSession();

    private void SetConfirmation(bool value)
    {
        confirming = value;
        focusConfirmation = true;
    }

    protected override async Task OnAfterRenderAsync(bool firstRender)
    {
        if (!focusConfirmation)
        {
            return;
        }

        focusConfirmation = false;
        try { await (confirming ? cancelButton : receiveButton).FocusAsync(); }
        catch (JSDisconnectedException) { }
    }

    public void Dispose()
    {
        pending?.Cancel();
        pending = null;
        session?.Dispose();
        session = null;
        GC.SuppressFinalize(this);
    }

    private async Task ToggleAsync()
    {
        if (busy)
        {
            return;
        }

        if (!watching)
        {
            busy = true;
            try
            {
                await using var module = await JS.InvokeAsync<IJSObjectReference>("import",
                    "./" + Assets["_content/ServiceBusLite.Explorer/receive.js"]);
                await module.InvokeVoidAsync("watch", panel);
                watching = true;
                error = null;
            }
            catch (Exception ex) when (ex is JSException or JSDisconnectedException or OperationCanceledException)
            {
                error = "Unable to monitor locks. Reload the page to reconnect.";
                return;
            }
            finally { busy = false; }
        }
        open = !open;
        confirming = autoRenew = false;
        Expire();
    }

    private void Reconnected()
    {
        pending?.Cancel();
        confirming = autoRenew = false;
        Expire();
        status = "Reconnected. Auto-renew is off. Review each delivery and Peek before retrying an interrupted request.";
    }

    private async Task ReceiveAsync(bool confirmed)
    {
        if (busy || HasLocks || session is null || confirmed != confirming)
        {
            return;
        }

        error = status = null;
        var numbers = new List<long>();
        if (deferred)
        {
            foreach (var part in sequences.Split(','))
            {
                if (!long.TryParse(part.Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out var n)
                    || n <= 0 || numbers.Count == 100 || numbers.Contains(n))
                {
                    error = "Enter 1–100 distinct positive sequence numbers, separated by commas.";
                    return;
                }
                numbers.Add(n);
            }
        }
        else if (maximum is < 1 or > 100 || wait is < 0 or > 30)
        {
            error = "Receive 1–100 messages with a wait of 0–30 seconds.";
            return;
        }
        if (mode == DeliveryMode.ReceiveAndDelete && !confirmed)
        {
            SetConfirmation(true);
            return;
        }
        confirming = autoRenew = false;
        busy = true;
        status = "Waiting for messages…";
        using var request = new CancellationTokenSource();
        pending = request;
        request.CancelAfter(TimeSpan.FromSeconds(3));
        try
        {
            var result = deferred
                ? await session.ReceiveDeferredAsync(new(Entity, numbers, subqueue, mode, confirmed), request.Token)
                : await session.ReceiveAsync(new(Entity, subqueue, maximum, wait, mode, confirmed), request.Token);
            if (session is null)
            {
                return;
            }

            rows = [.. result.Items.Select(item => new Row(item))];
            renewLimit = DateTimeOffset.UtcNow.AddMinutes(5);
            viewing = null;
            body = null;
            reason = description = "";
            status = result.TimedOut ? "Receive timed out. No messages received." : $"Received {rows.Length}.";
            if (result.Error is { } failure)
            {
                error = Failure(failure);
            }

            if (rows.Length > 0)
            {
                await Changed.InvokeAsync();
            }
        }
        catch (OperationCanceledException) when (request.IsCancellationRequested)
        {
            if (pending == request)
            {
                status = "Receive interrupted. Check Peek before retrying; pending locks will expire.";
            }
        }
        catch (ManagementException ex)
        {
            if (pending == request)
            {
                status = null;
                error = Failure(ex.Error);
            }
        }
        finally
        {
            if (pending == request)
            {
                pending = null;
                busy = false;
            }
        }
    }

    private static string Failure(ManagementError error) => error switch
    {
        ManagementError.StaleTarget => "Entity removed or recreated. Refresh the list and choose the entity again.",
        ManagementError.NotFound => "Deferred batch unavailable. Check every sequence in Peek.",
        ManagementError.Uncertain => "Outcome unknown. Check Peek before retrying; pending locks will expire.",
        _ => $"Request failed: {error}. Check the inputs and broker before retrying."
    };

    private void SelectAll(ChangeEventArgs e)
    {
        foreach (var row in rows)
        {
            row.Selected = row.Active && e.Value is true;
        }
    }

    private void ToggleRenew(ChangeEventArgs e) =>
        autoRenew = e.Value is true && DateTimeOffset.UtcNow < renewLimit && HasLocks;

    private bool Expire()
    {
        var now = DateTimeOffset.UtcNow;
        var expired = false;
        foreach (var row in rows)
        {
            if (row.Until > now || !row.Active)
            {
                continue;
            }

            row.Finish("Expired");
            expired = true;
        }
        if (!HasLocks || now >= renewLimit)
        {
            autoRenew = false;
        }

        return expired;
    }

    private async Task TickAsync()
    {
        pending?.CancelAfter(TimeSpan.FromSeconds(3));
        if (busy || !open)
        {
            return;
        }

        var expired = Expire();
        if (autoRenew)
        {
            await SettleAsync(SettlementAction.Renew, automatic: true);
        }

        if (expired && session is not null)
        {
            await Changed.InvokeAsync();
        }
    }

    private async Task SettleAsync(SettlementAction action, bool automatic = false)
    {
        if (busy || session is null)
        {
            return;
        }

        Expire();
        if (automatic && !autoRenew)
        {
            return;
        }

        var now = DateTimeOffset.UtcNow;
        var batch = rows.Where(r => r.Active && (automatic ? r.RenewAt <= now : r.Selected)).ToArray();
        if (batch.Length == 0)
        {
            return;
        }

        var deadLetter = action == SettlementAction.DeadLetter;
        var source = batch[0].Delivery.Message.Summary.Key.Subqueue;
        if (deadLetter && (source != Subqueue.Main || string.IsNullOrWhiteSpace(reason)))
        {
            return;
        }

        busy = true;
        error = null;
        try
        {
            var handles = batch.Select(r => r.Delivery.Handle!.Value).ToArray();
            var results = await session.SettleAsync(new(Entity, handles, action, source,
                deadLetter ? reason : null, deadLetter ? description : null), default);
            if (session is null)
            {
                return;
            }

            foreach (var (row, result) in batch.Zip(results))
            {
                row.Apply(action, result);
            }

            var succeeded = results.Count(r => r.Outcome == SettlementOutcome.Succeeded);
            if (!automatic || succeeded != batch.Length)
            {
                status = $"{action}: {succeeded} of {batch.Length} succeeded.";
            }

            if (succeeded != batch.Length)
            {
                autoRenew = false;
                error = "Check individual outcomes. Auto-renew is off. Use Peek before retrying an uncertain result.";
            }
            if (!HasLocks)
            {
                autoRenew = false;
            }

            if (!automatic)
            {
                await Changed.InvokeAsync();
            }
        }
        catch (ManagementException ex)
        {
            autoRenew = false;
            error = Failure(ex.Error);
        }
        finally { busy = false; }
    }

    private void ShowBody(Row row)
    {
        viewing = viewing == row ? null : row;
        body = null;
        if (viewing is null)
        {
            return;
        }

        var message = row.Delivery.Message;
        if (message.BodyKind is "data" or "value:string")
        {
            try
            {
                body = new UTF8Encoding(false, true).GetString(message.Body.Span);
                encoding = "UTF-8";
                if (!body.Any(c => char.IsControl(c) && c is not ('\r' or '\n' or '\t')))
                {
                    return;
                }
            }
            catch (DecoderFallbackException) { }
        }
        encoding = "Base64";
        body = Convert.ToBase64String(message.Body.Span);
    }

    private sealed class Row(Delivery delivery)
    {
        public Delivery Delivery => delivery;
        public bool Selected { get; set; }
        public DateTimeOffset? Until { get; private set; } = delivery.Message.Summary.LockedUntil;
        public DateTimeOffset? RenewAt { get; private set; } = Midpoint(delivery.Message.Summary.LockedUntil);
        public string State { get; private set; } = delivery.Handle.HasValue ? "Locked" : "Deleted";
        public bool Active { get; private set; } = delivery.Handle.HasValue && delivery.Message.Summary.LockedUntil.HasValue;

        private static DateTimeOffset? Midpoint(DateTimeOffset? until) =>
            until - (until - DateTimeOffset.UtcNow) / 2;

        public void Finish(string state)
        {
            State = state;
            Selected = Active = false;
        }

        public void Apply(SettlementAction action, SettlementResult result)
        {
            if (result.Outcome is SettlementOutcome.Busy or SettlementOutcome.Unavailable)
            {
                State = $"Locked · {action}: {result.Outcome}";
            }
            else if (result.Outcome != SettlementOutcome.Succeeded)
            {
                Finish($"{action}: {result.Outcome}");
            }
            else if (action == SettlementAction.Renew)
            {
                State = "Renewed";
                Until = result.LockedUntil;
                RenewAt = Midpoint(Until);
            }
            else
            {
                Finish(action switch
            {
                SettlementAction.Complete => "Completed",
                SettlementAction.Abandon => "Abandoned",
                SettlementAction.Defer => "Deferred",
                _ => "Dead-lettered"
            });
            }
        }
    }
}
