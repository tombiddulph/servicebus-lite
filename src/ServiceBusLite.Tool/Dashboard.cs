using System.Data;
using System.Globalization;
using System.Text;
using ServiceBusLite.Management;
using XenoAtom.Terminal;
using XenoAtom.Terminal.UI;
using XenoAtom.Terminal.UI.Controls;
using XenoAtom.Terminal.UI.DataGrid;
using XenoAtom.Terminal.UI.Hosting;
using XenoAtom.Terminal.UI.Input;

namespace ServiceBusLite.Tool;

internal sealed partial class Dashboard : ContentVisual
{
    private readonly IManagementReader _reader;
    private readonly IActivityReader _activity;
    private readonly Func<string?> _latestNotice;
    private readonly CancellationToken _cancellationToken;
    private readonly TextBlock _heading = new("ServiceBusLite — starting");
    private readonly TextBlock _status = new("Loading…");
    private readonly TextBlock _notice = new();
    private readonly TextBlock _events = new();
    private readonly TextBlock _detailView = new() { Wrap = true, MaxHeight = 6 };
    private const string EntityHelp = "q quit  Tab switch  Enter open  Esc back  n/p";
    private readonly TextBlock _footer = new(EntityHelp);
    private readonly DataGridControl _grid = new() { ReadOnly = true, IsSelectable = false, AutoFocus = true };
    private readonly List<string?> _pages = [null];
    private IReadOnlyList<EntitySummary> _entities = [];
    private string? _nextPage;
    private int Page => _pages.Count - 1;
    private EntityKind _kind = EntityKind.Queue;
    private EntityId? _parent;
    private int _generation;
    private Task? _refreshTask;
    private ActivityStatus? _lastActivity;

    internal Dashboard(IManagementReader reader, IActivityReader activity, Func<string?> latestNotice, CancellationToken cancellationToken)
    {
        _reader = reader;
        _activity = activity;
        _latestNotice = latestNotice;
        _cancellationToken = cancellationToken;
        Content = new DockLayout(
            new VStack(_heading, _status, _notice),
            _grid,
            new VStack(_detailView, _events, _footer));
        AddHandler(KeyDownEvent, OnKeyDown, handledEventsToo: true);
        _grid.VerticalAlignment = Align.Stretch;
        _grid.RemoveCommand("DataGrid.Copy");
    }

    internal static async Task RunAsync(IManagementReader reader, IActivityReader activity, Func<string?> latestNotice, CancellationToken cancellationToken)
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var dashboard = new Dashboard(reader, activity, latestNotice, stop.Token);
        await using var session = Terminal.Open();
        // The Unix input worker can save its terminal settings after the app enters raw mode.
        // Keep the original settings until both the app and the worker have stopped.
        using var mode = session.Instance.UseRawMode();
        await using var app = new TerminalApp(dashboard, session.Instance, new TerminalAppOptions { HostKind = TerminalHostKind.Fullscreen });
        await using var timer = new Timer(_ => app.Post(() => dashboard.Refresh()), null, TimeSpan.Zero, TimeSpan.FromSeconds(1));
        try
        {
            app.Run(cancellationToken);
        }
        finally
        {
            await stop.CancelAsync();
            await session.Instance.StopInputAsync(CancellationToken.None);
            if (dashboard._refreshTask is { } pending)
            {
                await pending;
            }
        }
    }

    internal Task Refresh()
    {
        if (_refreshTask != null || _cancellationToken.IsCancellationRequested || App is not { } app)
        {
            return _refreshTask ?? Task.CompletedTask;
        }

        // Capture the visible page on the UI thread. Local reads can take broker locks.
        int generation = _generation;
        var previousActivity = _lastActivity;
        var entities = new EntityQuery(_kind, _parent, Continuation: _pages[Page], Limit: 50, IncludeCounts: true);
        var messages = _inspectedEntity == null ? null
            : new MessageQuery(_inspectedEntity, _subqueue, FromSequence: _messagePages[MessagePageIndex], Limit: 50);
        var detailKey = _detailPending ? _selectedMessage : null;

        return _refreshTask = Task.Run(async () =>
        {
            Action apply;
            try
            {
                var broker = await _reader.GetBrokerAsync(_cancellationToken);
                var entityPage = messages == null ? await _reader.ListEntitiesAsync(entities, _cancellationToken) : null;
                var messagePage = messages == null ? null : await _reader.ListMessagesAsync(messages, _cancellationToken);
                var detail = detailKey == null ? null : await _reader.GetMessageAsync(detailKey, _cancellationToken);
                var activity = _activity.GetActivityStatus();
                string? recent = activity == previousActivity ? null : RecentActivity(activity);

                apply = () =>
                {
                    _heading.Text = $"ServiceBusLite {(broker.Ready ? "ready" : "not ready")} | AMQP {Number(broker.LocalAmqpPort)} | admin {Number(broker.LocalAdminPort)} | {Safe(broker.StorageMode)}";
                    _notice.Text = Safe(_latestNotice());
                    _lastActivity = activity;
                    if (recent != null)
                    {
                        _events.Text = recent;
                    }

                    if (messagePage != null)
                    {
                        ApplyMessages(messagePage);
                        if (detail != null && _selectedMessage == detail.Summary.Key)
                        {
                            _detailPending = false;
                            ShowDetail(detail);
                        }
                    }
                    else if (entityPage != null)
                    {
                        string title = _parent == null ? $"{_kind}s" : $"Subscriptions: {Safe(_parent.Name)}";
                        _status.Text = $"{title}  page {Page + 1}" + (entityPage.Items.Count == 0 ? " (empty)" : "");
                        ApplyEntities(entityPage);
                    }
                };
            }
            catch (OperationCanceledException) when (_cancellationToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                apply = () => ShowError(ex);
            }

            app.Post(() =>
            {
                _refreshTask = null;
                if (generation == _generation)
                {
                    apply();
                }
                else
                {
                    // Navigation overtook this read. Fetch the new page immediately.
                    _ = Refresh();
                }
            });
        });
    }

    private string RecentActivity(ActivityStatus status)
    {
        if (!status.Enabled)
        {
            return "Activity capture disabled";
        }
        var recent = _activity.ReadActivity(new ActivityQuery(status.BrokerInstanceId, status.Latest));
        var events = recent.Events.Take(3).Select(e => $"{Safe(e.Result)} {Safe(e.EntityPath)}");
        return recent.Events.Count == 0 ? "" : "Recent: " + string.Join(" | ", events);
    }

    private void ShowError(Exception ex)
    {
        bool missing = _inspectedEntity != null && ex is ManagementException { Error: ManagementError.NotFound or ManagementError.StaleTarget };
        if (missing)
        {
            _messages = [];
            _nextSequence = null;
            ClearGrid();
        }
        if (_detailPending || missing)
        {
            _selectedMessage = null;
            _detailPending = false;
            _detailView.Text = missing ? "Message disappeared or entity was recreated." : "Message detail unavailable.";
        }
        _status.Text = ex is ManagementException ? $"Stale data: {Safe(ex.Message)}" : "Stale data: broker read failed.";
    }

    private void ApplyEntities(EntityPage result)
    {
        EntityId? selected = _returnEntity ?? Selected(_entities)?.Id;
        _returnEntity = null;
        _entities = result.Items;
        _nextPage = result.Continuation;
        var table = CreateTable("Name", "Active", "Dead", "Locked", "Deferred", "Scheduled", "Receivers", "Note");

        foreach (var item in _entities)
        {
            var counts = item.Id.Kind == EntityKind.Topic ? null : item.Counts;
            table.Rows.Add(Short(item.Id.Name, 20), Number(counts?.Active), Number(counts?.DeadLetter),
                Number(counts?.Locked), Number(counts?.Deferred), Number(item.Counts?.Scheduled),
                Number(counts?.AttachedReceivers), counts is { Active: > 0, AttachedReceivers: 0 } ? "No receivers" : "");
        }
        ShowGrid(table, _entities, e => e.Id == selected);
    }

    private T? Selected<T>(IReadOnlyList<T> items) where T : class => items.ElementAtOrDefault(_grid.CurrentCell.Row);

    private static DataTable CreateTable(params string[] columns)
    {
        var table = new DataTable();
        foreach (string column in columns)
        {
            table.Columns.Add(column);
        }
        return table;
    }

    private void ShowGrid<T>(DataTable table, IReadOnlyList<T> items, Func<T, bool> matches)
    {
        int column = Math.Max(0, _grid.CurrentCell.Column);
        _grid.Document = new DataGridDataTableDocument(table);
        if (items.Count == 0)
        {
            return;
        }
        int index = 0;
        for (int i = 0; i < items.Count; i++)
        {
            if (matches(items[i]))
            {
                index = i;
                break;
            }
        }
        _grid.CurrentCell = new DataGridCell(index, Math.Min(column, table.Columns.Count - 1));
    }

    private static string Short(string? value, int limit)
    {
        string text = Safe(value);
        if (text.Length <= limit)
        {
            return text;
        }

        int length = limit - 1;
        if (char.IsHighSurrogate(text[length - 1]))
        {
            length--;
        }
        return text[..length] + "…";
    }

    private static string Number(int? number) => number?.ToString(CultureInfo.InvariantCulture) ?? "-";

    private void Navigate()
    {
        _returnEntity = null;
        _pages.Clear();
        _pages.Add(null);
        ChangePage();
    }

    private void ChangePage()
    {
        _generation++;
        _entities = [];
        _nextPage = null;
        _messages = [];
        _nextSequence = null;
        _selectedMessage = null;
        _detailPending = false;
        _detailView.Text = "";
        _footer.Text = _inspectedEntity == null ? EntityHelp : "q quit  Enter inspect  d DLQ  Esc back  n/p";
        ClearGrid();
        Refresh();
    }

    private void MovePage(bool forward)
    {
        if (_inspectedEntity != null)
        {
            if (forward && _nextSequence is long next)
            {
                _messagePages.Add(next);
            }
            else if (!forward && MessagePageIndex > 0)
            {
                _messagePages.RemoveAt(MessagePageIndex);
            }
            else
            {
                return;
            }
        }
        else if (forward && _nextPage != null)
        {
            _pages.Add(_nextPage);
        }
        else if (!forward && Page > 0)
        {
            _pages.RemoveAt(Page);
        }
        else
        {
            return;
        }
        ChangePage();
    }

    private void OnKeyDown(object? sender, KeyEventArgs e)
    {
        if (e.Char is 'q' or 'Q' or '\x03' || (e.Char is 'c' or 'C' && e.Modifiers.HasFlag(TerminalModifiers.Ctrl)))
        {
            App?.Stop();
        }
        else if (e.Char is 'n' or 'N' or 'p' or 'P')
        {
            MovePage(e.Char is 'n' or 'N');
        }
        else if (e.Key == TerminalKey.Tab && _inspectedEntity == null)
        {
            _parent = null;
            _kind = _kind == EntityKind.Queue ? EntityKind.Topic : EntityKind.Queue;
            Navigate();
        }
        else if (e.Key == TerminalKey.Enter && Selected(_messages) is { } message)
        {
            _selectedMessage = message.Key;
            _detailView.Text = "Loading message…";
            _detailPending = true;
            _generation++;
            Refresh();
        }
        else if (e.Key == TerminalKey.Enter && Selected(_entities) is { } entity)
        {
            if (entity.Id.Kind == EntityKind.Topic)
            {
                _parent = entity.Id;
                _kind = EntityKind.Subscription;
                Navigate();
            }
            else
            {
                _inspectedEntity = entity.Id;
                _subqueue = Subqueue.Main;
                ResetMessages();
            }
        }
        else if (e.Key == TerminalKey.Escape && _selectedMessage != null)
        {
            _selectedMessage = null;
            _detailPending = false;
            _detailView.Text = "";
            _generation++;
            Refresh();
        }
        else if (e.Key == TerminalKey.Escape && _inspectedEntity != null)
        {
            _returnEntity = _inspectedEntity;
            _inspectedEntity = null;
            ChangePage();
        }
        else if (e.Key == TerminalKey.Escape && _parent != null)
        {
            _parent = null;
            _kind = EntityKind.Topic;
            Navigate();
        }
        else if (e.Char is 'd' or 'D' && _inspectedEntity != null)
        {
            _subqueue = _subqueue == Subqueue.Main ? Subqueue.DeadLetter : Subqueue.Main;
            ResetMessages();
        }
        else
        {
            return;
        }
        e.Handled = true;
    }

    private void ClearGrid()
    {
        _grid.Document = new DataGridDataTableDocument(new DataTable());
        _status.Text = "Loading…";
    }

    private static string Safe(string? value)
    {
        if (value == null)
        {
            return "";
        }

        var result = new StringBuilder(value.Length);
        foreach (char ch in value)
        {
            if (char.GetUnicodeCategory(ch) is UnicodeCategory.Control or UnicodeCategory.Format)
            {
                result.Append(CultureInfo.InvariantCulture, $"\\u{(int)ch:x4}");
            }
            else
            {
                result.Append(ch);
            }
        }

        return result.ToString();
    }
}
