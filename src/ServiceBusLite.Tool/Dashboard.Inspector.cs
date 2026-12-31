using System.Data;
using System.Text;
using ServiceBusLite.Management;
using XenoAtom.Terminal;
using XenoAtom.Terminal.UI.Input;

namespace ServiceBusLite.Tool;

internal sealed partial class Dashboard
{
    private EntityId? _inspectedEntity;
    private Subqueue _subqueue;
    private readonly List<long> _messagePages = [0];
    private int MessagePageIndex => _messagePages.Count - 1;
    private long? _nextSequence;
    private IReadOnlyList<MessageSummary> _messages = [];
    private MessageKey? _selectedMessage;
    private bool _detailPending;

    private bool HandleInspectorKey(KeyEventArgs e)
    {
        if (_inspectedEntity == null)
        {
            if (e.Key != TerminalKey.Enter || _grid.CurrentCell.Row < 0 || _grid.CurrentCell.Row >= _entities.Count || _entities[_grid.CurrentCell.Row].Id.Kind == EntityKind.Topic)
            {
                return false;
            }
            _inspectedEntity = _entities[_grid.CurrentCell.Row].Id;
            _subqueue = Subqueue.Main;
            _footer.Text = "q quit  Enter inspect  d DLQ  Esc back  n/p";
            ResetMessages();
            e.Handled = true;
            return true;
        }
        if (e.Key == TerminalKey.Escape)
        {
            if (_selectedMessage != null)
            {
                _selectedMessage = null;
                _detailPending = false;
                _detailView.Text = "";
                _generation++;
                Refresh();
            }
            else
            {
                _inspectedEntity = null;
                _footer.Text = "q quit  Tab switch  Enter open  Esc back  n/p";
                _detailView.Text = "";
                Navigate();
            }
        }
        else if (e.Char is 'd' or 'D')
        {
            _subqueue = _subqueue == Subqueue.Main ? Subqueue.DeadLetter : Subqueue.Main;
            ResetMessages();
        }
        else if (e.Key == TerminalKey.Enter && _grid.CurrentCell.Row >= 0 && _grid.CurrentCell.Row < _messages.Count)
        {
            _selectedMessage = _messages[_grid.CurrentCell.Row].Key;
            _detailView.Text = "Loading message…";
            _detailPending = true;
            _generation++;
            Refresh();
        }
        else if (e.Char is 'n' or 'N' or 'p' or 'P')
        {
            MovePage(e.Char is 'n' or 'N');
        }
        else
        {
            return false;
        }
        e.Handled = true;
        return true;
    }

    private void ResetMessages()
    {
        _messagePages.Clear();
        _messagePages.Add(0);
        ChangePage();
    }

    private void ApplyMessages(MessagePage result)
    {
        MessageKey? selected = _grid.CurrentCell.Row >= 0 && _grid.CurrentCell.Row < _messages.Count ? _messages[_grid.CurrentCell.Row].Key : null;
        _messages = result.Items;
        if (_selectedMessage != null && !_messages.Any(m => m.Key == _selectedMessage))
        {
            _selectedMessage = null;
            _detailPending = false;
            _detailView.Text = "Message disappeared or entity was recreated.";
        }
        _nextSequence = result.NextSequence;
        _status.Text = $"{Safe(_inspectedEntity?.Name)} — {_subqueue} messages, page {MessagePageIndex + 1}" + (_messages.Count == 0 ? " (empty)" : "");
        var table = new DataTable();
        foreach (string column in new[] { "Message ID", "State", "Del", "Dead reason" })
        {
            table.Columns.Add(column);
        }
        foreach (var message in _messages)
        {
            table.Rows.Add(Short(message.MessageId, 20), message.State.ToString(), Number(message.DeliveryCount), Short(message.DeadLetterReason, 32));
        }
        _grid.Document = new XenoAtom.Terminal.UI.DataGrid.DataGridDataTableDocument(table);
        int index = selected is null ? 0 : FindIndex(_messages, m => m.Key == selected);
        if (_messages.Count > 0)
        {
            _grid.CurrentCell = new XenoAtom.Terminal.UI.Controls.DataGridCell(Math.Max(0, index), 0);
        }
    }

    private void ShowDetail(MessageDetail? detail)
    {
        if (detail == null)
        {
            return;
        }
        var body = detail.Body.Span;
        string preview;
        if (detail.BodyKind is not ("data" or "value:string"))
        {
            preview = $"{body.Length} bytes ({Safe(detail.BodyKind)})";
        }
        else
        {
            try
            {
                var prefix = body[..Math.Min(body.Length, 4096)];
                var decoder = new UTF8Encoding(false, true).GetDecoder();
                char[] chars = new char[4096];
                decoder.Convert(prefix, chars, body.Length <= 4096, out _, out int written, out _);
                string text = new(chars, 0, written);
                preview = text.Any(c => char.IsControl(c) && c is not ('\r' or '\n' or '\t'))
                    ? $"{body.Length} bytes ({Safe(detail.BodyKind)})"
                    : Safe(text) + (body.Length > 4096 ? "…" : "");
            }
            catch (DecoderFallbackException)
            {
                preview = $"{body.Length} bytes ({Safe(detail.BodyKind)})";
            }
        }
        _detailView.Text = $"Message {Safe(detail.Summary.MessageId)} (sequence {detail.Summary.Key.SequenceNumber}) — body: {preview}";
    }
}
