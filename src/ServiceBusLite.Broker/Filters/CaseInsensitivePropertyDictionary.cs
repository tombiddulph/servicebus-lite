using System.Collections;

namespace ServiceBusLite.Broker.Filters;

/// <summary>
/// Property dictionary that preserves original key casing and exact (Ordinal)
/// <see cref="IReadOnlyDictionary{TKey, TValue}"/> semantics for <c>CorrelationFilter</c>
/// while providing O(1) zero-allocation case-insensitive lookup for SQL filters and actions.
/// </summary>
internal sealed class CaseInsensitivePropertyDictionary : IReadOnlyDictionary<string, object?>
{
    internal static readonly CaseInsensitivePropertyDictionary Empty = [];

    private readonly struct Entry(string key, object? value)
    {
        public readonly string Key = key;
        public readonly object? Value = value;
    }

    private readonly Dictionary<string, Entry> _ignoreCase;
    private Dictionary<string, object?>? _exactFallback;

    public CaseInsensitivePropertyDictionary(int capacity = 0)
    {
        _ignoreCase = new Dictionary<string, Entry>(capacity, StringComparer.OrdinalIgnoreCase);
    }

    internal bool HasCaseCollision => _exactFallback is not null;

    public int Count => _exactFallback?.Count ?? _ignoreCase.Count;

    public void Add(string key, object? value)
    {
        if (_exactFallback is not null)
        {
            _exactFallback.Add(key, value);
            _ignoreCase.TryAdd(key, new Entry(key, value));
            return;
        }

        if (_ignoreCase.TryAdd(key, new Entry(key, value)))
        {
            return;
        }

        var existing = _ignoreCase[key];
        if (string.Equals(existing.Key, key, StringComparison.Ordinal))
        {
            throw new ArgumentException($"An item with the same key has already been added. Key: {key}", nameof(key));
        }

        var exact = new Dictionary<string, object?>(_ignoreCase.Count + 1, StringComparer.Ordinal);
        foreach (Entry entry in _ignoreCase.Values)
        {
            exact.Add(entry.Key, entry.Value);
        }

        exact.Add(key, value);
        _exactFallback = exact;
    }

    public void Set(string key, object? value)
    {
        if (_exactFallback is not null)
        {
            _exactFallback[key] = value;
            if (!_ignoreCase.TryGetValue(key, out Entry fallbackEntry) ||
                string.Equals(fallbackEntry.Key, key, StringComparison.Ordinal))
            {
                _ignoreCase[key] = new Entry(key, value);
            }

            return;
        }

        if (_ignoreCase.TryGetValue(key, out Entry existing))
        {
            if (string.Equals(existing.Key, key, StringComparison.Ordinal))
            {
                _ignoreCase[key] = new Entry(key, value);
                return;
            }

            var exact = new Dictionary<string, object?>(_ignoreCase.Count + 1, StringComparer.Ordinal);
            foreach (Entry entry in _ignoreCase.Values)
            {
                exact.Add(entry.Key, entry.Value);
            }

            exact[key] = value;
            _exactFallback = exact;
            return;
        }

        _ignoreCase[key] = new Entry(key, value);
    }

    /// <summary>
    /// Exact (case-sensitive Ordinal) lookup for <c>CorrelationFilter</c> and <see cref="IReadOnlyDictionary{TKey, TValue}"/>.
    /// </summary>
    public bool TryGetValue(string key, out object? value)
    {
        if (_exactFallback is not null)
        {
            return _exactFallback.TryGetValue(key, out value);
        }

        if (_ignoreCase.TryGetValue(key, out Entry entry) &&
            string.Equals(entry.Key, key, StringComparison.Ordinal))
        {
            value = entry.Value;
            return true;
        }

        value = null;
        return false;
    }

    /// <summary>
    /// O(1) zero-allocation case-insensitive lookup matching SQL property lookup semantics
    /// (exact key match wins if case-colliding keys exist; otherwise first inserted match).
    /// </summary>
    internal bool TryGetValueIgnoreCase(string key, out object? value)
    {
        if (_exactFallback is not null && _exactFallback.TryGetValue(key, out value))
        {
            return true;
        }

        if (_ignoreCase.TryGetValue(key, out Entry entry))
        {
            value = entry.Value;
            return true;
        }

        value = null;
        return false;
    }

    internal Dictionary<string, object?> CloneToDictionary(bool cloneBytes = true)
    {
        if (Count == 0)
        {
            return [with(StringComparer.Ordinal)];
        }

        if (_exactFallback is not null)
        {
            var copy = new Dictionary<string, object?>(_exactFallback.Count, StringComparer.Ordinal);
            foreach (KeyValuePair<string, object?> pair in _exactFallback)
            {
                copy.Add(pair.Key, cloneBytes && pair.Value is byte[] bytes ? bytes.ToArray() : pair.Value);
            }

            return copy;
        }

        var result = new Dictionary<string, object?>(_ignoreCase.Count, StringComparer.Ordinal);
        foreach (Entry entry in _ignoreCase.Values)
        {
            result.Add(entry.Key, cloneBytes && entry.Value is byte[] bytes ? bytes.ToArray() : entry.Value);
        }

        return result;
    }

    public bool ContainsKey(string key) => TryGetValue(key, out _);

    public object? this[string key] =>
        TryGetValue(key, out object? value)
            ? value
            : throw new KeyNotFoundException($"The given key '{key}' was not present in the dictionary.");

    public IEnumerable<string> Keys
    {
        get
        {
            if (_exactFallback is not null)
            {
                return _exactFallback.Keys;
            }

            return EnumerateKeys();
        }
    }

    public IEnumerable<object?> Values
    {
        get
        {
            if (_exactFallback is not null)
            {
                return _exactFallback.Values;
            }

            return EnumerateValues();
        }
    }

    private IEnumerable<string> EnumerateKeys()
    {
        foreach (Entry entry in _ignoreCase.Values)
        {
            yield return entry.Key;
        }
    }

    private IEnumerable<object?> EnumerateValues()
    {
        foreach (Entry entry in _ignoreCase.Values)
        {
            yield return entry.Value;
        }
    }

    public IEnumerator<KeyValuePair<string, object?>> GetEnumerator()
    {
        if (_exactFallback is not null)
        {
            return _exactFallback.GetEnumerator();
        }

        return EnumerateEntries();
    }

    private IEnumerator<KeyValuePair<string, object?>> EnumerateEntries()
    {
        foreach (Entry entry in _ignoreCase.Values)
        {
            yield return new KeyValuePair<string, object?>(entry.Key, entry.Value);
        }
    }

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
}
