namespace ServiceBusLite.Explorer;

/// <summary>Deterministic bounded layout: every endpoint has one node shared by its edges.</summary>
public sealed class DependencyLayout
{
    public sealed record Node(string Name, int X, int Y);

    public sealed record Link(DependencyGraph.Edge Edge, Node From, Node To)
    {
        private double Scale =>
            Math.Max(Math.Abs(To.X - From.X) / 115.0, Math.Abs(To.Y - From.Y) / 22.0);
        public int X1 => Scale == 0 ? From.X : From.X + (int)((To.X - From.X) / Scale);
        public int Y1 => Scale == 0 ? From.Y : From.Y + (int)((To.Y - From.Y) / Scale);
        public int X2 => Scale == 0 ? To.X : To.X - (int)((To.X - From.X) / Scale);
        public int Y2 => Scale == 0 ? To.Y : To.Y - (int)((To.Y - From.Y) / Scale);
    }

    public IReadOnlyList<Node> Nodes { get; }
    public IReadOnlyList<Link> Links { get; }
    public int Height { get; }

    public DependencyLayout(
        IReadOnlyList<DependencyGraph.Edge> edges,
        IEnumerable<string>? standalone = null
    )
    {
        var names = edges
            .SelectMany(edge => new[] { edge.From, edge.To })
            .Concat(standalone ?? [])
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .ToArray();
        Nodes =
        [
            .. names.Select(
                (name, index) => new Node(name, 150 + index % 4 * 300, 55 + index / 4 * 110)
            ),
        ];
        var nodes = Nodes.ToDictionary(node => node.Name, StringComparer.OrdinalIgnoreCase);
        Links = [.. edges.Select(edge => new Link(edge, nodes[edge.From], nodes[edge.To]))];
        Height = Math.Max(110, ((names.Length + 3) / 4) * 110);
    }
}
