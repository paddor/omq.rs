namespace Omq;

/// The order of asynchronous sends that wait for room in a full socket.
///
/// Messages with the same destination keep the order of the calls. One peer
/// that is full must not hold up the messages for the others.
internal sealed class SendOrder(SocketType type)
{
    private readonly Dictionary<Destination, Task> last = [];
    private volatile int count;

    internal readonly record struct Destination(uint RoutingId, string? Identity);

    private Destination Of(uint routingId, ReadOnlySpan<byte> first) =>
        type is SocketType.Router or SocketType.Stream
            ? new(0, Convert.ToBase64String(first))
            : new(routingId, null);

    /// Whether an earlier message for the same destination still waits.
    internal bool Waits(uint routingId, ReadOnlySpan<byte> first) => count != 0 && WaitsFor(routingId, first);
    private bool WaitsFor(uint routingId, ReadOnlySpan<byte> first)
    {
        lock (last) return last.ContainsKey(Of(routingId, first));
    }
    internal bool Waits(Message message) => Waits(message.RoutingId, First(message));
    private static ReadOnlySpan<byte> First(Message message) => message.PartCount == 0 ? [] : message.Parts[0];

    /// Queues up behind the waiting sends for the same destination.
    internal Turn Enter(Message message)
    {
        Destination destination = Of(message.RoutingId, First(message));
        var ended = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        lock (last)
        {
            last.TryGetValue(destination, out Task? before);
            last[destination] = ended.Task;
            count = last.Count;
            return new Turn(this, destination, before ?? Task.CompletedTask, ended);
        }
    }

    private void Leave(Destination destination, TaskCompletionSource ended)
    {
        lock (last)
        {
            if (last.TryGetValue(destination, out Task? waiting) && waiting == ended.Task) last.Remove(destination);
            count = last.Count;
        }
        ended.SetResult();
    }

    /// The turn of one send. Disposing it lets the next one go.
    internal readonly struct Turn(SendOrder order, Destination destination, Task before, TaskCompletionSource ended) : IDisposable
    {
        internal Task Before => before;

        public void Dispose()
        {
            // A send that is canceled in the queue does not let the next one
            // overtake those before it.
            if (before.IsCompleted) order.Leave(destination, ended);
            else before.ContinueWith(static (_, state) =>
            {
                var turn = (Turn)state!;
                turn.Dispose();
            }, this, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        }
    }
}
