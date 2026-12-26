namespace Omq;

/// Events that a poller can report.
[Flags]
public enum PollEvents { None = 0, Readable = 1, Writable = 2, Error = 4 }
/// A socket and the events currently ready on it.
public readonly record struct PollResult(Socket Socket, PollEvents Events);

/// Thread-safe collection of sockets polled through the native OMQ poller.
public sealed class Poller : IDisposable
{
    private readonly object gate = new();
    private readonly List<(Socket Socket, PollEvents Events)> entries = [];
    /// Gets a snapshot of registered sockets.
    public IReadOnlyList<Socket> Sockets { get { lock (gate) return entries.Select(x => x.Socket).ToArray(); } }
    /// Registers a socket and its interest mask.
    public void Add(Socket socket, PollEvents events = PollEvents.Readable) { lock (gate) entries.Add((socket, events)); }
    /// Removes all registrations for a socket.
    public bool Remove(Socket socket) { lock (gate) return entries.RemoveAll(x => ReferenceEquals(x.Socket, socket)) != 0; }

    /// Waits indefinitely for an event.
    public IReadOnlyList<PollResult> Wait() => Wait(Timeout.InfiniteTimeSpan);

    /// Waits up to <paramref name="timeout"/> and returns ready sockets.
    public IReadOnlyList<PollResult> Wait(TimeSpan timeout)
    {
        (Socket Socket, PollEvents Events)[] snapshot;
        lock (gate) snapshot = entries.ToArray();
        if (snapshot.Length == 0)
        {
            if (timeout > TimeSpan.Zero) Thread.Sleep(timeout);
            return [];
        }
        using var leases = new Socket.NativeLeaseSet(snapshot.Select(x => x.Socket));
        var items = new Native.PollItem[snapshot.Length];
        for (int i = 0; i < items.Length; i++)
            items[i] = new Native.PollItem { Socket = leases[snapshot[i].Socket], FileDescriptor = -1, Events = (short)snapshot[i].Events };
        int milliseconds = checked((int)Math.Clamp(timeout.TotalMilliseconds, -1, int.MaxValue));
        long start = Environment.TickCount64;
        int result;
        unsafe
        {
            fixed (Native.PollItem* p = items)
            {
                int left = milliseconds;
                while (Errors.Interrupted(result = Native.zmq_poll((IntPtr)p, items.Length, left)))
                {
                    if (milliseconds > 0) left = (int)Math.Max(0, milliseconds - (Environment.TickCount64 - start));
                }
            }
        }
        Errors.Check("poll", result);
        var ready = new List<PollResult>();
        for (int i = 0; i < items.Length; i++)
        {
            PollEvents actual = (PollEvents)items[i].Revents & (PollEvents.Readable | PollEvents.Writable | PollEvents.Error);
            if (actual != PollEvents.None) ready.Add(new PollResult(snapshot[i].Socket, actual));
        }
        return ready;
    }

    /// Waits asynchronously and observes cancellation between native poll slices.
    public Task<IReadOnlyList<PollResult>> WaitAsync(TimeSpan timeout, CancellationToken cancellationToken = default) =>
        Task.Run(() => WaitCancellable(timeout, cancellationToken), cancellationToken);

    private IReadOnlyList<PollResult> WaitCancellable(TimeSpan timeout, CancellationToken token)
    {
        DateTime deadline = timeout == Timeout.InfiniteTimeSpan ? DateTime.MaxValue : DateTime.UtcNow + timeout;
        while (true)
        {
            token.ThrowIfCancellationRequested();
            TimeSpan slice = deadline == DateTime.MaxValue ? TimeSpan.FromMilliseconds(100) : deadline - DateTime.UtcNow;
            if (slice <= TimeSpan.Zero) return [];
            var ready = Wait(slice > TimeSpan.FromMilliseconds(100) ? TimeSpan.FromMilliseconds(100) : slice);
            if (ready.Count != 0 || DateTime.UtcNow >= deadline) return ready;
        }
    }

    /// Removes all registrations.
    public void Dispose() { lock (gate) entries.Clear(); }
}
