namespace Omq;

using System.Buffers.Binary;
using System.Runtime.InteropServices;

/// Cancellation-aware asynchronous socket operations.
public static class SocketAsyncExtensions
{
    /// Sends one frame, waiting for queue space when the socket HWM is full.
    /// Messages are sent in the order of the calls, also when the tasks are not
    /// awaited in between.
    public static Task SendAsync(this Socket socket, ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        // A muted socket parks in the native async send, which completes once
        // this message is accepted.
        return !socket.SendOrder.Waits(0, data.Span) && socket.TrySend(data.Span)
            ? Task.CompletedTask
            : socket.SendAsync(new Message([data]), cancellationToken);
    }

    /// Sends all frames in a message and completes when the native async send
    /// finishes. Throws <see cref="OperationCanceledException"/> only when the
    /// message was not sent. Messages are sent in the order of the calls, also
    /// when the tasks are not awaited in between.
    public static async Task SendAsync(this Socket socket, Message message, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        bool endsMessage = socket.MessageBegun;
        if (!socket.SendOrder.Waits(message) && socket.TrySend(message)) return;
        using SendOrder.Turn turn = socket.SendOrder.Enter(message);
        if (!turn.Before.IsCompleted || endsMessage)
        {
            // The caller may use its message again meanwhile.
            message = message.Clone();
            await turn.Before.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        if (endsMessage)
        {
            // The socket holds the first frames, so it has to send the rest too.
            while (!socket.TrySend(message))
            {
                // A ROUTER is writable also while this peer is full.
                Task writable = socket.ArmReady(PollEvents.Writable) ?? Task.Delay(1, cancellationToken);
                await writable.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            return;
        }
        // Not TrySend: the caller may have begun another message with Send
        // since, and this one must not become a part of it.
        byte[] encoded = Encode(message);
        var state = new AsyncState();
        GCHandle root = default;
        IntPtr task;
        try
        {
            using var lease = socket.AcquireNativeHandle();
            root = GCHandle.Alloc(state);
            unsafe
            {
                fixed (byte* p = encoded)
                    task = Native.omq_socket_send_async(lease.Pointer, (IntPtr)p, (nuint)encoded.Length, Complete, GCHandle.ToIntPtr(root));
            }
        }
        catch
        {
            if (root.IsAllocated) root.Free();
            throw;
        }
        if (task == IntPtr.Zero)
        {
            root.Free();
            throw new OmqException("send_async", Native.zmq_errno(), "native async send creation failed");
        }
        using var registration = cancellationToken.Register(static state => Native.omq_async_task_cancel((IntPtr)state!), task);
        try
        {
            // The native send alone knows whether it sent the message before
            // it saw the cancellation.
            await state.Completion.Task.ConfigureAwait(false);
        }
        catch (Exception) when (cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException(cancellationToken);
        }
        finally
        {
            registration.Dispose();
            Native.omq_async_task_free(task);
            root.Free();
        }
    }

    /// Receives the next complete message, waiting asynchronously until available.
    /// Waiting holds no thread and no socket lock: the native ready callback
    /// wakes it.
    public static Task<Message> ReceiveAsync(this Socket socket, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return socket.TryReceive(out Message? message) ? Task.FromResult(message!) : ReceiveAsyncCore(socket, cancellationToken);
    }

    private static async Task<Message> ReceiveAsyncCore(Socket socket, CancellationToken cancellationToken)
    {
        while (true)
        {
            Task? ready = socket.ArmReady(PollEvents.Readable);
            if (ready is not null) await ready.WaitAsync(cancellationToken).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            if (socket.TryReceive(out Message? message)) return message!;
        }
    }

    private static byte[] Encode(Message message)
    {
        bool routed = message.RoutingId != 0;
        int tableStart = routed ? 20 : 8;
        int header = checked(tableStart + message.Parts.Count * 8);
        int total = header + message.Parts.Sum(part => part.Length);
        byte[] encoded = new byte[total];
        if (routed)
        {
            "OMQROUTE"u8.CopyTo(encoded);
            BinaryPrimitives.WriteUInt32LittleEndian(encoded.AsSpan(8), message.RoutingId);
            BinaryPrimitives.WriteUInt64LittleEndian(encoded.AsSpan(12), (ulong)message.Parts.Count);
        }
        else
        {
            BinaryPrimitives.WriteUInt64LittleEndian(encoded, (ulong)message.Parts.Count);
        }
        int offset = header;
        for (int i = 0; i < message.Parts.Count; i++)
        {
            byte[] part = message.Parts[i];
            BinaryPrimitives.WriteUInt64LittleEndian(encoded.AsSpan(tableStart + i * 8), (ulong)part.Length);
            part.CopyTo(encoded, offset); offset += part.Length;
        }
        return encoded;
    }

    private sealed class AsyncState
    {
        internal readonly TaskCompletionSource<object?> Completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private static readonly Native.AsyncCallback Complete = CompleteNative;
    private static void CompleteNative(IntPtr userdata, int status)
    {
        var root = GCHandle.FromIntPtr(userdata);
        var state = (AsyncState)root.Target!;
        if (status == 0) state.Completion.TrySetResult(null);
        else if (status == 125) state.Completion.TrySetCanceled();
        else state.Completion.TrySetException(new OmqException("send_async", status, "native async send failed"));
    }
}
