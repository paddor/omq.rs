using System.Runtime.InteropServices;

namespace Omq;

/// Exception raised by an OMQ native operation.
public class OmqException : Exception
{
    /// Gets the native errno value.
    public int Errno { get; }
    internal OmqException(string operation, int errno, string message) : base($"{operation}: {message} (errno {errno})") => Errno = errno;
}

/// Indicates that a non-blocking operation would block.
public sealed class OmqAgainException : OmqException { internal OmqAgainException(string op, int e, string m) : base(op, e, m) { } }
/// Indicates that an OMQ context or socket has already been closed.
public sealed class OmqClosedException : ObjectDisposedException { internal OmqClosedException() : base("OMQ handle") { } }

internal static class Errors
{
    /// ETERM.
    internal const int Terminated = 156384765;

    /// EAGAIN, which the native library reports as the system has it.
    internal static readonly int Again = OperatingSystem.IsMacOS() ? 35 : 11;

    /// Whether a signal ended the call. .NET handles signals on a thread of its
    /// own, so the caller has nothing to do with it and repeats the call.
    internal static bool Interrupted(int result) => result < 0 && Native.zmq_errno() == 4;

    /// Whether a non-blocking call would have to wait; throws for other errors.
    internal static bool WouldBlock(string operation, int result)
    {
        if (result < 0 && Native.zmq_errno() == Again) return true;
        Check(operation, result);
        return false;
    }

    internal static void Check(string operation, int result)
    {
        if (result >= 0) return;
        int errno = Native.zmq_errno();
        string message = Marshal.PtrToStringAnsi(Native.zmq_strerror(errno)) ?? "native error";
        if (errno == Again) throw new OmqAgainException(operation, errno, message);
        throw new OmqException(operation, errno, message);
    }
}
