namespace Omq;

/// Blocking built-in proxy/device helpers. Run them on a dedicated thread.
public static class Proxy
{
    /// Runs a blocking proxy between frontend and backend sockets.
    public static void Run(Socket frontend, Socket backend, Socket? capture = null)
    {
        using var leases = new Socket.NativeLeaseSet([frontend, backend, capture]);
        int result;
        do result = Native.zmq_proxy(leases[frontend], leases[backend], leases.Get(capture));
        while (Errors.Interrupted(result));
        Errors.Check("proxy", result);
    }

    /// Runs a blocking steerable proxy.
    public static void RunSteerable(Socket frontend, Socket backend, Socket? capture, Socket control)
    {
        using var leases = new Socket.NativeLeaseSet([frontend, backend, capture, control]);
        int result;
        do result = Native.zmq_proxy_steerable(leases[frontend], leases[backend], leases.Get(capture), leases[control]);
        while (Errors.Interrupted(result));
        Errors.Check("proxy_steerable", result);
    }

    /// Runs a legacy native device by numeric device type.
    public static void Device(int deviceType, Socket frontend, Socket backend)
    {
        using var leases = new Socket.NativeLeaseSet([frontend, backend]);
        int result;
        do result = Native.zmq_device(deviceType, leases[frontend], leases[backend]);
        while (Errors.Interrupted(result));
        Errors.Check("device", result);
    }
}
