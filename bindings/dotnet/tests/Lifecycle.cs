using Omq;

static void Check(bool value, string message)
{
    if (!value) throw new Exception(message);
}

static async Task AsyncSendUnderHwmIsBounded()
{
    using var context = new Context();
    using var pull = context.CreateSocket(SocketType.Pull, new SocketOptions { Linger = 0, ReceiveHwm = 1 });
    using var push = context.CreateSocket(SocketType.Push, new SocketOptions { Linger = 0, SendHwm = 1, Immediate = true });
    string endpoint = pull.Bind("tcp://127.0.0.1:0");
    push.Connect(endpoint);
    await Task.Delay(50);
    byte[] payload = new byte[4096];
    int filled = 0;
    while (push.TrySend(payload)) filled++;
    Check(filled > 0, "HWM fixture did not fill");

    using var cancellation = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));
    Task pending = push.SendAsync(new Message([payload, payload]), cancellation.Token);
    try { await pending.WaitAsync(TimeSpan.FromSeconds(2)); }
    catch (OperationCanceledException) { }
}

static async Task CanceledSendTellsWhetherItWasSent()
{
    // The receiver makes room in the moment of the cancellation. Whatever
    // wins, a canceled message never arrives and a sent one arrives once.
    using var context = new Context();
    using var pull = context.CreateSocket(SocketType.Pull, new SocketOptions { Linger = 0, ReceiveHwm = 1 });
    using var push = context.CreateSocket(SocketType.Push, new SocketOptions { Linger = 0, SendHwm = 1 });
    pull.Bind("inproc://dotnet-canceled-send");
    push.Connect("inproc://dotnet-canceled-send");

    var sent = new List<int>();
    var received = new List<int>();
    void Drain()
    {
        while (pull.TryReceive(out Message? message)) received.Add(BitConverter.ToInt32(message!.Data));
    }

    int next = 0;
    int canceled = 0;
    for (int round = 0; round < 500; round++)
    {
        while (push.TrySend(BitConverter.GetBytes(next))) sent.Add(next++);
        using var cancellation = new CancellationTokenSource();
        int number = next++;
        Task pending = push.SendAsync(BitConverter.GetBytes(number), cancellation.Token);
        Task drain = Task.Run(Drain);
        Thread.SpinWait(round * 20);
        cancellation.Cancel();
        await drain;
        try
        {
            await pending.WaitAsync(TimeSpan.FromSeconds(5));
            sent.Add(number);
        }
        catch (OperationCanceledException) { canceled++; }
        Drain();
    }

    while (received.Count < sent.Count)
    {
        Check(SpinWait.SpinUntil(() => { int count = received.Count; Drain(); return received.Count > count; }, 1000), $"sent {sent.Count} messages, {received.Count} arrived");
    }
    Drain();
    int[] unexpected = received.Except(sent).ToArray();
    Check(unexpected.Length == 0, $"{unexpected.Length} of {canceled} canceled messages arrived");
    Check(received.Order().SequenceEqual(sent.Order()), $"sent {sent.Count} messages, {received.Count} arrived");
}

static async Task SendBeforeTheFirstConnectWaitsForAPeer()
{
    using var context = new Context();
    using var push = context.CreateSocket(SocketType.Push, new SocketOptions { Linger = 0 });
    using var pull = context.CreateSocket(SocketType.Pull, new SocketOptions { Linger = 0, ReceiveTimeout = TimeSpan.FromSeconds(5) });
    Task pending = push.SendAsync(new Message([new byte[] { 1 }, new byte[] { 2 }]));
    pull.Bind("inproc://dotnet-early-send");
    push.Connect("inproc://dotnet-early-send");
    await pending.WaitAsync(TimeSpan.FromSeconds(5));
    Check(pull.Receive().PartCount == 2, "early async send mismatch");
}

static async Task FailedAsyncSendHasTheErrorOfSend()
{
    using var context = new Context();
    using var router = context.CreateSocket(SocketType.Router, new SocketOptions { Linger = 0, RouterMandatory = true });
    using var rep = context.CreateSocket(SocketType.Rep, new SocketOptions { Linger = 0 });
    foreach (Socket socket in new[] { router, rep })
    {
        int[] errors = new int[2];
        var message = new Message([new byte[] { 1 }, new byte[] { 2 }]);
        try { socket.Send(message); } catch (OmqException error) { errors[0] = error.Errno; }
        try { await socket.SendAsync(message).WaitAsync(TimeSpan.FromSeconds(5)); } catch (OmqException error) { errors[1] = error.Errno; }
        Check(errors[0] != 0 && errors[0] == errors[1], $"{socket.Type}: Send failed with {errors[0]}, SendAsync with {errors[1]}");
    }
}

static async Task AsyncSendsKeepTheOrderOfTheCalls()
{
    const int Count = 2000;
    using var context = new Context();
    using var push = context.CreateSocket(SocketType.Push, new SocketOptions { Linger = 0, SendHwm = 2 });
    using var pull = context.CreateSocket(SocketType.Pull, new SocketOptions { Linger = 0, ReceiveHwm = 2, ReceiveTimeout = TimeSpan.FromSeconds(5) });
    string endpoint = push.Bind("tcp://127.0.0.1:0");
    var sends = new Task[Count];
    using var cancel = new CancellationTokenSource();
    for (int i = 0; i < Count; i++)
    {
        byte[] data = BitConverter.GetBytes(i);
        // Both overloads, and one that gives up while others wait before it.
        sends[i] = i == 10 ? push.SendAsync(data, cancel.Token)
            : i % 2 == 0 ? push.SendAsync(data) : push.SendAsync(new Message([data]));
    }
    cancel.Cancel();
    try { await sends[10].WaitAsync(TimeSpan.FromSeconds(5)); Check(false, "the canceled send succeeded"); }
    catch (OperationCanceledException) { }
    pull.Connect(endpoint);
    for (int i = 0; i < Count; i++)
    {
        if (i == 10) continue;
        int got = BitConverter.ToInt32(pull.Receive().Parts[0]);
        Check(got == i, $"message {got} came in place of {i}");
        if (i % 100 == 99) await sends[i].WaitAsync(TimeSpan.FromSeconds(5));
    }
}

static async Task WaitingSendsKeepTheirFrames()
{
    foreach (bool begunFirst in new[] { true, false })
    {
        using var context = new Context();
        using var push = context.CreateSocket(SocketType.Push, new SocketOptions { Linger = 0, SendHwm = 1 });
        using var pull = context.CreateSocket(SocketType.Pull, new SocketOptions { Linger = 0, ReceiveHwm = 1, ReceiveTimeout = TimeSpan.FromSeconds(5) });
        push.Bind("inproc://dotnet-begun-message");
        pull.Connect("inproc://dotnet-begun-message");
        int filled = 0;
        while (push.TrySend("fill"u8)) filled++;
        if (begunFirst) push.SendText("a", more: true);
        Task[] sends = [push.SendAsync("b"u8.ToArray()), push.SendAsync(new Message(["c"u8.ToArray()]))];
        if (!begunFirst) push.SendText("a", more: true);
        for (int i = 0; i < filled; i++) pull.Receive();
        var got = new List<string>();
        for (int i = 0; i < 2; i++) got.Add(string.Join(",", pull.Receive().Parts.Select(System.Text.Encoding.UTF8.GetString)));
        await Task.WhenAll(sends).WaitAsync(TimeSpan.FromSeconds(5));
        push.SendText("d");
        got.Add(string.Join(",", pull.Receive().Parts.Select(System.Text.Encoding.UTF8.GetString)));
        string expected = begunFirst ? "a,b c d" : "b c a,d";
        Check(string.Join(" ", got) == expected, $"got the messages {string.Join(" ", got)}, not {expected}");
    }
}

static async Task FullPeerDoesNotHoldUpOthers()
{
    using var context = new Context();
    using var router = context.CreateSocket(SocketType.Router, new SocketOptions { Linger = 0, SendHwm = 1, RouterMandatory = true, ReceiveTimeout = TimeSpan.FromSeconds(5) });
    router.Bind("inproc://dotnet-full-peer");
    Socket[] dealers = [.. new[] { "full", "free" }.Select(name =>
    {
        Socket dealer = context.CreateSocket(SocketType.Dealer, new SocketOptions { Linger = 0, ReceiveHwm = 1, Identity = System.Text.Encoding.UTF8.GetBytes(name), ReceiveTimeout = TimeSpan.FromSeconds(5) });
        dealer.Connect("inproc://dotnet-full-peer");
        dealer.SendText("hello");
        router.Receive();
        return dealer;
    })];
    static Message To(string name) => new([System.Text.Encoding.UTF8.GetBytes(name), new byte[] { 1 }]);
    var waiting = new List<Task>();
    while (waiting.Count < 10000 && waiting.All(send => send.IsCompleted)) waiting.Add(router.TrySend(To("full")) ? Task.CompletedTask : router.SendAsync(To("full")));
    await router.SendAsync(To("free")).WaitAsync(TimeSpan.FromSeconds(5));
    Check(dealers[1].Receive().Parts[0][0] == 1, "the free peer got something else");
    foreach (Socket dealer in dealers) dealer.Dispose();
}

static void FailedMultipartSendLeavesNoFrames()
{
    // An XPUB that must not drop reports a full subscriber after it has
    // taken the first frames.
    using var context = new Context();
    using var xpub = context.CreateSocket(SocketType.XPub, new SocketOptions { Linger = 0, SendHwm = 1, XPubNoDrop = true, ReceiveTimeout = TimeSpan.FromSeconds(5) });
    using var sub = context.CreateSocket(SocketType.Sub, new SocketOptions { Linger = 0, ReceiveHwm = 1, ReceiveTimeout = TimeSpan.FromSeconds(5) });
    xpub.Bind("inproc://dotnet-failed-multipart");
    sub.Subscribe("");
    sub.Connect("inproc://dotnet-failed-multipart");
    xpub.Receive();

    var message = new Message([new byte[] { 1 }, new byte[] { 2 }]);
    int sent = 0;
    while (sent < 10000 && xpub.TrySend(message)) sent++;
    Check(sent < 10000, "the subscriber never got full");
    for (int i = 0; i < sent; i++) Check(sub.Receive().PartCount == 2, "multipart mismatch");
    xpub.SendText("next");
    Message next = sub.Receive();
    Check(next.PartCount == 1 && next.ToString() == "next", $"a message starts with frames of a failed one: {next}");
}

[System.Runtime.InteropServices.DllImport("libc")] static extern IntPtr pthread_self();
[System.Runtime.InteropServices.DllImport("libc")] static extern int pthread_kill(IntPtr thread, int signal);

static void SignalsDoNotFailBlockingCalls()
{
    if (OperatingSystem.IsWindows()) return;
    // .NET handles signals itself, on any thread, such as SIGCHLD when a child exits.
    using var handler = System.Runtime.InteropServices.PosixSignalRegistration.Create(System.Runtime.InteropServices.PosixSignal.SIGWINCH, _ => { });
    using var context = new Context();
    using var pull = context.CreateSocket(SocketType.Pull, new SocketOptions { Linger = 0 });
    using var push = context.CreateSocket(SocketType.Push, new SocketOptions { Linger = 0 });
    pull.Bind("inproc://dotnet-signals");
    push.Connect("inproc://dotnet-signals");
    using var idle = context.CreateSocket(SocketType.Push, new SocketOptions { Linger = 0 });
    idle.Bind("inproc://dotnet-signals-idle");
    using var late = context.CreateSocket(SocketType.Pull, new SocketOptions { Linger = 0, ReceiveTimeout = TimeSpan.FromSeconds(5) });

    void Interrupt(string name, Action call, Action release)
    {
        const int SIGWINCH = 28;
        IntPtr id = default;
        Exception? failure = null;
        using var started = new ManualResetEventSlim();
        var thread = new Thread(() =>
        {
            id = pthread_self();
            started.Set();
            try { call(); } catch (Exception error) { failure = error; }
        }) { IsBackground = true };
        thread.Start();
        started.Wait();
        for (int i = 0; i < 10 && !thread.Join(5); i++) pthread_kill(id, SIGWINCH);
        release();
        Check(thread.Join(5000), $"{name} did not return");
        Check(failure is null, $"{name} failed on a signal: {failure?.Message}");
    }

    Interrupt("Receive", () => pull.ReceiveText(), () => push.SendText("one"));
    Interrupt("ReceiveInto", () => pull.ReceiveInto(new byte[8]), () => push.SendText("two"));
    Interrupt("Poll", () => Check(pull.Poll(TimeSpan.FromSeconds(5)).Count == 1, "poll mismatch"), () => push.SendText("three"));
    Interrupt("Send", () => idle.Send(new Message([new byte[] { 1 }, new byte[] { 2 }])), () => late.Connect("inproc://dotnet-signals-idle"));
    Check(late.Receive().PartCount == 2, "interrupted send mismatch");
}

static async Task ShutdownAndCancellationBoundPoll()
{
    using var context = new Context();
    using var pull = context.CreateSocket(SocketType.Pull, new SocketOptions { Linger = 0 });
    using var poller = new Poller();
    poller.Add(pull);
    using var cancellation = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));
    Task<IReadOnlyList<PollResult>> pending = poller.WaitAsync(TimeSpan.FromSeconds(10), cancellation.Token);
    await Task.Delay(50);
    context.Shutdown();
    try
    {
        await pending.WaitAsync(TimeSpan.FromSeconds(2));
        throw new Exception("shutdown did not fail the pending poll");
    }
    catch (OmqException error) when (error.Errno == 156384765) { } // ETERM
}

static async Task ShutdownCompletesPendingSend()
{
    foreach (bool dispose in new[] { false, true })
    {
        using var context = new Context();
        using var push = context.CreateSocket(SocketType.Push, new SocketOptions { Linger = 0 });
        push.Bind($"inproc://dotnet-send-shutdown-{dispose}");
        Task pending = push.SendAsync(Message.Text("pending"));
        Check(!pending.IsCompleted, "send should wait for a peer");
        if (dispose) context.Dispose();
        else context.Shutdown();
        try
        {
            await pending.WaitAsync(TimeSpan.FromSeconds(2));
            throw new Exception("shutdown did not stop pending send");
        }
        catch (OmqException error) when (error.Errno == 156384765) { } // ETERM
    }
}

static async Task MonitorStopWakesReceive()
{
    using var context = new Context();
    using var socket = context.CreateSocket(SocketType.Pair, new SocketOptions { Linger = 0 });
    using var monitor = socket.Monitor();
    Task<MonitorEvent> pending = monitor.ReceiveAsync();
    await Task.Delay(30);
    monitor.Dispose();
    try { await pending.WaitAsync(TimeSpan.FromSeconds(2)); throw new Exception("monitor stop did not interrupt receive"); }
    catch (OperationCanceledException) { }
}

static async Task OldMonitorLeavesTheNewOne()
{
    using var context = new Context();
    using var pull = context.CreateSocket(SocketType.Pull, new SocketOptions { Linger = 0 });
    var old = pull.Monitor();
    using var monitor = pull.Monitor();
    old.Dispose();
    pull.Bind("tcp://127.0.0.1:0");
    MonitorEvent first = await monitor.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(5));
    Check(first.Type == MonitorEventType.Listening, $"the new monitor got {first.Type}");
}

static async Task MonitorNamesRefusedPeers()
{
    using var context = new Context();
    using var zap = context.CreateSocket(SocketType.Rep, new SocketOptions { Linger = 0 });
    zap.Bind("inproc://zeromq.zap.01");
    using var server = context.CreateSocket(SocketType.Pull, new SocketOptions { Linger = 0 });
    server.SetOption(44, 1); // ZMQ_PLAIN_SERVER
    server.SetOption(55, "dotnet"); // ZMQ_ZAP_DOMAIN
    using var monitor = server.Monitor();
    string endpoint = server.Bind("tcp://127.0.0.1:0");
    using var client = context.CreateSocket(SocketType.Push, new SocketOptions { Linger = 0 });
    client.ConfigurePlainClient("user", "wrong");
    client.Connect(endpoint);
    Message request = await zap.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(5));
    await zap.SendAsync(new Message(["1.0"u8.ToArray(), request.Parts[1], "400"u8.ToArray(), "no"u8.ToArray(), Array.Empty<byte>(), Array.Empty<byte>()]));
    MonitorEvent next;
    do next = await monitor.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(5));
    while (next.Type is MonitorEventType.Listening or MonitorEventType.Accepted);
    Check(next.Type.ToString() == "HandshakeFailedAuth", $"the monitor calls a refused peer {next.Type}");
}

static void MonitorOutlivesItsContext()
{
    foreach (bool dispose in new[] { false, true })
    {
        using var context = new Context();
        using var socket = context.CreateSocket(SocketType.Pair, new SocketOptions { Linger = 0 });
        using var monitor = socket.Monitor();
        if (dispose) context.Dispose();
        else context.Shutdown();
        monitor.Dispose();
    }
}

static async Task ConnectBeforeBind()
{
    using var context = new Context();
    using var push = context.CreateSocket(SocketType.Push, new SocketOptions { Linger = 0, SendTimeout = TimeSpan.FromSeconds(2) });
    using var pull = context.CreateSocket(SocketType.Pull, new SocketOptions { Linger = 0, ReceiveTimeout = TimeSpan.FromSeconds(2) });
    string endpoint = "tcp://127.0.0.1:38291";
    push.Connect(endpoint);
    await Task.Delay(30);
    pull.Bind(endpoint);
    push.SendText("late-bind");
    Check(pull.ReceiveText() == "late-bind", "connect-before-bind mismatch");
}

static async Task TryReceivePreservesMultipartAtomicity()
{
    using var context = new Context();
    using var pull = context.CreateSocket(SocketType.Pull, new SocketOptions { Linger = 0, ReceiveTimeout = TimeSpan.FromSeconds(2) });
    using var push = context.CreateSocket(SocketType.Push, new SocketOptions { Linger = 0, SendTimeout = TimeSpan.FromSeconds(2) });
    string endpoint = pull.Bind("tcp://127.0.0.1:0");
    push.Connect(endpoint);
    await Task.Delay(50);

    Task sender = Task.Run(async () =>
    {
        push.SendText("first", more: true);
        await Task.Delay(100);
        push.SendText("second");
    });

    Message? message = null;
    DateTime deadline = DateTime.UtcNow + TimeSpan.FromSeconds(2);
    while (DateTime.UtcNow < deadline && !pull.TryReceive(out message)) await Task.Delay(1);
    await sender.WaitAsync(TimeSpan.FromSeconds(2));

    Message received = message ?? throw new Exception("multipart TryReceive timed out");
    Check(received.PartCount == 2, "multipart TryReceive dropped a frame");
    Check(received[0].SequenceEqual("first"u8.ToArray()), "multipart first frame mismatch");
    Check(received[1].SequenceEqual("second"u8.ToArray()), "multipart second frame mismatch");
}

static async Task DisposeWakesPendingReceive()
{
    using var context = new Context();
    var pull = context.CreateSocket(SocketType.Pull, new SocketOptions { Linger = 0 });
    Task<Message> pending = pull.ReceiveAsync();
    await Task.Delay(30);
    Check(!pending.IsCompleted, "receive should wait for a message");
    pull.Dispose();
    try { await pending.WaitAsync(TimeSpan.FromSeconds(2)); throw new Exception("dispose did not wake receive"); }
    catch (ObjectDisposedException) { }
}

static async Task IdleReceivesDoNoWork()
{
    // Waiting receives hold no thread and run no work items until a message
    // arrives, so one message on one socket is delivered promptly however
    // many other receives wait.
    const int count = 100;
    using var context = new Context();
    var pulls = new List<Socket>();
    var pushes = new List<Socket>();
    try
    {
        for (int i = 0; i < count; i++)
        {
            pulls.Add(context.CreateSocket(SocketType.Pull, new SocketOptions { Linger = 0 }));
            pushes.Add(context.CreateSocket(SocketType.Push, new SocketOptions { Linger = 0 }));
            string endpoint = $"inproc://dotnet-idle-receives-{Environment.ProcessId}-{i}";
            pulls[i].Bind(endpoint);
            pushes[i].Connect(endpoint);
        }
        Task<Message>[] pending = pulls.Select(pull => pull.ReceiveAsync()).ToArray();
        await Task.Delay(200);
        long before = ThreadPool.CompletedWorkItemCount;
        await Task.Delay(500);
        long idleWork = ThreadPool.CompletedWorkItemCount - before;
        Check(idleWork < 20, $"idle receives ran {idleWork} work items in 500 ms");
        pushes[^1].SendText("one");
        Message received = await pending[^1].WaitAsync(TimeSpan.FromSeconds(2));
        Check(received.ToString() == "one", "idle-receive message mismatch");
        Check(pending.Take(count - 1).All(task => !task.IsCompleted), "an idle receive completed");
    }
    finally
    {
        foreach (Socket socket in pulls.Concat(pushes)) socket.Dispose();
    }
}

[System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
static void Abandon(int number)
{
    var context = new Context();
    var pull = context.CreateSocket(SocketType.Pull, new SocketOptions { Linger = 0 });
    var push = context.CreateSocket(SocketType.Push, new SocketOptions { Linger = 0 });
    pull.Bind($"inproc://dotnet-abandoned-{number}");
    push.Connect($"inproc://dotnet-abandoned-{number}");
}

static void AbandonedSocketsAreFinalized()
{
    for (int i = 0; i < 10; i++) Abandon(i);
    GC.Collect();
    Task finalizers = Task.Run(GC.WaitForPendingFinalizers);
    Check(finalizers.Wait(TimeSpan.FromSeconds(5)), "the finalizer thread waits for ever for a context");
}

[System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
static void AbandonWithUnsentMessage()
{
    // Lingers for ever, which is the default: nobody listens there.
    var push = new Context().CreateSocket(SocketType.Push);
    push.Connect("tcp://127.0.0.1:1");
    push.SendText("unsent");
}

static void AbandonedMessagesDoNotStopTheFinalizer()
{
    AbandonWithUnsentMessage();
    GC.Collect();
    Task finalizers = Task.Run(GC.WaitForPendingFinalizers);
    Check(finalizers.Wait(TimeSpan.FromSeconds(5)), "the finalizer thread waits for ever for a peer");
}

static void RepeatedCreateDispose()
{
    for (int i = 0; i < 100; i++)
    {
        using var context = new Context();
        using var pull = context.CreateSocket(SocketType.Pull, new SocketOptions { Linger = 0 });
        using var push = context.CreateSocket(SocketType.Push, new SocketOptions { Linger = 0 });
        string endpoint = pull.Bind($"inproc://dotnet-lifecycle-{Environment.ProcessId}-{i}");
        push.Connect(endpoint);
        push.SendText("cycle");
        Check(pull.ReceiveText() == "cycle", $"cycle {i} mismatch");
    }
}

static void SerializedThreadMigration()
{
    using var context = new Context();
    using var socket = context.CreateSocket(SocketType.Push, new SocketOptions { Linger = 0 });
    Exception? failure = null;
    for (int iteration = 0; iteration < 100; iteration++)
    {
        var thread = new Thread(() =>
        {
            try
            {
                socket.SetOption(SocketOption.SendHwm, iteration + 1);
                Check(socket.GetInt32(SocketOption.SendHwm) == iteration + 1, "migrated option mismatch");
            }
            catch (Exception error)
            {
                failure = error;
            }
        });
        thread.Start();
        thread.Join();
        if (failure is not null) throw failure;
    }
}

await AsyncSendUnderHwmIsBounded();
await CanceledSendTellsWhetherItWasSent();
await SendBeforeTheFirstConnectWaitsForAPeer();
await FailedAsyncSendHasTheErrorOfSend();
await AsyncSendsKeepTheOrderOfTheCalls();
await WaitingSendsKeepTheirFrames();
await FullPeerDoesNotHoldUpOthers();
FailedMultipartSendLeavesNoFrames();
SignalsDoNotFailBlockingCalls();
await ShutdownAndCancellationBoundPoll();
await ShutdownCompletesPendingSend();
await MonitorStopWakesReceive();
await OldMonitorLeavesTheNewOne();
await MonitorNamesRefusedPeers();
MonitorOutlivesItsContext();
await DisposeWakesPendingReceive();
await IdleReceivesDoNoWork();
await ConnectBeforeBind();
await TryReceivePreservesMultipartAtomicity();
AbandonedSocketsAreFinalized();
AbandonedMessagesDoNotStopTheFinalizer();
RepeatedCreateDispose();
SerializedThreadMigration();
Console.WriteLine("OMQ.Net lifecycle: PASS");
