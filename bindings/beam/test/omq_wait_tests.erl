-module(omq_wait_tests).

-include_lib("eunit/include/eunit.hrl").

endpoint(Name) ->
    Id = integer_to_binary(erlang:unique_integer([positive, monotonic])),
    <<"inproc://", Name/binary, "-", Id/binary>>.

blocked_receivers_leave_dirty_schedulers_free_test() ->
    {ok, Ctx} = omq:context(),
    Count = erlang:system_info(dirty_io_schedulers) + 2,
    Sockets = [bound(Ctx, pull, <<"idle">>) || _ <- lists:seq(1, Count)],
    Receivers = [spawn(fun() -> omq:recv(Socket) end) || Socket <- Sockets],
    try
        await_waiting(Receivers),
        Probe = bound(Ctx, pull, <<"probe">>),
        ?assertMatch({ok, {error, timeout, _}}, within(2000, fun() -> omq:recv(Probe, 20) end)),
        ?assertMatch({ok, {ok, _}}, within(2000, fun() -> file:read_file(code:which(omq)) end))
    after
        [exit(Receiver, kill) || Receiver <- Receivers],
        ok = omq:term(Ctx)
    end.

killed_receiver_exits_and_leaves_the_message_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"killed-receiver">>),
    {ok, Pull} = omq:socket(Ctx, pull),
    {ok, Push} = omq:socket(Ctx, push),
    {ok, Endpoint} = omq:bind(Pull, Endpoint),
    ok = omq:connect(Push, Endpoint),
    Receiver = spawn(fun() -> omq:recv(Pull) end),
    await_waiting([Receiver]),
    ?assertEqual(killed, kill_and_await_down(Receiver)),
    ok = omq:send(Push, <<"kept">>),
    ?assertEqual({ok, <<"kept">>}, omq:recv(Pull, 1000)),
    ok = omq:term(Ctx).

receivers_wake_on_close_test() ->
    {ok, Ctx} = omq:context(),
    Pull = bound(Ctx, pull, <<"closed-receiver">>),
    Parent = self(),
    Receiver = spawn(fun() -> Parent ! {received, omq:recv(Pull)} end),
    await_waiting([Receiver]),
    ok = omq:close(Pull),
    ?assertMatch({error, closed, _}, await_reply(received)),
    ok = omq:term(Ctx).

receivers_wake_on_context_term_test() ->
    {ok, Ctx} = omq:context(),
    Pull = bound(Ctx, pull, <<"term-receiver">>),
    Parent = self(),
    Receiver = spawn(fun() -> Parent ! {received, omq:recv(Pull)} end),
    await_waiting([Receiver]),
    ok = omq:term(Ctx),
    ?assertMatch({error, closed, _}, await_reply(received)).

open_socket_collected_after_term_test() ->
    {ok, Ctx} = omq:context(),
    Parent = self(),
    Owner = spawn(fun() ->
        _ = bound(Ctx, pull, <<"collected">>),
        Parent ! bound,
        receive stop -> ok end
    end),
    ?assertEqual(bound, await_reply_tag(bound)),
    ok = omq:term(Ctx),
    Ref = monitor(process, Owner),
    Owner ! stop,
    receive {'DOWN', Ref, process, Owner, Reason} -> ?assertEqual(normal, Reason) end,
    erlang:garbage_collect(),
    ?assertMatch({ok, _}, omq:context()).

concurrent_receivers_each_get_one_message_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"shared-receive">>),
    {ok, Pull} = omq:socket(Ctx, pull),
    {ok, Push} = omq:socket(Ctx, push),
    {ok, Endpoint} = omq:bind(Pull, Endpoint),
    ok = omq:connect(Push, Endpoint),
    Parent = self(),
    Receivers = [spawn(fun() -> Parent ! {received, omq:recv(Pull, 2000)} end) || _ <- [1, 2, 3]],
    await_waiting(Receivers),
    [ok = omq:send(Push, Body) || Body <- [<<"a">>, <<"b">>, <<"c">>]],
    Received = lists:sort([await_reply(received) || _ <- Receivers]),
    ?assertEqual([{ok, <<"a">>}, {ok, <<"b">>}, {ok, <<"c">>}], Received),
    ok = omq:term(Ctx).

blocked_send_completes_when_a_peer_connects_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"late-peer">>),
    {ok, Push} = omq:socket(Ctx, push),
    {ok, Endpoint} = omq:bind(Push, Endpoint),
    Parent = self(),
    Sender = spawn(fun() -> Parent ! {sent, omq:send(Push, <<"late">>)} end),
    await_waiting([Sender]),
    {ok, Pull} = omq:socket(Ctx, pull),
    ok = omq:connect(Pull, Endpoint),
    ?assertEqual(ok, await_reply(sent)),
    ?assertEqual({ok, <<"late">>}, omq:recv(Pull, 1000)),
    ok = omq:term(Ctx).

killed_sender_exits_promptly_test() ->
    {ok, Ctx} = omq:context(),
    Push = bound(Ctx, push, <<"killed-sender">>),
    Sender = spawn(fun() -> omq:send(Push, <<"never">>) end),
    await_waiting([Sender]),
    ?assertEqual(killed, kill_and_await_down(Sender)),
    ok = omq:term(Ctx).

senders_wake_on_close_test() ->
    {ok, Ctx} = omq:context(),
    Push = bound(Ctx, push, <<"closed-sender">>),
    Parent = self(),
    Sender = spawn(fun() -> Parent ! {sent, omq:send(Push, <<"never">>)} end),
    await_waiting([Sender]),
    ok = omq:close(Push),
    ?assertMatch({error, closed, _}, await_reply(sent)),
    ok = omq:term(Ctx).

poll_wakes_when_a_message_arrives_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"poll-wake">>),
    {ok, Pull} = omq:socket(Ctx, pull),
    {ok, Push} = omq:socket(Ctx, push),
    {ok, Endpoint} = omq:bind(Pull, Endpoint),
    ok = omq:connect(Push, Endpoint),
    Parent = self(),
    Poller = spawn(fun() -> Parent ! {polled, omq:poll([{Pull, omq:pollin()}], infinity)} end),
    await_waiting([Poller]),
    ok = omq:send(Push, <<"ready">>),
    ?assertEqual({ok, [{Pull, omq:pollin()}]}, await_reply(polled)),
    ?assertEqual({ok, <<"ready">>}, omq:recv(Pull, 1000)),
    ok = omq:term(Ctx).

poll_on_closed_socket_times_out_test() ->
    {ok, Ctx} = omq:context(),
    {ok, Pull} = omq:socket(Ctx, pull),
    ok = omq:close(Pull),
    ?assertEqual({ok, []}, omq:poll([{Pull, omq:pollin()}], 20)),
    ok = omq:term(Ctx).

endless_waits_end_when_a_socket_closes_test() ->
    {ok, Ctx} = omq:context(),
    Parent = self(),
    [begin
        Front = bound(Ctx, router, <<Name/binary, "-front">>),
        Back = bound(Ctx, dealer, <<Name/binary, "-back">>),
        Control = bound(Ctx, pull, <<Name/binary, "-control">>),
        Waiter = spawn(fun() -> Parent ! {ended, Wait(Front, Back, Control)} end),
        await_waiting([Waiter]),
        ok = omq:close(Back),
        ?assertMatch(End when End =:= Expected; element(2, End) =:= Expected, await_reply(ended)),
        %% The same for a socket that was closed before.
        Late = Wait(Front, Back, Control),
        ?assertMatch(End when End =:= Expected; element(2, End) =:= Expected, Late)
    end || {Name, Expected, Wait} <- [
        {<<"end-poll">>, closed, fun(F, B, _) ->
            omq:poll([{F, omq:pollin()}, {B, omq:pollin()}], infinity)
        end},
        {<<"end-proxy">>, ok, fun(F, B, _) -> omq:proxy(F, B) end},
        {<<"end-steerable">>, ok, fun(F, B, C) -> omq:proxy_steerable(F, B, undefined, C) end}
    ]],
    ok = omq:term(Ctx).

proxy_reports_a_message_it_cannot_send_test() ->
    {ok, Ctx} = omq:context(),
    Parent = self(),
    [begin
        FrontEnd = endpoint(<<Name/binary, "-front">>),
        {ok, Front} = omq:socket(Ctx, pull),
        {ok, FrontEnd} = omq:bind(Front, FrontEnd),
        {ok, Back} = omq:socket(Ctx, push),
        ok = omq:set(Back, sndtimeo, 20),
        {ok, _} = omq:bind(Back, endpoint(<<Name/binary, "-back">>)),
        Control = bound(Ctx, pull, <<Name/binary, "-control">>),
        spawn(fun() -> Parent ! {ended, Proxy(Front, Back, Control)} end),
        {ok, Push} = omq:socket(Ctx, push),
        ok = omq:connect(Push, FrontEnd),
        ok = omq:send(Push, <<"nowhere to go">>),
        ?assertMatch({error, timeout, _}, await_reply(ended))
    end || {Name, Proxy} <- [
        {<<"unsent-proxy">>, fun(F, B, _) -> omq:proxy(F, B) end},
        {<<"unsent-steerable">>, fun(F, B, C) -> omq:proxy_steerable(F, B, undefined, C) end}
    ]],
    ok = omq:term(Ctx).

proxy_ignores_subscriptions_of_a_sub_frontend_test() ->
    {ok, Ctx} = omq:context(),
    FrontEnd = endpoint(<<"sub-proxy-front">>),
    BackEnd = endpoint(<<"sub-proxy-back">>),
    {ok, Front} = omq:socket(Ctx, sub),
    {ok, FrontEnd} = omq:bind(Front, FrontEnd),
    ok = omq:subscribe(Front, <<>>),
    {ok, Back} = omq:socket(Ctx, xpub),
    {ok, BackEnd} = omq:bind(Back, BackEnd),
    Proxy = spawn(fun() -> omq:proxy(Front, Back) end),
    {ok, Pub} = omq:socket(Ctx, pub),
    ok = omq:connect(Pub, FrontEnd),
    {ok, _} = omq:wait_subscribed(Pub, 1, 2000),
    {ok, Sub} = omq:socket(Ctx, sub),
    ok = omq:connect(Sub, BackEnd),
    ok = omq:subscribe(Sub, <<"a">>),
    {ok, _} = omq:wait_subscribed(Back, 1, 2000),
    ok = omq:send(Pub, <<"a1">>),
    ?assertEqual({ok, <<"a1">>}, omq:recv(Sub, 2000)),
    ?assert(is_process_alive(Proxy)),
    ok = omq:term(Ctx).

conflating_poll_leaves_the_message_to_newer_ones_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"conflating-poll">>),
    {ok, Pull} = omq:socket(Ctx, pull),
    {ok, Push} = omq:socket(Ctx, push),
    ok = omq:set(Pull, conflate, true),
    {ok, Endpoint} = omq:bind(Pull, Endpoint),
    ok = omq:connect(Push, Endpoint),
    ?assertEqual(newest, newest_after_poll(Pull, Push, 10)),
    Parent = self(),
    Receiver = spawn(fun() -> Parent ! {received, omq:recv(Pull)} end),
    await_waiting([Receiver]),
    ok = omq:send(Push, <<"woken">>),
    ?assertEqual({ok, <<"woken">>}, await_reply(received)),
    ok = omq:term(Ctx).

%% The newer message may take a moment to arrive.
newest_after_poll(_Pull, _Push, 0) ->
    oldest;
newest_after_poll(Pull, Push, Tries) ->
    ok = omq:send(Push, <<"old">>),
    ?assertEqual({ok, [{Pull, omq:pollin()}]}, omq:poll([{Pull, omq:pollin()}], 2000)),
    ok = omq:send(Push, <<"new">>),
    timer:sleep(5),
    case omq:recv(Pull, 1000) of
        {ok, <<"new">>} ->
            newest;
        {ok, <<"old">>} ->
            _ = omq:recv(Pull, 100),
            newest_after_poll(Pull, Push, Tries - 1)
    end.

collected_socket_still_sends_test() ->
    Endpoint = unbound_tcp_endpoint(),
    Bodies = [integer_to_binary(N) || N <- lists:seq(1, 10)],
    %% The context of this process goes away with it too.
    Owner = spawn(fun() ->
        {ok, OwnCtx} = omq:context(),
        {ok, Push} = omq:socket(OwnCtx, push),
        ok = omq:set(Push, reconnect_ivl, 10),
        ok = omq:connect(Push, Endpoint),
        [ok = omq:send(Push, Body) || Body <- Bodies]
    end),
    Ref = monitor(process, Owner),
    receive {'DOWN', Ref, process, Owner, Reason} -> ?assertEqual(normal, Reason) end,
    {ok, Ctx} = omq:context(),
    {ok, Pull} = omq:socket(Ctx, pull),
    {ok, _} = omq:bind(Pull, Endpoint),
    [?assertEqual({ok, Body}, omq:recv(Pull, 3000)) || Body <- Bodies],
    ok = omq:term(Ctx).

unbound_tcp_endpoint() ->
    {ok, Socket} = gen_tcp:listen(0, [{ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(Socket),
    ok = gen_tcp:close(Socket),
    <<"tcp://127.0.0.1:", (integer_to_binary(Port))/binary>>.

collected_socket_with_unsent_messages_frees_its_scheduler_test() ->
    {ok, Ctx} = omq:context(),
    Owner = spawn(fun() ->
        {ok, Push} = omq:socket(Ctx, push),
        ok = omq:connect(Push, endpoint(<<"nobody">>)),
        ok = omq:send(Push, <<"unsent">>)
    end),
    Ref = monitor(process, Owner),
    receive {'DOWN', Ref, process, Owner, Reason} -> ?assertEqual(normal, Reason) end,
    %% Each scheduler has to run its own process.
    Schedulers = erlang:system_info(schedulers_online),
    ?assertMatch({ok, _}, within(3000, fun() ->
        [ok = visit_scheduler(Id) || Id <- lists:seq(1, Schedulers)]
    end)),
    ok = omq:term(Ctx).

visit_scheduler(Id) ->
    {_, Ref} = spawn_opt(fun() -> Id = erlang:system_info(scheduler_id) end, [monitor, {scheduler, Id}]),
    receive {'DOWN', Ref, process, _, normal} -> ok end.

lingering_closes_leave_dirty_schedulers_free_test() ->
    {ok, Ctx} = omq:context(),
    Parent = self(),
    Count = erlang:system_info(dirty_io_schedulers) + 2,
    Closers = [spawn(fun() ->
        {ok, Push} = omq:socket(Ctx, push),
        ok = omq:connect(Push, endpoint(<<"nobody">>)),
        ok = omq:send(Push, <<"unsent">>),
        Parent ! {closed, omq:close(Push, infinity)}
    end) || _ <- lists:seq(1, Count)],
    try
        await_waiting(Closers),
        ?assertMatch({ok, {ok, _}}, within(2000, fun() -> file:read_file(code:which(omq)) end))
    after
        ok = omq:term(Ctx)
    end,
    [?assertEqual(ok, await_reply(closed)) || _ <- Closers],
    ok.

killed_closer_still_sends_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"killed-closer">>),
    Closer = spawn(fun() ->
        {ok, Push} = omq:socket(Ctx, push),
        ok = omq:connect(Push, Endpoint),
        ok = omq:send(Push, <<"kept">>),
        omq:close(Push, infinity)
    end),
    await_waiting([Closer]),
    ?assertEqual(killed, kill_and_await_down(Closer)),
    {ok, Pull} = omq:socket(Ctx, pull),
    {ok, Endpoint} = omq:bind(Pull, Endpoint),
    ?assertEqual({ok, <<"kept">>}, omq:recv(Pull, 2000)),
    ok = omq:term(Ctx).

close_heeds_the_linger_option_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"linger-option">>),
    {ok, Push} = omq:socket(Ctx, push),
    ok = omq:set(Push, linger, 5000),
    ok = omq:connect(Push, Endpoint),
    ok = omq:send(Push, <<"kept">>),
    Parent = self(),
    Closer = spawn(fun() -> Parent ! {closed, omq:close(Push)} end),
    await_waiting([Closer]),
    {ok, Pull} = omq:socket(Ctx, pull),
    {ok, Endpoint} = omq:bind(Pull, Endpoint),
    ?assertEqual({ok, <<"kept">>}, omq:recv(Pull, 2000)),
    ?assertEqual(ok, await_reply(closed)),
    ok = omq:term(Ctx).

monitor_recv_waits_for_the_next_event_test() ->
    {ok, Ctx} = omq:context(),
    {ok, Pull} = omq:socket(Ctx, pull),
    {ok, Monitor} = omq:monitor(Pull),
    ?assertMatch({error, timeout, _}, omq:monitor_recv(Monitor, 10)),
    Parent = self(),
    Waiter = spawn(fun() -> Parent ! {event, omq:monitor_recv(Monitor)} end),
    await_waiting([Waiter]),
    {ok, _} = omq:bind(Pull, <<"tcp://127.0.0.1:0">>),
    ?assertMatch({ok, #{event := listening}}, await_reply(event)),
    ok = omq:close(Pull),
    ok = omq:term(Ctx).

killed_monitor_waiter_returns_the_stream_test() ->
    {ok, Ctx} = omq:context(),
    {ok, Pull} = omq:socket(Ctx, pull),
    {ok, Monitor} = omq:monitor(Pull),
    Waiter = spawn(fun() -> omq:monitor_recv(Monitor) end),
    await_waiting([Waiter]),
    ?assertEqual(killed, kill_and_await_down(Waiter)),
    {ok, _} = omq:bind(Pull, <<"tcp://127.0.0.1:0">>),
    ?assertMatch({ok, #{event := listening}}, omq:monitor_recv(Monitor, 1000)),
    ok = omq:close(Pull),
    ok = omq:term(Ctx).

wait_connected_wakes_when_a_peer_connects_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"wait-connected">>),
    {ok, Pull} = omq:socket(Ctx, pull),
    {ok, Endpoint} = omq:bind(Pull, Endpoint),
    ?assertMatch({error, timeout, _}, omq:wait_connected(Pull, 1, 10)),
    Parent = self(),
    Waiter = spawn(fun() -> Parent ! {connected, omq:wait_connected(Pull, 1, infinity)} end),
    await_waiting([Waiter]),
    {ok, Push} = omq:socket(Ctx, push),
    ok = omq:connect(Push, Endpoint),
    ?assertEqual({ok, 1}, await_reply(connected)),
    ok = omq:term(Ctx).

wait_subscribed_wakes_on_a_subscription_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"wait-subscribed">>),
    {ok, Pub} = omq:socket(Ctx, pub),
    {ok, Endpoint} = omq:bind(Pub, Endpoint),
    Parent = self(),
    Waiter = spawn(fun() -> Parent ! {subscribed, omq:wait_subscribed(Pub, 1, infinity)} end),
    await_waiting([Waiter]),
    {ok, Sub} = omq:socket(Ctx, sub),
    ok = omq:connect(Sub, Endpoint),
    ok = omq:subscribe(Sub, <<"a">>),
    ?assertMatch({ok, _}, await_reply(subscribed)),
    ok = omq:term(Ctx).

bound(Ctx, Type, Name) ->
    {ok, Socket} = omq:socket(Ctx, Type),
    {ok, _} = omq:bind(Socket, endpoint(Name)),
    Socket.

%% Wait until each process is parked in receive.
await_waiting(Pids) ->
    await_waiting(Pids, erlang:monotonic_time(millisecond) + 2000).

await_waiting(Pids, Deadline) ->
    Waiting = lists:all(fun(Pid) -> process_info(Pid, status) =:= {status, waiting} end, Pids),
    Now = erlang:monotonic_time(millisecond),
    if
        Waiting -> ok;
        Now >= Deadline -> erlang:error({not_waiting, [process_info(Pid, current_function) || Pid <- Pids]});
        true ->
            receive after 5 -> await_waiting(Pids, Deadline) end
    end.

within(Timeout, Fun) ->
    Parent = self(),
    Ref = make_ref(),
    Pid = spawn(fun() -> Parent ! {Ref, Fun()} end),
    receive
        {Ref, Result} -> {ok, Result}
    after Timeout ->
        exit(Pid, kill),
        timeout
    end.

kill_and_await_down(Pid) ->
    Ref = monitor(process, Pid),
    exit(Pid, kill),
    receive
        {'DOWN', Ref, process, Pid, Reason} -> Reason
    after 1000 ->
        still_running
    end.

await_reply_tag(Tag) ->
    receive
        Tag -> Tag
    after 2000 ->
        {no_reply, Tag}
    end.

await_reply(Tag) ->
    receive
        {Tag, Result} -> Result
    after 2000 ->
        {no_reply, Tag}
    end.
