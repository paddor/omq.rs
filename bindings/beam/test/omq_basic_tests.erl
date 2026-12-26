-module(omq_basic_tests).

-include_lib("eunit/include/eunit.hrl").

endpoint(Name) ->
    Id = integer_to_binary(erlang:unique_integer([positive, monotonic])),
    <<"inproc://", Name/binary, "-", Id/binary>>.

context_socket_type_test() ->
    {ok, Ctx} = omq:context(),
    {ok, Sock} = omq:socket(Ctx, req),
    ?assertEqual({ok, req}, omq:socket_type(Sock)),
    ?assertEqual(ok, omq:close(Sock)),
    ?assertEqual(ok, omq:term(Ctx)).

initial_dns_failures_test() ->
    {ok, Ctx} = omq:context(),
    {ok, Pull} = omq:socket(Ctx, pull),
    {ok, Push} = omq:socket(Ctx, push),
    try
        ?assertMatch({error, io, _}, omq:bind(Pull, <<"tcp://omq-no-such-host.invalid:0">>)),
        ?assertMatch({error, io, _}, omq:connect(Push, <<"tcp://omq-no-such-host.invalid:5555">>))
    after
        ok = omq:close(Push),
        ok = omq:close(Pull),
        ok = omq:term(Ctx)
    end.

metadata_and_destroy_alias_test() ->
    {ok, <<"tokio">>} = omq:backend_name(),
    {ok, Version} = omq:version(),
    ?assert(is_binary(Version)),
    ?assert(byte_size(Version) > 0),
    ?assertEqual({ok, Version}, omq:omq_version()),
    {ok, {Major, Minor, Patch}} = omq:omq_version_info(),
    ?assert(is_integer(Major)),
    ?assert(is_integer(Minor)),
    ?assert(is_integer(Patch)),
    ?assertEqual(<<"4.3.4">>, omq:zmq_version()),
    ?assertEqual({4, 3, 4}, omq:zmq_version_info()),
    ?assert(is_binary(omq:strerror(11))),
    ?assert(byte_size(omq:strerror(11)) > 0),
    ?assertEqual(32, omq:pollpri()),
    ?assertEqual(2, omq:forwarder()),
    ?assertEqual(3, omq:queue()),
    ?assertEqual(1, omq:streamer()),
    ?assertEqual(0, omq:null()),
    ?assertEqual(1, omq:plain()),
    ?assertEqual(2, omq:curve()),
    {ok, Ctx} = omq:context(),
    ?assertEqual(ok, omq:destroy(Ctx)),
    ?assertEqual(true, omq:context_closed(Ctx)).

socket_id_and_closed_test() ->
    {ok, Ctx} = omq:context(),
    {ok, A} = omq:socket(Ctx, pair),
    {ok, B} = omq:socket(Ctx, pair),
    ?assertEqual(false, omq:closed(A)),
    {ok, AId} = omq:socket_id(A),
    {ok, BId} = omq:socket_id(B),
    ?assert(is_integer(AId)),
    ?assert(is_integer(BId)),
    ?assertNotEqual(AId, BId),
    ok = omq:close(A),
    ?assertEqual(true, omq:closed(A)),
    ?assertEqual(ok, omq:close(A)),
    ?assertEqual(false, omq:closed(B)),
    ok = omq:close(B),
    ok = omq:term(Ctx).

context_share_key_roundtrip_test() ->
    {ok, Ctx} = omq:context(),
    ?assertEqual(false, omq:context_closed(Ctx)),
    {ok, ShareKey} = omq:context_share_key(Ctx),
    ?assertEqual({ok, ShareKey}, omq:share_key(Ctx)),
    ?assert(is_integer(ShareKey)),
    {ok, Shared} = omq:context_from_share_key(ShareKey),
    {ok, SharedAlias} = omq:from_share_key(ShareKey),
    ok = omq:term(SharedAlias),
    Endpoint = endpoint(<<"beam-share-key">>),
    {ok, Pull} = omq:socket(Shared, pull),
    {ok, Push} = omq:socket(Ctx, push),
    {ok, Endpoint} = omq:bind(Pull, Endpoint),
    ok = omq:connect(Push, Endpoint),
    ok = omq:send(Push, <<"shared">>),
    ?assertEqual({ok, <<"shared">>}, omq:recv(Pull, 1000)),
    ok = omq:term(Shared),
    ?assertEqual(true, omq:context_closed(Shared)),
    ?assertEqual(false, omq:context_closed(Ctx)),
    ok = omq:close(Push),
    ok = omq:close(Pull),
    ok = omq:term(Ctx),
    ?assertEqual(true, omq:context_closed(Ctx)),
    ?assertMatch({error, closed, _}, omq:context_share_key(Ctx)).

context_instance_singleton_test() ->
    {ok, A} = omq:context_instance(),
    {ok, B} = omq:instance(),
    {ok, AKey} = omq:context_share_key(A),
    {ok, AKey} = omq:context_share_key(B),
    ok = omq:term(A),
    ?assertEqual(undefined, persistent_term:get({omq, context_instance}, undefined)),
    {ok, C} = omq:context_instance(2),
    {ok, CKey} = omq:context_share_key(C),
    ?assertNotEqual(AKey, CKey),
    ok = omq:term(C).

context_from_share_key_observes_owner_term_test() ->
    {ok, Ctx} = omq:context(),
    {ok, ShareKey} = omq:context_share_key(Ctx),
    {ok, Shared} = omq:context_from_share_key(ShareKey),
    ok = omq:term(Ctx),
    ?assertEqual(true, omq:context_closed(Ctx)),
    ?assertEqual(true, omq:context_closed(Shared)),
    ?assertMatch({error, closed, _}, omq:context_from_share_key(ShareKey)).

terminated_context_rejects_socket_test() ->
    {ok, Ctx} = omq:context(),
    ok = omq:term(Ctx),
    ?assertMatch({error, closed, _}, omq:socket(Ctx, push)).

context_term_closes_existing_sockets_test() ->
    {ok, Ctx} = omq:context(),
    {ok, Sock} = omq:socket(Ctx, push),
    ok = omq:term(Ctx),
    ?assertEqual(true, omq:closed(Sock)),
    ?assertMatch({error, closed, _}, omq:send(Sock, <<"closed">>)).

imported_context_term_closes_own_sockets_only_test() ->
    {ok, Owner} = omq:context(),
    {ok, ShareKey} = omq:context_share_key(Owner),
    {ok, Imported} = omq:context_from_share_key(ShareKey),
    {ok, ImportedSocket} = omq:socket(Imported, push),
    ok = omq:term(Imported),
    ?assertEqual(true, omq:closed(ImportedSocket)),
    ?assertEqual(false, omq:context_closed(Owner)),
    {ok, OwnerSocket} = omq:socket(Owner, push),
    ?assertEqual(false, omq:closed(OwnerSocket)),
    ok = omq:close(OwnerSocket),
    ok = omq:term(Owner).

last_endpoint_and_random_port_test() ->
    {ok, Ctx} = omq:context(),
    {ok, Pull} = omq:socket(Ctx, pull),
    ?assertEqual({ok, <<>>}, omq:getsockopt(Pull, last_endpoint)),
    {ok, Bound} = omq:bind(Pull, <<"tcp://127.0.0.1:0">>),
    ?assertEqual({ok, Bound}, omq:getsockopt(Pull, last_endpoint)),
    ok = omq:close(Pull),
    {ok, Other} = omq:socket(Ctx, pull),
    {ok, Port} = omq:bind_to_random_port(Other, <<"tcp://127.0.0.1">>, 49152, 65535),
    ?assert(is_integer(Port)),
    ?assert(Port >= 49152),
    ?assert(Port =< 65535),
    {ok, RandomEndpoint} = omq:getsockopt(Other, last_endpoint),
    {_, RandomPort} = tcp_host_port(RandomEndpoint),
    ?assertEqual(Port, RandomPort),
    ok = omq:close(Other),
    ?assertEqual(ok, omq:term(Ctx)).

all_socket_types_create_test() ->
    Types = [
        pair, pub, sub, req, rep, dealer, router, pull, push, xpub, xsub,
        stream, server, client, radio, dish, gather, scatter, peer, channel
    ],
    {ok, Ctx} = omq:context(),
    lists:foreach(fun(Type) ->
        {ok, Sock} = omq:socket(Ctx, Type),
        ?assertEqual({ok, Type}, omq:socket_type(Sock)),
        ?assertEqual(ok, omq:close(Sock))
    end, Types),
    ?assertEqual(ok, omq:term(Ctx)).

pair_inproc_roundtrip_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"beam-basic-pair">>),
    {ok, A} = omq:socket(Ctx, pair),
    {ok, B} = omq:socket(Ctx, pair),
    {ok, Endpoint} = omq:bind(A, Endpoint),
    ok = omq:connect(B, Endpoint),
    ok = omq:send(B, <<"ping">>),
    ?assertEqual({ok, <<"ping">>}, omq:recv(A, 1000)),
    ok = omq:close(A),
    ok = omq:close(B),
    ok = omq:term(Ctx).

push_pull_multipart_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"beam-basic-push-pull">>),
    {ok, Pull} = omq:socket(Ctx, pull),
    {ok, Push} = omq:socket(Ctx, push),
    {ok, Endpoint} = omq:bind(Pull, Endpoint),
    ok = omq:connect(Push, Endpoint),
    ok = omq:send_multipart(Push, [<<"a">>, <<"b">>]),
    ?assertEqual({ok, [<<"a">>, <<"b">>]}, omq:recv_multipart(Pull, 1000)),
    ok = omq:close(Pull),
    ok = omq:close(Push),
    ok = omq:term(Ctx).

sndmore_flag_aggregates_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"beam-sndmore">>),
    {ok, Pull} = omq:socket(Ctx, pull),
    {ok, Push} = omq:socket(Ctx, push),
    {ok, Endpoint} = omq:bind(Pull, Endpoint),
    ok = omq:connect(Push, Endpoint),
    ok = omq:send(Push, <<"a">>, omq:sndmore()),
    ok = omq:send(Push, <<"b">>, [sndmore]),
    ok = omq:send(Push, <<"c">>, [dontwait]),
    ?assertEqual({ok, [<<"a">>, <<"b">>, <<"c">>]}, omq:recv_multipart(Pull, 1000)),
    ok = omq:close(Push),
    ok = omq:close(Pull),
    ok = omq:term(Ctx).

sndmore_frames_outlive_a_failed_final_frame_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = <<"inproc://beam-sndmore-retry">>,
    {ok, Push} = omq:socket(Ctx, push),
    {ok, Endpoint} = omq:bind(Push, Endpoint),
    ok = omq:set(Push, sndtimeo, 10),
    %% Without a peer the last frame fails, and may be sent again.
    ok = omq:send(Push, <<"a">>, [sndmore]),
    ?assertMatch({error, would_block, _}, omq:send(Push, <<"b">>, [noblock])),
    ?assertMatch({error, timeout, _}, omq:send(Push, <<"b">>)),
    {ok, Pull} = omq:socket(Ctx, pull),
    ok = omq:connect(Pull, Endpoint),
    {ok, _} = omq:wait_connected(Push, 1, 1000),
    ok = omq:set(Push, sndtimeo, 1000),
    ok = omq:send(Push, <<"b">>),
    ?assertEqual({ok, [<<"a">>, <<"b">>]}, omq:recv_multipart(Pull, 1000)),
    ok = omq:close(Pull),
    %% Or the message starts again.
    {ok, Push2} = omq:socket(Ctx, push),
    {ok, Endpoint2} = omq:bind(Push2, <<"inproc://beam-sndmore-restart">>),
    ok = omq:send(Push2, <<"a">>, [sndmore]),
    ?assertMatch({error, would_block, _}, omq:send(Push2, <<"b">>, [noblock])),
    {ok, Pull2} = omq:socket(Ctx, pull),
    ok = omq:connect(Pull2, Endpoint2),
    ok = omq:send(Push2, <<"c">>, [sndmore]),
    ok = omq:send(Push2, <<"d">>),
    ?assertEqual({ok, [<<"c">>, <<"d">>]}, omq:recv_multipart(Pull2, 1000)),
    ok = omq:term(Ctx).

send_recv_string_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"beam-string">>),
    {ok, Pull} = omq:socket(Ctx, pull),
    {ok, Push} = omq:socket(Ctx, push),
    {ok, Endpoint} = omq:bind(Pull, Endpoint),
    ok = omq:connect(Push, Endpoint),
    ok = omq:send_string(Push, <<"hello">>),
    ?assertEqual({ok, <<"hello">>}, omq:recv_string(Pull, 1000)),
    ok = omq:send_string(Push, <<"hello">>),
    eventually(fun() -> omq:try_recv_string(Pull) end, {ok, <<"hello">>}, 100),
    ok = omq:close(Push),
    ok = omq:close(Pull),
    ok = omq:term(Ctx).

send_recv_string_encoding_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"beam-string-encoding">>),
    {ok, Pull} = omq:socket(Ctx, pull),
    {ok, Push} = omq:socket(Ctx, push),
    {ok, Endpoint} = omq:bind(Pull, Endpoint),
    ok = omq:connect(Push, Endpoint),
    ok = omq:send_string(Push, <<"hello">>, utf16),
    ?assertEqual({ok, <<"hello">>}, omq:recv_string(Pull, 1000, utf16)),
    ok = omq:close(Push),
    ok = omq:close(Pull),
    ok = omq:term(Ctx).

send_recv_json_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"beam-json">>),
    Value = #{<<"symbol">> => <<"OMQ">>, <<"price">> => 42, <<"tags">> => [<<"fast">>]},
    {ok, Pull} = omq:socket(Ctx, pull),
    {ok, Push} = omq:socket(Ctx, push),
    {ok, Endpoint} = omq:bind(Pull, Endpoint),
    ok = omq:connect(Push, Endpoint),
    ok = omq:send_json(Push, Value),
    ?assertEqual({ok, Value}, omq:recv_json(Pull, 1000)),
    ok = omq:send_json(Push, #{<<"next">> => 1}),
    eventually(fun() -> omq:try_recv_json(Pull) end, {ok, #{<<"next">> => 1}}, 100),
    ok = omq:send(Push, <<"not-json">>),
    ?assertEqual({error, badarg, "invalid JSON"}, omq:recv_json(Pull, 1000)),
    ok = omq:close(Push),
    ok = omq:close(Pull),
    ok = omq:term(Ctx).

send_recv_term_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"beam-term">>),
    Term = #{<<"symbol">> => <<"OMQ">>, price => 42, tags => [fast, native]},
    {ok, Pull} = omq:socket(Ctx, pull),
    {ok, Push} = omq:socket(Ctx, push),
    {ok, Endpoint} = omq:bind(Pull, Endpoint),
    ok = omq:connect(Push, Endpoint),
    ok = omq:send_term(Push, Term),
    ?assertEqual({ok, Term}, omq:recv_term(Pull, 1000)),
    ok = omq:send_term(Push, {next, 1}),
    eventually(fun() -> omq:try_recv_term(Pull) end, {ok, {next, 1}}, 100),
    ok = omq:send(Push, <<"not-a-term">>),
    ?assertEqual({error, badarg, "invalid external term format"}, omq:recv_term(Pull, 1000)),
    ok = omq:close(Push),
    ok = omq:close(Pull),
    ok = omq:term(Ctx).

recv_frame_rcvmore_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"beam-rcvmore">>),
    {ok, Pull} = omq:socket(Ctx, pull),
    {ok, Push} = omq:socket(Ctx, push),
    {ok, Endpoint} = omq:bind(Pull, Endpoint),
    ok = omq:connect(Push, Endpoint),
    ok = omq:send_multipart(Push, [<<"x">>, <<"y">>, <<"z">>]),
    ?assertEqual({ok, <<"x">>}, omq:recv_frame(Pull, 1000)),
    ?assertEqual({ok, 1}, omq:getsockopt(Pull, rcvmore)),
    ?assertEqual({ok, <<"y">>}, omq:recv_frame(Pull, 1000)),
    ?assertEqual({ok, 1}, omq:getsockopt(Pull, omq:rcvmore())),
    ?assertEqual({ok, <<"z">>}, omq:recv_frame(Pull, 1000)),
    ?assertEqual({ok, 0}, omq:getsockopt(Pull, rcvmore)),
    ok = omq:close(Push),
    ok = omq:close(Pull),
    ok = omq:term(Ctx).

close_clears_process_multipart_state_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"beam-close-clears-state">>),
    {ok, Pull} = omq:socket(Ctx, pull),
    {ok, Push} = omq:socket(Ctx, push),
    {ok, Endpoint} = omq:bind(Pull, Endpoint),
    ok = omq:connect(Push, Endpoint),
    ok = omq:send(Push, <<"queued">>, [sndmore]),
    ?assert(lists:keymember({omq, sndmore, Push}, 1, process_dictionary())),
    ok = omq:close(Push),
    ?assertNot(lists:keymember({omq, sndmore, Push}, 1, process_dictionary())),
    {ok, Push2} = omq:socket(Ctx, push),
    ok = omq:connect(Push2, Endpoint),
    ok = omq:send_multipart(Push2, [<<"x">>, <<"y">>]),
    ?assertEqual({ok, <<"x">>}, omq:recv_frame(Pull, 1000)),
    ?assert(lists:keymember({omq, rcvmore, Pull}, 1, process_dictionary())),
    ok = omq:close(Pull),
    ?assertNot(lists:keymember({omq, rcvmore, Pull}, 1, process_dictionary())),
    ok = omq:close(Push2),
    ok = omq:term(Ctx).

req_rep_roundtrip_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"beam-basic-req-rep">>),
    {ok, Rep} = omq:socket(Ctx, rep),
    {ok, Req} = omq:socket(Ctx, req),
    {ok, Endpoint} = omq:bind(Rep, Endpoint),
    ok = omq:connect(Req, Endpoint),
    ok = omq:send(Req, <<"request">>),
    ?assertEqual({ok, <<"request">>}, omq:recv(Rep, 1000)),
    ok = omq:send(Rep, <<"reply">>),
    ?assertEqual({ok, <<"reply">>}, omq:recv(Req, 1000)),
    ok = omq:close(Req),
    ok = omq:close(Rep),
    ok = omq:term(Ctx).

pub_sub_prefix_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"beam-basic-pub-sub">>),
    {ok, Pub} = omq:socket(Ctx, pub),
    {ok, Sub} = omq:socket(Ctx, sub),
    ok = omq:subscribe(Sub, <<"topic">>),
    {ok, Endpoint} = omq:bind(Pub, Endpoint),
    ok = omq:connect(Sub, Endpoint),
    {ok, _} = omq:wait_connected(Pub, 1, 1000),
    {ok, _} = omq:wait_subscribed(Pub, 1, 1000),
    ok = omq:send(Pub, <<"other drop">>),
    ok = omq:send(Pub, <<"topic keep">>),
    ?assertEqual({ok, <<"topic keep">>}, omq:recv(Sub, 1000)),
    ok = omq:close(Sub),
    ok = omq:close(Pub),
    ok = omq:term(Ctx).

xpub_xsub_raw_subscription_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"beam-basic-xpub-xsub">>),
    {ok, XPub} = omq:socket(Ctx, xpub),
    {ok, XSub} = omq:socket(Ctx, xsub),
    {ok, Endpoint} = omq:bind(XPub, Endpoint),
    ok = omq:connect(XSub, Endpoint),
    ok = omq:send(XSub, <<1, "topic">>),
    ?assertEqual({ok, <<1, "topic">>}, omq:recv(XPub, 1000)),
    ok = omq:send(XPub, <<"topic raw">>),
    ?assertEqual({ok, <<"topic raw">>}, omq:recv(XSub, 1000)),
    ok = omq:close(XSub),
    ok = omq:close(XPub),
    ok = omq:term(Ctx).

radio_dish_group_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"beam-basic-radio-dish">>),
    {ok, Radio} = omq:socket(Ctx, radio),
    {ok, Dish} = omq:socket(Ctx, dish),
    ok = omq:join(Dish, <<"g">>),
    {ok, Endpoint} = omq:bind(Radio, Endpoint),
    ok = omq:connect(Dish, Endpoint),
    {ok, _} = omq:wait_connected(Radio, 1, 1000),
    ok = omq:send_group(Radio, <<"x">>, <<"drop">>),
    ok = omq:send_group(Radio, <<"g">>, <<"keep">>),
    ?assertEqual({ok, #{parts => [<<"g">>, <<"keep">>], routing_id => undefined}}, omq:recv(Dish, 1000)),
    ok = omq:close(Dish),
    ok = omq:close(Radio),
    ok = omq:term(Ctx).

radio_dish_udp_group_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = udp_endpoint(),
    {ok, Radio} = omq:socket(Ctx, radio),
    {ok, Dish} = omq:socket(Ctx, dish),
    {ok, Endpoint} = omq:bind(Dish, Endpoint),
    ok = omq:join(Dish, <<"weather">>),
    ok = omq:connect(Radio, Endpoint),
    timer:sleep(50),
    ok = omq:send_group(Radio, <<"news">>, <<"ignored">>),
    ok = omq:send_group(Radio, <<"weather">>, <<"sunny">>),
    ?assertEqual(
        {ok, #{parts => [<<"weather">>, <<"sunny">>], routing_id => undefined}},
        omq:recv(Dish, 1000)
    ),
    ok = omq:leave(Dish, <<"weather">>),
    ok = omq:send_group(Radio, <<"weather">>, <<"ignored">>),
    ?assertMatch({error, timeout, _}, omq:recv(Dish, 100)),
    ok = omq:close(Dish),
    ok = omq:close(Radio),
    ok = omq:term(Ctx).

client_server_routing_id_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"beam-basic-client-server">>),
    {ok, Server} = omq:socket(Ctx, server),
    {ok, Client} = omq:socket(Ctx, client),
    {ok, Endpoint} = omq:bind(Server, Endpoint),
    ok = omq:connect(Client, Endpoint),
    ok = omq:send(Client, <<"hello">>),
    {ok, #{data := <<"hello">>, routing_id := RoutingId}} = omq:recv(Server, 1000),
    ok = omq:send(Server, <<"world">>, [{routing_id, RoutingId}]),
    ?assertEqual({ok, <<"world">>}, omq:recv(Client, 1000)),
    ok = omq:close(Client),
    ok = omq:close(Server),
    ok = omq:term(Ctx).

peer_routing_id_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"beam-basic-peer">>),
    {ok, A} = omq:socket(Ctx, peer),
    {ok, B} = omq:socket(Ctx, peer),
    ok = omq:setsockopt(A, identity, <<"peer-a">>),
    ok = omq:setsockopt(B, identity, <<"peer-b">>),
    {ok, Endpoint} = omq:bind(A, Endpoint),
    ok = omq:connect(B, Endpoint),
    ok = omq:send_multipart(B, [<<"peer-a">>, <<"ping">>]),
    ?assertEqual({ok, [<<"peer-b">>, <<"ping">>]}, omq:recv_multipart(A, 1000)),
    ok = omq:send_multipart(A, [<<"peer-b">>, <<"pong">>]),
    ?assertEqual({ok, [<<"peer-a">>, <<"pong">>]}, omq:recv_multipart(B, 1000)),
    ok = omq:close(B),
    ok = omq:close(A),
    ok = omq:term(Ctx).

dealer_router_identity_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"beam-basic-dealer-router">>),
    {ok, Router} = omq:socket(Ctx, router),
    {ok, Dealer} = omq:socket(Ctx, dealer),
    ok = omq:setsockopt(Dealer, identity, <<"dealer-a">>),
    {ok, Endpoint} = omq:bind(Router, Endpoint),
    ok = omq:connect(Dealer, Endpoint),
    ok = omq:send(Dealer, <<"hello">>),
    ?assertEqual({ok, [<<"dealer-a">>, <<"hello">>]}, omq:recv_multipart(Router, 1000)),
    ok = omq:send_multipart(Router, [<<"dealer-a">>, <<"world">>]),
    ?assertEqual({ok, <<"world">>}, omq:recv(Dealer, 1000)),
    ok = omq:close(Dealer),
    ok = omq:close(Router),
    ok = omq:term(Ctx).

scatter_gather_roundtrip_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"beam-basic-scatter-gather">>),
    {ok, Gather} = omq:socket(Ctx, gather),
    {ok, Scatter} = omq:socket(Ctx, scatter),
    {ok, Endpoint} = omq:bind(Gather, Endpoint),
    ok = omq:connect(Scatter, Endpoint),
    ok = omq:send(Scatter, <<"work">>),
    ?assertEqual({ok, <<"work">>}, omq:recv(Gather, 1000)),
    ?assertMatch({error, protocol, _}, omq:send_multipart(Scatter, [<<"a">>, <<"b">>])),
    ok = omq:close(Scatter),
    ok = omq:close(Gather),
    ok = omq:term(Ctx).

channel_roundtrip_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"beam-basic-channel">>),
    {ok, A} = omq:socket(Ctx, channel),
    {ok, B} = omq:socket(Ctx, channel),
    {ok, Endpoint} = omq:bind(A, Endpoint),
    ok = omq:connect(B, Endpoint),
    ok = omq:send(B, <<"one">>),
    ?assertEqual({ok, <<"one">>}, omq:recv(A, 1000)),
    ?assertMatch({error, protocol, _}, omq:send_multipart(B, [<<"a">>, <<"b">>])),
    ok = omq:close(A),
    ok = omq:close(B),
    ok = omq:term(Ctx).

stream_raw_tcp_test() ->
    {ok, Ctx} = omq:context(),
    {ok, Stream} = omq:socket(Ctx, stream),
    {ok, Bound} = omq:bind(Stream, <<"tcp://127.0.0.1:0">>),
    {Host, Port} = tcp_host_port(Bound),
    {ok, Tcp} = gen_tcp:connect(Host, Port, [binary, {active, false}, {packet, raw}]),
    {ok, [Identity, <<>>]} = omq:recv_multipart(Stream, 1000),
    ok = gen_tcp:send(Tcp, <<"raw">>),
    {ok, [Identity, <<"raw">>]} = omq:recv_multipart(Stream, 1000),
    ok = omq:send_multipart(Stream, [Identity, <<"echo">>]),
    {ok, <<"echo">>} = gen_tcp:recv(Tcp, 4, 1000),
    ok = gen_tcp:close(Tcp),
    ok = omq:close(Stream),
    ok = omq:term(Ctx).

recv_timeout_option_test() ->
    {ok, Ctx} = omq:context(),
    {ok, Pull} = omq:socket(Ctx, pull),
    ok = omq:setsockopt(Pull, rcvtimeo, 5),
    ?assertMatch({error, timeout, _}, omq:recv(Pull)),
    ?assertEqual({ok, 5}, omq:getsockopt(Pull, rcvtimeo)),
    ok = omq:close(Pull),
    ok = omq:term(Ctx).

try_recv_nonblocking_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"beam-try-recv">>),
    {ok, Pull} = omq:socket(Ctx, pull),
    {ok, Push} = omq:socket(Ctx, push),
    {ok, Endpoint} = omq:bind(Pull, Endpoint),
    ok = omq:connect(Push, Endpoint),
    ?assertMatch({error, would_block, _}, omq:try_recv(Pull)),
    ok = omq:send(Push, <<"ready">>),
    eventually(fun() -> omq:try_recv(Pull) end, {ok, <<"ready">>}, 100),
    ok = omq:send_multipart(Push, [<<"a">>, <<"b">>]),
    eventually(fun() -> omq:try_recv_multipart(Pull) end, {ok, [<<"a">>, <<"b">>]}, 100),
    ok = omq:close(Push),
    ok = omq:close(Pull),
    ok = omq:term(Ctx).

sndtimeo_full_queue_test() ->
    {ok, Ctx} = omq:context(),
    {ok, Push} = omq:socket(Ctx, push),
    ok = omq:setsockopt(Push, sndhwm, 1),
    ok = omq:setsockopt(Push, sndtimeo, 50),
    {ok, _Endpoint} = omq:bind(Push, <<"tcp://127.0.0.1:0">>),
    Result = fill_until_timeout(Push, 1000),
    ?assertMatch({error, timeout, _}, Result),
    ok = omq:close(Push),
    ok = omq:term(Ctx).

huge_rcvtimeo_receives_late_message_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"beam-huge-timeout">>),
    {ok, Pull} = omq:socket(Ctx, pull),
    {ok, Push} = omq:socket(Ctx, push),
    {ok, Endpoint} = omq:bind(Pull, Endpoint),
    ok = omq:connect(Push, Endpoint),
    ok = omq:setsockopt(Pull, rcvtimeo, 9223372036854775807),
    Parent = self(),
    spawn(fun() ->
        timer:sleep(20),
        Parent ! omq:send(Push, <<"late">>)
    end),
    ?assertEqual({ok, <<"late">>}, omq:recv(Pull)),
    receive ok -> ok after 1000 -> ?assert(false) end,
    ok = omq:close(Push),
    ok = omq:close(Pull),
    ok = omq:term(Ctx).

poll_and_select_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"beam-poll">>),
    {ok, Pull} = omq:socket(Ctx, pull),
    {ok, Push} = omq:socket(Ctx, push),
    {ok, Endpoint} = omq:bind(Pull, Endpoint),
    ok = omq:connect(Push, Endpoint),
    ?assertEqual({ok, []}, omq:poll([{Pull, omq:pollin()}], 5)),
    ok = omq:send(Push, <<"ready">>),
    {ok, Ready} = omq:poll([{Pull, omq:pollin()}, {Push, omq:pollout()}], 1000),
    ?assert(lists:member({Pull, omq:pollin()}, Ready)),
    ?assert(lists:member({Push, omq:pollout()}, Ready)),
    ?assertEqual({ok, <<"ready">>}, omq:recv(Pull, 1000)),
    ok = omq:send(Push, <<"select">>),
    {ok, [Pull], [Push], []} = omq:select([Pull], [Push], [], 1000),
    ?assertEqual({ok, <<"select">>}, omq:recv(Pull, 1000)),
    ok = omq:close(Push),
    ok = omq:close(Pull),
    ok = omq:term(Ctx).

monitor_and_connections_test() ->
    {ok, Ctx} = omq:context(),
    {ok, Pull} = omq:socket(Ctx, pull),
    {ok, Push} = omq:socket(Ctx, push),
    {ok, Monitor} = omq:monitor(Pull),
    ?assertMatch({error, would_block, _}, omq:monitor_try_recv(Monitor)),
    {ok, Bound} = omq:bind(Pull, <<"tcp://127.0.0.1:0">>),
    #{event := listening, endpoint := Bound} =
        eventually_monitor_event(Monitor, listening, 100),
    ok = omq:connect(Push, Bound),
    {ok, 1} = omq:wait_connected(Pull, 1, 1000),
    #{event := handshake_succeeded, connection_id := ConnectionId} =
        eventually_monitor_event(Monitor, handshake_succeeded, 100),
    {ok, Connections} = omq:connections(Pull),
    ?assertEqual(1, length(Connections)),
    [Info] = Connections,
    ?assertEqual(ConnectionId, maps:get(connection_id, Info)),
    ?assertEqual(Bound, maps:get(endpoint, Info)),
    ?assert(is_binary(maps:get(identity, Info))),
    {ok, SameInfo} = omq:connection_info(Pull, ConnectionId),
    ?assertEqual(ConnectionId, maps:get(connection_id, SameInfo)),
    ?assertEqual({ok, undefined}, omq:connection_info(Pull, ConnectionId + 1)),
    ok = omq:close(Push),
    _ = eventually_monitor_event(Monitor, disconnected, 100),
    ok = omq:close(Pull),
    _ = eventually_monitor_event(Monitor, closed, 100),
    ok = omq:term(Ctx).

proxy_req_rep_capture_test() ->
    {ok, Ctx} = omq:context(),
    FrontendEp = endpoint(<<"beam-proxy-frontend">>),
    BackendEp = endpoint(<<"beam-proxy-backend">>),
    CaptureEp = endpoint(<<"beam-proxy-capture">>),
    {ok, Frontend} = omq:socket(Ctx, router),
    {ok, Backend} = omq:socket(Ctx, dealer),
    {ok, Client} = omq:socket(Ctx, req),
    {ok, Worker} = omq:socket(Ctx, rep),
    {ok, CapturePush} = omq:socket(Ctx, push),
    {ok, CapturePull} = omq:socket(Ctx, pull),
    {ok, FrontendEp} = omq:bind(Frontend, FrontendEp),
    {ok, BackendEp} = omq:bind(Backend, BackendEp),
    {ok, CaptureEp} = omq:bind(CapturePull, CaptureEp),
    ok = omq:connect(CapturePush, CaptureEp),
    Proxy = spawn(fun() -> omq:proxy(Frontend, Backend, CapturePush) end),
    ok = omq:connect(Client, FrontendEp),
    ok = omq:connect(Worker, BackendEp),
    ok = omq:send(Client, <<"ping">>),
    ?assertEqual({ok, <<"ping">>}, omq:recv(Worker, 1000)),
    ok = omq:send(Worker, <<"pong">>),
    ?assertEqual({ok, <<"pong">>}, omq:recv(Client, 1000)),
    {ok, CapturedRequest} = omq:recv_multipart(CapturePull, 1000),
    ?assert(lists:member(<<"ping">>, CapturedRequest)),
    {ok, CapturedReply} = omq:recv_multipart(CapturePull, 1000),
    ?assert(lists:member(<<"pong">>, CapturedReply)),
    exit(Proxy, kill),
    ok = omq:close(CapturePull),
    ok = omq:close(CapturePush),
    ok = omq:close(Worker),
    ok = omq:close(Client),
    ok = omq:close(Backend),
    ok = omq:close(Frontend),
    ok = omq:term(Ctx).

proxy_steerable_pause_resume_test() ->
    {ok, Ctx} = omq:context(),
    FrontendEp = endpoint(<<"beam-steer-frontend">>),
    BackendEp = endpoint(<<"beam-steer-backend">>),
    ControlEp = endpoint(<<"beam-steer-control">>),
    {ok, Frontend} = omq:socket(Ctx, router),
    {ok, Backend} = omq:socket(Ctx, dealer),
    {ok, Client} = omq:socket(Ctx, req),
    {ok, Worker} = omq:socket(Ctx, rep),
    {ok, ControlIn} = omq:socket(Ctx, pair),
    {ok, ControlOut} = omq:socket(Ctx, pair),
    {ok, FrontendEp} = omq:bind(Frontend, FrontendEp),
    {ok, BackendEp} = omq:bind(Backend, BackendEp),
    {ok, ControlEp} = omq:bind(ControlIn, ControlEp),
    ok = omq:connect(ControlOut, ControlEp),
    Parent = self(),
    Proxy = spawn(fun() ->
        Parent ! {proxy_done, omq:proxy_steerable(Frontend, Backend, undefined, ControlIn)}
    end),
    ok = omq:connect(Client, FrontendEp),
    ok = omq:connect(Worker, BackendEp),
    ok = omq:send(ControlOut, <<"PAUSE">>),
    timer:sleep(50),
    ok = omq:send(Client, <<"ping">>),
    ?assertMatch({error, timeout, _}, omq:recv(Worker, 50)),
    ok = omq:send(ControlOut, <<"RESUME">>),
    ?assertEqual({ok, <<"ping">>}, omq:recv(Worker, 1000)),
    ok = omq:send(Worker, <<"pong">>),
    ?assertEqual({ok, <<"pong">>}, omq:recv(Client, 1000)),
    ok = omq:send(ControlOut, <<"TERMINATE">>),
    receive
        {proxy_done, ok} -> ok
    after 1000 ->
        exit(Proxy, kill),
        ?assert(false)
    end,
    ok = omq:close(ControlOut),
    ok = omq:close(ControlIn),
    ok = omq:close(Worker),
    ok = omq:close(Client),
    ok = omq:close(Backend),
    ok = omq:close(Frontend),
    ok = omq:term(Ctx).

connect_before_bind_tcp_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = unbound_tcp_endpoint(),
    {ok, Push} = omq:socket(Ctx, push),
    {ok, Pull} = omq:socket(Ctx, pull),
    ok = omq:connect(Push, Endpoint),
    timer:sleep(25),
    {ok, Endpoint} = omq:bind(Pull, Endpoint),
    ok = omq:send(Push, <<"late">>),
    ?assertEqual({ok, <<"late">>}, omq:recv(Pull, 1000)),
    ok = omq:close(Push),
    ok = omq:close(Pull),
    ok = omq:term(Ctx).

connect_before_bind_matrix_test() ->
    lists:foreach(fun cbb_push_pull/1, cbb_endpoints(<<"push-pull">>)),
    lists:foreach(fun cbb_req_rep/1, cbb_endpoints(<<"req-rep">>)),
    lists:foreach(fun cbb_pair/1, cbb_endpoints(<<"pair">>)).

setsockopt_subscribe_alias_test() ->
    {ok, Ctx} = omq:context(),
    Endpoint = endpoint(<<"beam-subscribe-alias">>),
    {ok, Pub} = omq:socket(Ctx, pub),
    {ok, Sub} = omq:socket(Ctx, sub),
    ok = omq:setsockopt(Sub, omq:subscribe_opt(), <<"a/">>),
    {ok, Endpoint} = omq:bind(Pub, Endpoint),
    ok = omq:connect(Sub, Endpoint),
    {ok, _} = omq:wait_connected(Pub, 1, 1000),
    {ok, _} = omq:wait_subscribed(Pub, 1, 1000),
    ok = omq:send(Pub, <<"b/drop">>),
    ok = omq:send(Pub, <<"a/take">>),
    ?assertEqual({ok, <<"a/take">>}, omq:recv(Sub, 1000)),
    ok = omq:setsockopt(Sub, unsubscribe_opt, <<"a/">>),
    ok = omq:close(Sub),
    ok = omq:close(Pub),
    ok = omq:term(Ctx).

router_mandatory_no_route_test() ->
    {ok, Ctx} = omq:context(),
    {ok, Router} = omq:socket(Ctx, router),
    ok = omq:setsockopt(Router, router_mandatory, true),
    ?assertEqual({ok, 1}, omq:getsockopt(Router, router_mandatory)),
    ?assertMatch({error, no_route, _}, omq:send_multipart(Router, [<<"missing">>, <<"body">>])),
    ok = omq:close(Router),
    ok = omq:term(Ctx).

pyzmq_push_pull_interop_tcp_test() ->
    with_pyzmq(fun() ->
        {ok, Ctx} = omq:context(),
        {ok, Pull} = omq:socket(Ctx, pull),
        {ok, Endpoint} = omq:bind(Pull, <<"tcp://127.0.0.1:0">>),
        Port = python_peer("push", Endpoint),
        ?assertEqual({ok, <<"from-pyzmq">>}, omq:recv(Pull, 2000)),
        wait_python(Port),
        ok = omq:close(Pull),
        ok = omq:term(Ctx)
    end).

pyzmq_pull_push_interop_tcp_test() ->
    with_pyzmq(fun() ->
        {ok, Ctx} = omq:context(),
        {ok, Push} = omq:socket(Ctx, push),
        {ok, Endpoint} = omq:bind(Push, <<"tcp://127.0.0.1:0">>),
        Port = python_peer("pull", Endpoint),
        wait_python_ready(Port),
        ok = omq:send(Push, <<"from-omq">>),
        wait_python(Port),
        ok = omq:close(Push),
        ok = omq:term(Ctx)
    end).

pyzmq_req_rep_interop_tcp_test() ->
    with_pyzmq(fun() ->
        {ok, Ctx} = omq:context(),
        {ok, Rep} = omq:socket(Ctx, rep),
        {ok, Endpoint} = omq:bind(Rep, <<"tcp://127.0.0.1:0">>),
        Port = python_peer("req", Endpoint),
        ?assertEqual({ok, <<"ping">>}, omq:recv(Rep, 2000)),
        ok = omq:send(Rep, <<"pong">>),
        wait_python(Port),
        ok = omq:close(Rep),
        ok = omq:term(Ctx)
    end).

pyzmq_rep_req_interop_tcp_test() ->
    with_pyzmq(fun() ->
        {ok, Ctx} = omq:context(),
        {ok, Req} = omq:socket(Ctx, req),
        {ok, Endpoint} = omq:bind(Req, <<"tcp://127.0.0.1:0">>),
        Port = python_peer("rep", Endpoint),
        wait_python_ready(Port),
        ok = omq:send(Req, <<"ping">>),
        ?assertEqual({ok, <<"pong">>}, omq:recv(Req, 2000)),
        wait_python(Port),
        ok = omq:close(Req),
        ok = omq:term(Ctx)
    end).

pyzmq_dealer_router_interop_tcp_test() ->
    with_pyzmq(fun() ->
        {ok, Ctx} = omq:context(),
        {ok, Router} = omq:socket(Ctx, router),
        {ok, Endpoint} = omq:bind(Router, <<"tcp://127.0.0.1:0">>),
        Port = python_peer("dealer", Endpoint),
        ?assertEqual({ok, [<<"D">>, <<"hi">>]}, omq:recv_multipart(Router, 2000)),
        ok = omq:send_multipart(Router, [<<"D">>, <<"back">>]),
        wait_python(Port),
        ok = omq:close(Router),
        ok = omq:term(Ctx)
    end).

pyzmq_pub_sub_interop_tcp_test() ->
    with_pyzmq(fun() ->
        {ok, Ctx} = omq:context(),
        {ok, Pub} = omq:socket(Ctx, pub),
        {ok, Endpoint} = omq:bind(Pub, <<"tcp://127.0.0.1:0">>),
        Port = python_peer("sub", Endpoint),
        wait_python_ready(Port),
        {ok, _} = omq:wait_connected(Pub, 1, 2000),
        {ok, _} = omq:wait_subscribed(Pub, 1, 2000),
        ok = omq:send(Pub, <<"topic from-omq">>),
        wait_python(Port),
        ok = omq:close(Pub),
        ok = omq:term(Ctx)
    end).

pyzmq_sub_pub_interop_tcp_test() ->
    with_pyzmq(fun() ->
        {ok, Ctx} = omq:context(),
        {ok, Sub} = omq:socket(Ctx, sub),
        ok = omq:subscribe(Sub, <<"topic">>),
        {ok, Endpoint} = omq:bind(Sub, <<"tcp://127.0.0.1:0">>),
        Port = python_peer("pub", Endpoint),
        wait_python_ready(Port),
        ?assertEqual({ok, <<"topic from-pyzmq">>}, omq:recv(Sub, 3000)),
        wait_python(Port),
        ok = omq:close(Sub),
        ok = omq:term(Ctx)
    end).

pyzmq_pair_interop_tcp_test() ->
    with_pyzmq(fun() ->
        {ok, Ctx} = omq:context(),
        {ok, Pair} = omq:socket(Ctx, pair),
        {ok, Endpoint} = omq:bind(Pair, <<"tcp://127.0.0.1:0">>),
        Port = python_peer("pair", Endpoint),
        ?assertEqual({ok, <<"from-pyzmq">>}, omq:recv(Pair, 2000)),
        ok = omq:send(Pair, <<"from-omq">>),
        wait_python(Port),
        ok = omq:close(Pair),
        ok = omq:term(Ctx)
    end).

pyzmq_xsub_xpub_interop_tcp_test() ->
    with_pyzmq(fun() ->
        {ok, Ctx} = omq:context(),
        {ok, XPub} = omq:socket(Ctx, xpub),
        {ok, Endpoint} = omq:bind(XPub, <<"tcp://127.0.0.1:0">>),
        Port = python_peer("xsub", Endpoint),
        wait_python_ready(Port),
        ?assertEqual({ok, <<1, "topic">>}, omq:recv(XPub, 2000)),
        ok = omq:send(XPub, <<"topic from-omq">>),
        wait_python(Port),
        ok = omq:close(XPub),
        ok = omq:term(Ctx)
    end).

pyzmq_xpub_xsub_interop_tcp_test() ->
    with_pyzmq(fun() ->
        {ok, Ctx} = omq:context(),
        {ok, XSub} = omq:socket(Ctx, xsub),
        {ok, Endpoint} = omq:bind(XSub, <<"tcp://127.0.0.1:0">>),
        Port = python_peer("xpub", Endpoint),
        wait_python_ready(Port),
        ok = omq:send(XSub, <<1, "topic">>),
        ?assertEqual({ok, <<"topic from-pyzmq">>}, omq:recv(XSub, 3000)),
        wait_python(Port),
        ok = omq:close(XSub),
        ok = omq:term(Ctx)
    end).

pyzmq_curve_client_omq_server_push_pull_test() ->
    with_pyzmq(fun() ->
        with_feature(curve, fun() ->
            {ok, Ctx} = omq:context(),
            {ok, Pull} = omq:socket(Ctx, pull),
            {ok, ServerPublic, ServerSecret} = omq:curve_keypair(),
            {ok, ClientPublic, ClientSecret} = omq:curve_keypair(),
            ok = omq:setsockopt(Pull, curve_server, true),
            ok = omq:setsockopt(Pull, curve_publickey, ServerPublic),
            ok = omq:setsockopt(Pull, curve_secretkey, ServerSecret),
            {ok, Endpoint} = omq:bind(Pull, <<"tcp://127.0.0.1:0">>),
            Port = python_peer_args("curve_push", Endpoint, [
                ClientPublic, ClientSecret, ServerPublic
            ]),
            ?assertEqual({ok, <<"from-pyzmq-curve">>}, omq:recv(Pull, 5000)),
            wait_python(Port),
            ok = omq:close(Pull),
            ok = omq:term(Ctx)
        end)
    end).

pyzmq_curve_server_omq_client_push_pull_test() ->
    with_pyzmq(fun() ->
        with_feature(curve, fun() ->
            Endpoint = unbound_tcp_endpoint(),
            {ok, ServerPublic, ServerSecret} = omq:curve_keypair(),
            {ok, ClientPublic, ClientSecret} = omq:curve_keypair(),
            Port = python_peer_args("curve_pull_server", Endpoint, [
                ServerPublic, ServerSecret
            ]),
            wait_python_ready(Port),
            {ok, Ctx} = omq:context(),
            {ok, Push} = omq:socket(Ctx, push),
            ok = omq:setsockopt(Push, curve_serverkey, ServerPublic),
            ok = omq:setsockopt(Push, curve_publickey, ClientPublic),
            ok = omq:setsockopt(Push, curve_secretkey, ClientSecret),
            ok = omq:connect(Push, Endpoint),
            ok = omq:send(Push, <<"from-omq-curve">>),
            wait_python(Port),
            ok = omq:close(Push),
            ok = omq:term(Ctx)
        end)
    end).

has_feature_test() ->
    ?assertEqual(true, omq:has(ipc)),
    ?assertEqual(true, omq:has(<<"INPROC">>)),
    ?assertEqual(true, omq:has("tcp")),
    ?assertEqual(false, omq:has(pgm)),
    ?assert(is_boolean(omq:has(curve))),
    ?assert(is_boolean(omq:has(plain))),
    ?assertEqual(true, omq:has(zstd)),
    ?assertEqual(false, omq:has(gssapi)).

curve_key_helpers_test() ->
    with_feature(curve, fun() ->
        {ok, Public, Secret} = omq:curve_keypair(),
        {ok, Public2, Secret2} = omq:curve_keypair(),
        ?assertEqual(40, byte_size(Public)),
        ?assertEqual(40, byte_size(Secret)),
        ?assertNotEqual(Public, Public2),
        ?assertNotEqual(Secret, Secret2),
        ?assertEqual({ok, Public}, omq:curve_public(Secret)),
        ?assertMatch({error, badarg, _}, omq:curve_public(<<"not-valid-z85-key">>))
    end).

curve_incomplete_options_return_config_test() ->
    {ok, Ctx} = omq:context(),
    %% Incomplete settings must fail even when CURVE was not compiled in.
    Cases = [
        [{curve_server, true}],
        [{curve_server, true}, {curve_publickey, <<"public">>}],
        [{curve_server, true}, {curve_secretkey, <<"secret">>}],
        [{curve_publickey, <<"public">>}],
        [{curve_secretkey, <<"secret">>}],
        [{curve_serverkey, <<"server">>}],
        [{curve_publickey, <<"public">>}, {curve_secretkey, <<"secret">>}]
    ],
    try
        lists:foreach(fun(Options) ->
            {ok, Sock} = omq:socket(Ctx, pull),
            try
                lists:foreach(fun({Name, Value}) ->
                    ok = omq:setsockopt(Sock, Name, Value)
                end, Options),
                ?assertMatch({error, config, _}, omq:bind(Sock, <<"tcp://127.0.0.1:0">>)),
                ?assertEqual({ok, <<>>}, omq:getsockopt(Sock, last_endpoint))
            after
                ok = omq:close(Sock)
            end
        end, Cases)
    after
        ok = omq:term(Ctx)
    end.

plain_incomplete_options_return_config_test() ->
    {ok, Ctx} = omq:context(),
    try
        lists:foreach(fun(Name) ->
            {ok, Sock} = omq:socket(Ctx, push),
            try
                ok = omq:setsockopt(Sock, Name, <<"value">>),
                ?assertMatch({error, config, _}, omq:connect(Sock, <<"tcp://127.0.0.1:1">>))
            after
                ok = omq:close(Sock)
            end
        end, [plain_username, plain_password])
    after
        ok = omq:term(Ctx)
    end.

curve_mismatched_keypair_returns_config_test() ->
    with_feature(curve, fun() ->
        {ok, FirstPublic, _} = omq:curve_keypair(),
        {ok, _, SecondSecret} = omq:curve_keypair(),
        {ok, Ctx} = omq:context(),
        {ok, Pull} = omq:socket(Ctx, pull),
        ok = omq:setsockopt(Pull, curve_server, true),
        ok = omq:setsockopt(Pull, curve_publickey, FirstPublic),
        ok = omq:setsockopt(Pull, curve_secretkey, SecondSecret),
        ?assertMatch(
            {error, config, _},
            omq:bind(Pull, <<"tcp://127.0.0.1:0">>)
        ),
        ok = omq:close(Pull),
        ok = omq:term(Ctx)
    end).

plain_push_pull_tcp_test() ->
    with_feature(plain, fun() ->
        {ok, Ctx} = omq:context(),
        {ok, Pull} = omq:socket(Ctx, pull),
        {ok, Push} = omq:socket(Ctx, push),
        {ok, Bob} = omq:socket(Ctx, push),
        ok = omq:plain_server(Pull, [
            {<<"alice">>, <<"secret">>},
            {<<"bob">>, <<"hunter2">>}
        ]),
        ok = omq:setsockopt(Push, plain_username, <<"alice">>),
        ok = omq:setsockopt(Push, plain_password, <<"secret">>),
        ok = omq:setsockopt(Bob, plain_username, <<"bob">>),
        ok = omq:setsockopt(Bob, plain_password, <<"hunter2">>),
        {ok, Endpoint} = omq:bind(Pull, <<"tcp://127.0.0.1:0">>),
        ok = omq:connect(Push, Endpoint),
        ok = omq:connect(Bob, Endpoint),
        ok = omq:send(Push, <<"hello over plain">>),
        ?assertEqual({ok, <<"hello over plain">>}, omq:recv(Pull, 5000)),
        ok = omq:send(Bob, <<"hello from bob">>),
        ?assertEqual({ok, <<"hello from bob">>}, omq:recv(Pull, 5000)),
        ok = omq:close(Bob),
        ok = omq:close(Push),
        ok = omq:close(Pull),
        ok = omq:term(Ctx)
    end).

plain_server_requires_policy_test() ->
    with_feature(plain, fun() ->
        {ok, Ctx} = omq:context(),
        {ok, Pull} = omq:socket(Ctx, pull),
        ok = omq:setsockopt(Pull, plain_server, true),
        ?assertMatch(
            {error, config, _},
            omq:bind(Pull, <<"tcp://127.0.0.1:0">>)
        ),
        ok = omq:close(Pull),
        ok = omq:term(Ctx)
    end).

plain_server_rejects_invalid_credentials_test() ->
    with_feature(plain, fun() ->
        {ok, Ctx} = omq:context(),
        {ok, Pull} = omq:socket(Ctx, pull),
        ?assertMatch(
            {error, badarg, _},
            omq:plain_server(Pull, [{<<"has space">>, <<"secret">>}])
        ),
        ok = omq:close(Pull),
        ok = omq:term(Ctx)
    end).

plain_req_rep_tcp_test() ->
    with_feature(plain, fun() ->
        {ok, Ctx} = omq:context(),
        {ok, Rep} = omq:socket(Ctx, rep),
        {ok, Req} = omq:socket(Ctx, req),
        set_plain_server_client(Rep, Req),
        {ok, Endpoint} = omq:bind(Rep, <<"tcp://127.0.0.1:0">>),
        ok = omq:connect(Req, Endpoint),
        ok = omq:send(Req, <<"ping over plain">>),
        ?assertEqual({ok, <<"ping over plain">>}, omq:recv(Rep, 5000)),
        ok = omq:send(Rep, <<"pong over plain">>),
        ?assertEqual({ok, <<"pong over plain">>}, omq:recv(Req, 5000)),
        ok = omq:close(Req),
        ok = omq:close(Rep),
        ok = omq:term(Ctx)
    end).

plain_pub_sub_tcp_test() ->
    with_feature(plain, fun() ->
        {ok, Ctx} = omq:context(),
        {ok, Pub} = omq:socket(Ctx, pub),
        {ok, Sub} = omq:socket(Ctx, sub),
        set_plain_server_client(Pub, Sub),
        ok = omq:subscribe(Sub, <<"hot/">>),
        {ok, Endpoint} = omq:bind(Pub, <<"tcp://127.0.0.1:0">>),
        ok = omq:connect(Sub, Endpoint),
        {ok, _} = omq:wait_connected(Pub, 1, 5000),
        {ok, _} = omq:wait_subscribed(Pub, 1, 5000),
        ok = omq:send(Pub, <<"cold/skip">>),
        ok = omq:send(Pub, <<"hot/take">>),
        ?assertEqual({ok, <<"hot/take">>}, omq:recv(Sub, 5000)),
        ok = omq:close(Sub),
        ok = omq:close(Pub),
        ok = omq:term(Ctx)
    end).

plain_multipart_tcp_test() ->
    with_feature(plain, fun() ->
        {ok, Ctx} = omq:context(),
        {ok, Pull} = omq:socket(Ctx, pull),
        {ok, Push} = omq:socket(Ctx, push),
        set_plain_server_client(Pull, Push),
        {ok, Endpoint} = omq:bind(Pull, <<"tcp://127.0.0.1:0">>),
        ok = omq:connect(Push, Endpoint),
        ok = omq:send_multipart(Push, [<<"a">>, <<"bb">>, <<"ccc">>]),
        ?assertEqual({ok, [<<"a">>, <<"bb">>, <<"ccc">>]}, omq:recv_multipart(Pull, 5000)),
        ok = omq:close(Push),
        ok = omq:close(Pull),
        ok = omq:term(Ctx)
    end).

curve_push_pull_tcp_test() ->
    with_feature(curve, fun() ->
        {ok, Ctx} = omq:context(),
        {ok, Pull} = omq:socket(Ctx, pull),
        {ok, Push} = omq:socket(Ctx, push),
        set_curve_server_client(Pull, Push),
        {ok, Endpoint} = omq:bind(Pull, <<"tcp://127.0.0.1:0">>),
        ok = omq:connect(Push, Endpoint),
        ok = omq:send(Push, <<"hello over curve">>),
        ?assertEqual({ok, <<"hello over curve">>}, omq:recv(Pull, 5000)),
        ok = omq:close(Push),
        ok = omq:close(Pull),
        ok = omq:term(Ctx)
    end).

curve_req_rep_tcp_test() ->
    with_feature(curve, fun() ->
        {ok, Ctx} = omq:context(),
        {ok, Rep} = omq:socket(Ctx, rep),
        {ok, Req} = omq:socket(Ctx, req),
        set_curve_server_client(Rep, Req),
        {ok, Endpoint} = omq:bind(Rep, <<"tcp://127.0.0.1:0">>),
        ok = omq:connect(Req, Endpoint),
        ok = omq:send(Req, <<"ping over curve">>),
        ?assertEqual({ok, <<"ping over curve">>}, omq:recv(Rep, 5000)),
        ok = omq:send(Rep, <<"pong over curve">>),
        ?assertEqual({ok, <<"pong over curve">>}, omq:recv(Req, 5000)),
        ok = omq:close(Req),
        ok = omq:close(Rep),
        ok = omq:term(Ctx)
    end).

curve_pub_sub_tcp_test() ->
    with_feature(curve, fun() ->
        {ok, Ctx} = omq:context(),
        {ok, Pub} = omq:socket(Ctx, pub),
        {ok, Sub} = omq:socket(Ctx, sub),
        set_curve_server_client(Pub, Sub),
        ok = omq:subscribe(Sub, <<"hot/">>),
        {ok, Endpoint} = omq:bind(Pub, <<"tcp://127.0.0.1:0">>),
        ok = omq:connect(Sub, Endpoint),
        {ok, _} = omq:wait_connected(Pub, 1, 5000),
        {ok, _} = omq:wait_subscribed(Pub, 1, 5000),
        ok = omq:send(Pub, <<"cold/skip">>),
        ok = omq:send(Pub, <<"hot/take">>),
        ?assertEqual({ok, <<"hot/take">>}, omq:recv(Sub, 5000)),
        ok = omq:close(Sub),
        ok = omq:close(Pub),
        ok = omq:term(Ctx)
    end).

curve_multipart_tcp_test() ->
    with_feature(curve, fun() ->
        {ok, Ctx} = omq:context(),
        {ok, Pull} = omq:socket(Ctx, pull),
        {ok, Push} = omq:socket(Ctx, push),
        set_curve_server_client(Pull, Push),
        {ok, Endpoint} = omq:bind(Pull, <<"tcp://127.0.0.1:0">>),
        ok = omq:connect(Push, Endpoint),
        ok = omq:send_multipart(Push, [<<"a">>, <<"bb">>, <<"ccc">>]),
        ?assertEqual({ok, [<<"a">>, <<"bb">>, <<"ccc">>]}, omq:recv_multipart(Pull, 5000)),
        ok = omq:close(Push),
        ok = omq:close(Pull),
        ok = omq:term(Ctx)
    end).

lz4_push_pull_tcp_test() ->
    with_feature(lz4, fun() ->
        compression_push_pull(<<"lz4+tcp://127.0.0.1:0">>, <<"hello over lz4">>)
    end).

zstd_push_pull_tcp_test() ->
    with_feature(zstd, fun() ->
        {ok, Ctx} = omq:context(),
        {ok, Pull} = omq:socket(Ctx, pull),
        {ok, Push} = omq:socket(Ctx, push),
        ok = omq:setsockopt(Push, omq_compression_level, 1),
        {ok, Endpoint} = omq:bind(Pull, <<"zstd+tcp://127.0.0.1:0">>),
        ok = omq:connect(Push, Endpoint),
        Msg = payload(4096),
        ok = omq:send(Push, Msg),
        ?assertEqual({ok, Msg}, omq:recv(Pull, 5000)),
        ok = omq:close(Push),
        ok = omq:close(Pull),
        ok = omq:term(Ctx)
    end).

zstd_static_dict_tcp_test() ->
    with_feature(zstd, fun() ->
        {ok, Ctx} = omq:context(),
        {ok, Pull} = omq:socket(Ctx, pull),
        {ok, Push} = omq:socket(Ctx, push),
        Dict = zstd_dict(),
        ok = omq:setsockopt(Push, omq_compression_level, 1),
        ok = omq:setsockopt(Push, omq_compression_dict, Dict),
        ?assertEqual({ok, Dict}, omq:getsockopt(Push, omq_compression_dict)),
        {ok, Endpoint} = omq:bind(Pull, <<"zstd+tcp://127.0.0.1:0">>),
        ok = omq:connect(Push, Endpoint),
        Msg = payload(1024),
        ok = omq:send(Push, Msg),
        ?assertEqual({ok, Msg}, omq:recv(Pull, 5000)),
        ok = omq:close(Push),
        ok = omq:close(Pull),
        ok = omq:term(Ctx)
    end).

zstd_auto_train_tcp_test() ->
    with_feature(zstd, fun() ->
        {ok, Ctx} = omq:context(),
        {ok, Pull} = omq:socket(Ctx, pull),
        {ok, Push} = omq:socket(Ctx, push),
        ok = omq:setsockopt(Push, omq_compression_auto_train, true),
        ?assertEqual({ok, 1}, omq:getsockopt(Push, omq_compression_auto_train)),
        {ok, Endpoint} = omq:bind(Pull, <<"zstd+tcp://127.0.0.1:0">>),
        ok = omq:connect(Push, Endpoint),
        Messages = [payload(1024) || _ <- lists:seq(1, 130)],
        lists:foreach(fun(Msg) -> ok = omq:send(Push, Msg) end, Messages),
        lists:foreach(fun(Msg) ->
            ?assertEqual({ok, Msg}, omq:recv(Pull, 5000))
        end, Messages),
        ok = omq:close(Push),
        ok = omq:close(Pull),
        ok = omq:term(Ctx)
    end).

options_before_materialize_test() ->
    {ok, Ctx} = omq:context(),
    {ok, Sock} = omq:socket(Ctx, dealer),
    ?assertEqual({ok, 10000}, omq:getsockopt(Sock, handshake_ivl)),
    ?assertEqual({ok, 100}, omq:getsockopt(Sock, reconnect_ivl)),
    ok = omq:set(Sock, identity, <<"beam-id">>),
    ?assertEqual({ok, <<"beam-id">>}, omq:get(Sock, identity)),
    ok = omq:setsockopt(Sock, sndhwm, 42),
    ?assertEqual({ok, 42}, omq:getsockopt(Sock, sndhwm)),
    ok = omq:setsockopt(Sock, rcvhwm, 43),
    ?assertEqual({ok, 43}, omq:getsockopt(Sock, rcvhwm)),
    ok = omq:setsockopt(Sock, sndbuf, 8192),
    ?assertEqual({ok, 8192}, omq:getsockopt(Sock, sndbuf)),
    ok = omq:setsockopt(Sock, rcvbuf, 4096),
    ?assertEqual({ok, 4096}, omq:getsockopt(Sock, rcvbuf)),
    ok = omq:setsockopt(Sock, tcp_keepalive_idle, 11),
    ok = omq:setsockopt(Sock, tcp_keepalive_intvl, 12),
    ok = omq:setsockopt(Sock, tcp_keepalive_cnt, 13),
    ?assertEqual({ok, 11}, omq:getsockopt(Sock, tcp_keepalive_idle)),
    ?assertEqual({ok, 12}, omq:getsockopt(Sock, tcp_keepalive_intvl)),
    ?assertEqual({ok, 13}, omq:getsockopt(Sock, tcp_keepalive_cnt)),
    ok = omq:setsockopt(Sock, tcp_keepalive_intvl, -1),
    ?assertEqual({ok, -1}, omq:getsockopt(Sock, tcp_keepalive_intvl)),
    ok = omq:setsockopt(Sock, xpub_verboser, 1),
    ?assertEqual({ok, 1}, omq:getsockopt(Sock, xpub_verbose)),
    ?assertEqual({ok, 1}, omq:getsockopt(Sock, xpub_verboser)),
    ok = omq:setsockopt(Sock, xpub_verbose, 1),
    ?assertEqual({ok, 0}, omq:getsockopt(Sock, xpub_verboser)),
    ok = omq:setsockopt(Sock, plain_server, true),
    ok = omq:setsockopt(Sock, plain_username, <<"user">>),
    ok = omq:setsockopt(Sock, plain_password, <<"pass">>),
    ?assertEqual({ok, 1}, omq:getsockopt(Sock, plain_server)),
    ?assertEqual({ok, <<"user">>}, omq:getsockopt(Sock, plain_username)),
    ?assertEqual({ok, <<"pass">>}, omq:getsockopt(Sock, plain_password)),
    ok = omq:setsockopt(Sock, curve_server, true),
    ok = omq:setsockopt(Sock, curve_publickey, <<"pub">>),
    ok = omq:setsockopt(Sock, curve_secretkey, <<"sec">>),
    ok = omq:setsockopt(Sock, curve_serverkey, <<"srv">>),
    ?assertEqual({ok, 1}, omq:getsockopt(Sock, curve_server)),
    ?assertEqual({ok, <<"pub">>}, omq:getsockopt(Sock, curve_publickey)),
    ?assertEqual({ok, <<"sec">>}, omq:getsockopt(Sock, curve_secretkey)),
    ?assertEqual({ok, <<"srv">>}, omq:getsockopt(Sock, curve_serverkey)),
    ok = omq:setsockopt(Sock, immediate, true),
    ?assertEqual({ok, 0}, omq:getsockopt(Sock, immediate)),
    NoopOptions = [
        probe_router, req_correlate, req_relaxed, router_handover,
        zap_domain, rate, connect_timeout, recovery_ivl, ipv6, ipv4only,
        tcp_accept_filter, tcp_maxrt, multicast_hops
    ],
    lists:foreach(fun(Option) ->
        ok = omq:setsockopt(Sock, Option, 0)
    end, NoopOptions),
    ?assertEqual({ok, <<>>}, omq:getsockopt(Sock, last_endpoint)),
    ok = omq:close(Sock),
    ok = omq:term(Ctx).

option_parity_rejections_test() ->
    {ok, Ctx} = omq:context(),
    {ok, Sock} = omq:socket(Ctx, push),
    ok = omq:setsockopt(Sock, sndhwm, 64),
    ok = omq:setsockopt(Sock, rcvhwm, 32),
    ?assertMatch({error, badarg, _}, omq:setsockopt(Sock, sndhwm, -1)),
    ?assertMatch({error, badarg, _}, omq:setsockopt(Sock, rcvhwm, -1)),
    ?assertMatch({error, badarg, _}, omq:setsockopt(Sock, sndhwm, 1 bsl 40)),
    ?assertMatch({error, badarg, _}, omq:setsockopt(Sock, rcvhwm, 1 bsl 40)),
    ?assertMatch({error, badarg, _}, omq:setsockopt(Sock, hwm, 1 bsl 40)),
    ?assertMatch({error, badarg, _}, omq:setsockopt(Sock, tcp_keepalive_cnt, 1 bsl 40)),
    ?assertEqual({ok, 64}, omq:getsockopt(Sock, sndhwm)),
    ?assertEqual({ok, 32}, omq:getsockopt(Sock, rcvhwm)),
    ?assertMatch({error, badarg, _}, omq:setsockopt(Sock, reconnect_ivl, -1)),
    ?assertMatch({error, badarg, _}, omq:setsockopt(Sock, reconnect_ivl_max, -1)),
    ok = omq:setsockopt(Sock, hwm, 128),
    ?assertEqual({ok, 128}, omq:getsockopt(Sock, hwm)),
    ?assertEqual({ok, 128}, omq:getsockopt(Sock, sndhwm)),
    ?assertEqual({ok, 128}, omq:getsockopt(Sock, rcvhwm)),
    ok = omq:setsockopt(Sock, omq:hwm(), 256),
    ?assertEqual({ok, 256}, omq:getsockopt(Sock, omq:hwm())),
    ?assertEqual({ok, 256}, omq:getsockopt(Sock, sndhwm)),
    ?assertEqual({ok, 256}, omq:getsockopt(Sock, rcvhwm)),
    ok = omq:set_hwm(Sock, 512),
    ?assertEqual({ok, 512}, omq:get_hwm(Sock)),
    ?assertEqual({ok, 512}, omq:getsockopt(Sock, sndhwm)),
    ?assertEqual({ok, 512}, omq:getsockopt(Sock, rcvhwm)),
    ok = omq:setsockopt_string(Sock, identity, <<"string-id">>),
    ?assertEqual({ok, <<"string-id">>}, omq:getsockopt_string(Sock, identity)),
    ?assertMatch({error, badarg, _}, omq:setsockopt(Sock, type, omq:pull())),
    ?assertMatch({error, badarg, _}, omq:setsockopt(Sock, affinity, 1)),
    ?assertMatch({error, badarg, _}, omq:setsockopt(Sock, backlog, 1)),
    ?assertEqual({ok, 0}, omq:getsockopt(Sock, omq_compression_level)),
    ok = omq:setsockopt(Sock, omq_on_mute, 1),
    ?assertEqual({ok, 1}, omq:getsockopt(Sock, omq_on_mute)),
    ok = omq:setsockopt(Sock, omq_on_mute, 2),
    ?assertEqual({ok, 2}, omq:getsockopt(Sock, omq_on_mute)),
    ok = omq:setsockopt(Sock, omq_on_mute, omq:omq_on_mute_block()),
    ?assertEqual({ok, 0}, omq:getsockopt(Sock, omq_on_mute)),
    ?assertEqual(1, omq:omq_on_mute_drop_newest()),
    ?assertEqual(2, omq:omq_on_mute_drop_oldest()),
    ?assertMatch({error, badarg, _}, omq:setsockopt(Sock, omq_on_mute, 99)),
    ok = omq:setsockopt(Sock, omq_compression_level, 1),
    ?assertEqual({ok, 1}, omq:getsockopt(Sock, omq_compression_level)),
    ?assertMatch({error, badarg, _}, omq:setsockopt(Sock, omq_compression_level, -8)),
    ?assertMatch({error, badarg, _}, omq:setsockopt(Sock, omq_compression_level, 5)),
    Dict = <<"my-dict-bytes-1234">>,
    ?assertEqual({ok, <<>>}, omq:getsockopt(Sock, omq_compression_dict)),
    ok = omq:setsockopt(Sock, omq_compression_dict, Dict),
    ?assertEqual({ok, Dict}, omq:getsockopt(Sock, omq_compression_dict)),
    ok = omq:setsockopt(Sock, omq_compression_dict, <<>>),
    ?assertEqual({ok, <<>>}, omq:getsockopt(Sock, omq_compression_dict)),
    ?assertMatch({error, badarg, _}, omq:setsockopt(Sock, omq_compression_dict, binary:copy(<<0>>, 8193))),
    ok = omq:setsockopt(Sock, omq_compression_auto_train, 1),
    ?assertEqual({ok, 1}, omq:getsockopt(Sock, omq_compression_auto_train)),
    ok = omq:setsockopt(Sock, omq_compression_auto_train, 0),
    ?assertEqual({ok, 0}, omq:getsockopt(Sock, omq_compression_auto_train)),
    ?assertEqual({ok, 1024}, omq:getsockopt(Sock, omq_max_message_parts)),
    ok = omq:setsockopt(Sock, omq_max_message_parts, 16),
    ?assertEqual({ok, 16}, omq:getsockopt(Sock, omq:omq_max_message_parts())),
    ok = omq:setsockopt(Sock, omq_max_message_parts, -1),
    ?assertEqual({ok, -1}, omq:getsockopt(Sock, omq_max_message_parts)),
    ?assertMatch({error, badarg, _}, omq:setsockopt(Sock, omq_max_message_parts, 0)),
    ?assertEqual({ok, 65536}, omq:getsockopt(Sock, omq_max_peer_subscriptions)),
    ok = omq:setsockopt(Sock, omq_max_peer_subscriptions, 0),
    ?assertEqual({ok, 0}, omq:getsockopt(Sock, omq:omq_max_peer_subscriptions())),
    ok = omq:setsockopt(Sock, omq_max_peer_subscriptions, -1),
    ?assertEqual({ok, -1}, omq:getsockopt(Sock, omq_max_peer_subscriptions)),
    ok = omq:close(Sock),
    ok = omq:term(Ctx).

max_message_parts_drops_message_over_limit_test() ->
    {ok, Ctx} = omq:context(),
    {ok, Pull} = omq:socket(Ctx, pull),
    {ok, Push} = omq:socket(Ctx, push),
    ok = omq:setsockopt(Pull, omq_max_message_parts, 2),
    {ok, Endpoint} = omq:bind(Pull, <<"tcp://127.0.0.1:0">>),
    ok = omq:connect(Push, Endpoint),
    ok = omq:send_multipart(Push, [<<"a">>, <<"b">>]),
    ?assertEqual({ok, [<<"a">>, <<"b">>]}, omq:recv_multipart(Pull, 1000)),
    ok = omq:send_multipart(Push, [<<"a">>, <<"b">>, <<"c">>]),
    ?assertMatch({error, timeout, _}, omq:recv_multipart(Pull, 300)),
    ok = omq:close(Push),
    ok = omq:close(Pull),
    ok = omq:term(Ctx).

max_message_parts_no_limit_test() ->
    {ok, Ctx} = omq:context(),
    {ok, Pull} = omq:socket(Ctx, pull),
    {ok, Push} = omq:socket(Ctx, push),
    ok = omq:setsockopt(Pull, omq_max_message_parts, -1),
    {ok, Endpoint} = omq:bind(Pull, <<"tcp://127.0.0.1:0">>),
    ok = omq:connect(Push, Endpoint),
    Parts = lists:duplicate(1025, <<"x">>),
    ok = omq:send_multipart(Push, Parts),
    ?assertEqual({ok, Parts}, omq:recv_multipart(Pull, 1000)),
    ok = omq:close(Push),
    ok = omq:close(Pull),
    ok = omq:term(Ctx).

max_peer_subscriptions_ignores_prefix_over_limit_test() ->
    {ok, Ctx} = omq:context(),
    {ok, XPub} = omq:socket(Ctx, xpub),
    {ok, Sub} = omq:socket(Ctx, sub),
    ok = omq:setsockopt(XPub, omq_max_peer_subscriptions, 1),
    {ok, Endpoint} = omq:bind(XPub, <<"tcp://127.0.0.1:0">>),
    ok = omq:subscribe(Sub, <<"a">>),
    ok = omq:connect(Sub, Endpoint),
    ?assertEqual({ok, <<1, "a">>}, omq:recv(XPub, 1000)),
    %% "b" is over the limit, so XPUB never reports it.
    ok = omq:subscribe(Sub, <<"b">>),
    ok = omq:unsubscribe(Sub, <<"a">>),
    ok = omq:subscribe(Sub, <<"c">>),
    ?assertEqual({ok, <<0, "a">>}, omq:recv(XPub, 1000)),
    ?assertEqual({ok, <<1, "c">>}, omq:recv(XPub, 1000)),
    ok = omq:close(Sub),
    ok = omq:close(XPub),
    ok = omq:term(Ctx).

unbound_tcp_endpoint() ->
    {ok, Socket} = gen_tcp:listen(0, [binary, {active, false}, {ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(Socket),
    ok = gen_tcp:close(Socket),
    iolist_to_binary(io_lib:format("tcp://127.0.0.1:~B", [Port])).

udp_endpoint() ->
    {ok, Socket} = gen_udp:open(0, [binary, {ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(Socket),
    ok = gen_udp:close(Socket),
    iolist_to_binary(io_lib:format("udp://127.0.0.1:~B", [Port])).

ipc_endpoint(Name) ->
    Id = integer_to_binary(erlang:unique_integer([positive, monotonic])),
    Path = iolist_to_binary(["/tmp/omq-beam-", Name, "-", Id, ".sock"]),
    _ = file:delete(Path),
    <<"ipc://", Path/binary>>.

cbb_endpoints(Name) ->
    [endpoint(<<"beam-cbb-", Name/binary>>), ipc_endpoint(Name), unbound_tcp_endpoint()].

cbb_push_pull(Endpoint) ->
    {ok, Ctx} = omq:context(),
    {ok, Push} = omq:socket(Ctx, push),
    {ok, Pull} = omq:socket(Ctx, pull),
    ok = omq:connect(Push, Endpoint),
    timer:sleep(50),
    {ok, Endpoint} = omq:bind(Pull, Endpoint),
    ok = omq:send(Push, <<"late">>),
    ?assertEqual({ok, <<"late">>}, omq:recv(Pull, 1000)),
    ok = omq:close(Push),
    ok = omq:close(Pull),
    ok = omq:term(Ctx),
    cleanup_ipc_endpoint(Endpoint).

cbb_req_rep(Endpoint) ->
    {ok, Ctx} = omq:context(),
    {ok, Req} = omq:socket(Ctx, req),
    {ok, Rep} = omq:socket(Ctx, rep),
    ok = omq:connect(Req, Endpoint),
    timer:sleep(50),
    {ok, Endpoint} = omq:bind(Rep, Endpoint),
    ok = omq:send(Req, <<"q">>),
    ?assertEqual({ok, <<"q">>}, omq:recv(Rep, 1000)),
    ok = omq:send(Rep, <<"a">>),
    ?assertEqual({ok, <<"a">>}, omq:recv(Req, 1000)),
    ok = omq:close(Req),
    ok = omq:close(Rep),
    ok = omq:term(Ctx),
    cleanup_ipc_endpoint(Endpoint).

cbb_pair(Endpoint) ->
    {ok, Ctx} = omq:context(),
    {ok, A} = omq:socket(Ctx, pair),
    {ok, B} = omq:socket(Ctx, pair),
    ok = omq:connect(A, Endpoint),
    timer:sleep(50),
    {ok, Endpoint} = omq:bind(B, Endpoint),
    ok = omq:send(A, <<"from-a">>),
    ?assertEqual({ok, <<"from-a">>}, omq:recv(B, 1000)),
    ok = omq:send(B, <<"from-b">>),
    ?assertEqual({ok, <<"from-b">>}, omq:recv(A, 1000)),
    ok = omq:close(A),
    ok = omq:close(B),
    ok = omq:term(Ctx),
    cleanup_ipc_endpoint(Endpoint).

cleanup_ipc_endpoint(<<"ipc://", Path/binary>>) ->
    _ = file:delete(Path),
    ok;
cleanup_ipc_endpoint(_Endpoint) ->
    ok.

fill_until_timeout(_Push, 0) ->
    ok;
fill_until_timeout(Push, Attempts) ->
    case omq:send(Push, <<"x">>) of
        ok -> fill_until_timeout(Push, Attempts - 1);
        Error -> Error
    end.

tcp_host_port(Endpoint) ->
    <<"tcp://", Rest/binary>> = Endpoint,
    [HostBin, PortBin] = binary:split(Rest, <<":">>, [global, trim_all]),
    {binary_to_list(HostBin), binary_to_integer(PortBin)}.

eventually(Fun, Expected, Attempts) ->
    case Fun() of
        Expected -> ok;
        _Other when Attempts > 0 ->
            timer:sleep(10),
            eventually(Fun, Expected, Attempts - 1);
        Other ->
            ?assertEqual(Expected, Other)
    end.

eventually_monitor_event(Monitor, Kind, Attempts) ->
    case omq:monitor_recv(Monitor, 100) of
        {ok, #{event := Kind} = Event} ->
            Event;
        {ok, _Other} when Attempts > 0 ->
            eventually_monitor_event(Monitor, Kind, Attempts - 1);
        Other ->
            ?assertMatch({ok, #{event := Kind}}, Other)
    end.

process_dictionary() ->
    {dictionary, Dict} = erlang:process_info(self(), dictionary),
    Dict.

with_feature(Feature, Fun) ->
    case omq:has(Feature) of
        true -> Fun();
        false -> ok
    end.

set_curve_server_client(Server, Client) ->
    {ok, ServerPublic, ServerSecret} = omq:curve_keypair(),
    {ok, ClientPublic, ClientSecret} = omq:curve_keypair(),
    ok = omq:setsockopt(Server, curve_server, true),
    ok = omq:setsockopt(Server, curve_publickey, ServerPublic),
    ok = omq:setsockopt(Server, curve_secretkey, ServerSecret),
    ok = omq:setsockopt(Client, curve_serverkey, ServerPublic),
    ok = omq:setsockopt(Client, curve_publickey, ClientPublic),
    ok = omq:setsockopt(Client, curve_secretkey, ClientSecret).

set_plain_server_client(Server, Client) ->
    ok = omq:plain_server(Server, [{<<"alice">>, <<"secret">>}]),
    ok = omq:setsockopt(Client, plain_username, <<"alice">>),
    ok = omq:setsockopt(Client, plain_password, <<"secret">>).

compression_push_pull(Endpoint, Msg) ->
    {ok, Ctx} = omq:context(),
    {ok, Pull} = omq:socket(Ctx, pull),
    {ok, Push} = omq:socket(Ctx, push),
    {ok, Bound} = omq:bind(Pull, Endpoint),
    ok = omq:connect(Push, Bound),
    ok = omq:send(Push, Msg),
    ?assertEqual({ok, Msg}, omq:recv(Pull, 5000)),
    ok = omq:close(Push),
    ok = omq:close(Pull),
    ok = omq:term(Ctx).

payload(Size) ->
    Prefix = <<"{\"kind\":\"quote\",\"symbol\":\"OMQ\",\"pad\":\"">>,
    Suffix = <<"\"}">>,
    Padding = binary:copy(<<"A">>, Size - byte_size(Prefix) - byte_size(Suffix)),
    <<Prefix/binary, Padding/binary, Suffix/binary>>.

zstd_dict() ->
    <<55,164,48,236,190,170,221,92,129,17,32,132,16,66,102,70,
      68,68,68,68,36,73,2,0,33,20,196,24,99,140,33,132,
      16,66,8,33,132,16,66,8,33,68,68,68,68,68,68,68,
      68,36,9,0,0,81,16,99,140,49,198,24,99,12,33,196,
      24,99,102,102,134,70,146,4,0,1,0,0,0,4,0,0,
      0,8,0,0,0,111,109,113,45,122,115,116,100,45,102,105,
      120,116,117,114,101>>.

with_pyzmq(Fun) ->
    case pyzmq_available() of
        true -> Fun();
        false -> ok
    end.

pyzmq_available() ->
    Python = os:find_executable("python3"),
    Python =/= false andalso
        os:cmd(Python ++ " -c 'import zmq' >/dev/null 2>&1; echo $?") =:= "0\n".

python_peer(Mode, Endpoint) ->
    python_peer_args(Mode, Endpoint, []).

python_peer_args(Mode, Endpoint, ExtraArgs) ->
    Python = os:find_executable("python3"),
    ?assertNotEqual(false, Python),
    open_port({spawn_executable, Python}, [
        {args, ["-u", "-c", python_peer_code(), Mode, binary_to_list(Endpoint)] ++
            [binary_to_list(Arg) || Arg <- ExtraArgs]},
        exit_status,
        use_stdio,
        stderr_to_stdout,
        {line, 4096}
    ]).

wait_python_ready(Port) ->
    receive
        {Port, {data, {eol, "READY"}}} -> ok;
        {Port, {data, {eol, Line}}} -> wait_python_ready_line(Port, Line);
        {Port, {exit_status, Status}} -> ?assertEqual(0, Status)
    after 5000 ->
        ?assert(false)
    end.

wait_python_ready_line(Port, _Line) ->
    wait_python_ready(Port).

wait_python(Port) ->
    receive
        {Port, {data, {eol, _Line}}} -> wait_python(Port);
        {Port, {exit_status, 0}} -> ok;
        {Port, {exit_status, Status}} -> ?assertEqual(0, Status)
    after 5000 ->
        ?assert(false)
    end.

python_peer_code() ->
    "import sys, time, zmq\n"
    "mode, ep = sys.argv[1], sys.argv[2]\n"
    "extra = [a.encode('ascii') for a in sys.argv[3:]]\n"
    "ctx = zmq.Context()\n"
    "def sock(t):\n"
    "    s = ctx.socket(t)\n"
    "    s.setsockopt(zmq.LINGER, 0)\n"
    "    return s\n"
    "try:\n"
    "    if mode == 'push':\n"
    "        s = sock(zmq.PUSH); s.connect(ep); time.sleep(0.05); s.send(b'from-pyzmq'); s.close()\n"
    "    elif mode == 'pull':\n"
    "        s = sock(zmq.PULL); s.connect(ep); print('READY', flush=True); assert s.recv() == b'from-omq'; s.close()\n"
    "    elif mode == 'req':\n"
    "        s = sock(zmq.REQ); s.connect(ep); s.send(b'ping'); assert s.recv() == b'pong'; s.close()\n"
    "    elif mode == 'rep':\n"
    "        s = sock(zmq.REP); s.connect(ep); print('READY', flush=True); assert s.recv() == b'ping'; s.send(b'pong'); s.close()\n"
    "    elif mode == 'dealer':\n"
    "        s = sock(zmq.DEALER); s.setsockopt(zmq.IDENTITY, b'D'); s.connect(ep); s.send(b'hi'); assert s.recv() == b'back'; s.close()\n"
    "    elif mode == 'sub':\n"
    "        s = sock(zmq.SUB); s.setsockopt(zmq.SUBSCRIBE, b'topic'); s.connect(ep); print('READY', flush=True); assert s.recv() == b'topic from-omq'; s.close()\n"
    "    elif mode == 'pub':\n"
    "        s = sock(zmq.PUB); s.connect(ep); print('READY', flush=True); time.sleep(0.3); s.send(b'topic from-pyzmq'); s.close()\n"
    "    elif mode == 'pair':\n"
    "        s = sock(zmq.PAIR); s.connect(ep); s.send(b'from-pyzmq'); assert s.recv() == b'from-omq'; s.close()\n"
    "    elif mode == 'xsub':\n"
    "        s = sock(zmq.XSUB); s.connect(ep); time.sleep(0.05); s.send(b'\\x01topic'); print('READY', flush=True); assert s.recv() == b'topic from-omq'; s.close()\n"
    "    elif mode == 'xpub':\n"
    "        s = sock(zmq.XPUB); s.connect(ep); print('READY', flush=True); assert s.recv() == b'\\x01topic'; s.send(b'topic from-pyzmq'); s.close()\n"
    "    elif mode == 'curve_push':\n"
    "        s = sock(zmq.PUSH); s.curve_publickey, s.curve_secretkey, s.curve_serverkey = extra; s.connect(ep); time.sleep(0.05); s.send(b'from-pyzmq-curve'); s.close()\n"
    "    elif mode == 'curve_pull_server':\n"
    "        s = sock(zmq.PULL); s.curve_server = 1; s.curve_publickey, s.curve_secretkey = extra; s.bind(ep); print('READY', flush=True); assert s.recv() == b'from-omq-curve'; s.close()\n"
    "    else:\n"
    "        raise SystemExit('bad mode: ' + mode)\n"
    "finally:\n"
    "    ctx.term()\n".
