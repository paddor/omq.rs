# frozen_string_literal: true

require_relative "test_helper"

class PatternsTest < Minitest::Spec
  describe "socket patterns" do
    it "runs PUSH/PULL with single and multipart messages" do
      pull = socket(:pull, recv_timeout: 2)
      endpoint = tcp_endpoint(pull)
      push = socket(:push)
      push.connect(endpoint).wait_for_peer(timeout: 2)
      assert_same push, push.wait_for_peer(timeout: 0)

      push << "one"
      push.send("two", "three")

      assert_equal ["one"], pull.recv
      assert_equal ["two", "three"], pull.recv
    end

    it "keeps only the latest message with conflate" do
      %w[tcp://127.0.0.1:0 inproc://conflate-latest].each do |address|
        pull = socket(:pull, conflate: true, recv_timeout: 2)
        endpoint = pull.bind(address)
        push = socket(:push)
        push.connect(endpoint).wait_for_peer(timeout: 2)

        100.times do |number|
          push << number.to_s
          # Each message arrives on its own.
          sleep 0.001
        end
        sleep 0.2

        received = [pull.recv.first]
        received << pull.recv.first until received.last == "99"
        assert_operator received.size, :<, 5, "#{address} kept #{received}"
      end
    end

    it "keeps the latest message of each peer with conflate" do
      pull = socket(:pull, conflate: true, recv_timeout: 2)
      endpoint = tcp_endpoint(pull)
      pushes = 3.times.map { socket(:push) }
      pushes.each { |push| push.connect(endpoint).wait_for_peer(timeout: 2) }
      pushes.each_with_index do |push, index|
        3.times { |number| push << "#{index}:#{number}" }
      end

      waiting = %w[0:2 1:2 2:2]
      waiting.delete(pull.recv.first) until waiting.empty?
      assert_nil pull.try_recv
    end

    it "runs REQ/REP" do
      rep = socket(:rep, recv_timeout: 2)
      endpoint = tcp_endpoint(rep)
      req = socket(:req, recv_timeout: 2)
      req.connect(endpoint).wait_for_peer(timeout: 2)

      req << "question"
      assert_equal ["question"], rep.recv
      rep << "answer"
      assert_equal ["answer"], req.recv
    end

    it "enforces REQ/REP alternation" do
      req = socket(:req)
      rep = socket(:rep)

      assert req.try_send("first")
      assert_raises(RuntimeError) { req.try_send("second") }
      assert_raises(RuntimeError) { rep.try_send("early") }
    end

    it "asks another server on REQ after its server has left" do
      first, second = 2.times.map { socket(:rep, recv_timeout: 5) }
      req = socket(:req, recv_timeout: 5)
      endpoint = tcp_endpoint(first)
      req.connect(endpoint) << "question"
      assert_equal ["question"], first.recv
      assert_raises(RuntimeError) { req << "too early" }

      first.close
      req.disconnect(endpoint).connect(tcp_endpoint(second))
      Timeout.timeout(5) do
        req << "again"
      rescue RuntimeError
        sleep 0.01
        retry
      end
      assert_equal ["again"], second.recv
      second << "answer"
      assert_equal ["answer"], req.recv
    end

    it "keeps an unanswered request's route when REP prefetches" do
      rep = socket(:rep, recv_timeout: 2)
      endpoint = tcp_endpoint(rep)
      first = socket(:req, recv_timeout: 2)
      second = socket(:req, recv_timeout: 2)
      [first, second].each { |client| client.connect(endpoint).wait_for_peer(timeout: 2) }

      first << "first"
      rep.wait_readable(timeout: 2)
      assert_equal ["first"], rep.recv
      second << "second"
      rep.wait_readable(timeout: 2)

      rep << "first-reply"
      assert_equal ["first-reply"], first.recv
      assert_equal ["second"], rep.recv
      rep << "second-reply"
      assert_equal ["second-reply"], second.recv
    end

    it "claims the reply route before the next REP receive" do
      rep = socket(:rep, recv_timeout: 2)
      endpoint = tcp_endpoint(rep)
      clients = 3.times.map { socket(:req, recv_timeout: 2) }
      clients.each { |client| client.connect(endpoint).wait_for_peer(timeout: 2) }

      30.times do |round|
        clients.each_with_index { |client, index| client << "#{round}:#{index}" }
        clients.length.times do
          request = rep.recv
          rep.send(request)
        end
        clients.each_with_index do |client, index|
          assert_equal ["#{round}:#{index}"], client.recv
        end
      end
    end

    it "discards envelopes without a body on REP" do
      rep = socket(:rep, recv_timeout: 2)
      endpoint = tcp_endpoint(rep)
      dealer = socket(:dealer, recv_timeout: 2)
      dealer.connect(endpoint).wait_for_peer(timeout: 2)

      dealer.send("")
      dealer.send("route", "")
      dealer.send("route", "", "")
      assert_equal [""], rep.recv
      rep.send("reply")
      assert_equal ["route", "", "reply"], dealer.recv
    end

    it "drops the replies for a client that does not read them" do
      rep = socket(:rep, recv_timeout: 5, send_timeout: 0.5, send_hwm: 1, sndbuf: 65_536)
      endpoint = tcp_endpoint(rep)
      idle = socket(:dealer, recv_timeout: 5, recv_hwm: 1, rcvbuf: 65_536)
      idle.connect(endpoint).wait_for_peer(timeout: 2)
      32.times { |index| idle.send(index.to_s, "", "request") }
      32.times do
        assert_equal ["request"], rep.recv
        rep << "reply" * 26_000
      end

      client = socket(:req, recv_timeout: 5)
      client.connect(endpoint)
      client << "ping"
      assert_equal ["ping"], rep.recv
      rep << "pong"

      assert_equal ["pong"], client.recv
      assert_equal ["0", ""], idle.recv.first(2)
    end

    it "discards REQ replies from an unselected ROUTER" do
      req = socket(:req, identity: "requester", recv_timeout: 2)
      endpoint = tcp_endpoint(req)
      routers = 2.times.map { socket(:router, recv_timeout: 2) }
      routers.each { |router| router.connect(endpoint).wait_for_peer(timeout: 2) }
      req.send("request")
      selected = nil
      Timeout.timeout(2) do
        until selected
          selected = routers.find { |router| router.try_recv }
          Thread.pass unless selected
        end
      end
      unrelated = (routers - [selected]).first
      unrelated.send("requester", "", "unrelated")
      req.wait_readable(timeout: 2)
      assert_nil req.try_recv
      assert_raises(RuntimeError) { req.try_send("another request") }

      selected.send("requester", "", "reply")
      assert_equal ["reply"], req.recv
    end

    it "runs PUB/SUB" do
      pub = socket(:pub)
      endpoint = tcp_endpoint(pub)
      sub = socket(:sub, recv_timeout: 2)
      sub.subscribe("weather.").connect(endpoint)
      pub.wait_for_subscriber(timeout: 2)
      assert_same pub, pub.wait_for_subscriber(timeout: 0)

      pub.send("news.world", "ignored")
      pub.send("weather.ch", "sunny")

      assert_equal ["weather.ch", "sunny"], sub.recv
    end

    it "reports a prefix's first subscribe and last cancel on XPUB" do
      xpub = socket(:xpub, recv_timeout: 2)
      endpoint = tcp_endpoint(xpub)
      a = socket(:sub)
      b = socket(:sub)
      a.connect(endpoint).wait_for_peer(timeout: 2)
      b.connect(endpoint).wait_for_peer(timeout: 2)

      a.subscribe("news")
      assert_equal ["\x01news"], xpub.recv
      b.subscribe("news").subscribe("b")
      assert_equal ["\x01b"], xpub.recv
      a.unsubscribe("news")
      b.unsubscribe("news")
      assert_equal ["\x00news"], xpub.recv
    end

    it "reports every subscribe and cancel on XPUB with xpub_verboser" do
      xpub = socket(:xpub, recv_timeout: 2, xpub_verboser: true)
      endpoint = tcp_endpoint(xpub)
      a = socket(:sub)
      b = socket(:sub)
      a.connect(endpoint).wait_for_peer(timeout: 2)
      b.connect(endpoint).wait_for_peer(timeout: 2)

      a.subscribe("news")
      b.subscribe("news")
      assert_equal [["\x01news"], ["\x01news"]], [xpub.recv, xpub.recv]
      a.unsubscribe("news")
      assert_equal ["\x00news"], xpub.recv
    end

    it "routes CLIENT/SERVER replies" do
      server = socket(:server, recv_timeout: 2)
      endpoint = tcp_endpoint(server)
      client = socket(:client, recv_timeout: 2, identity: "ruby-client")
      client.connect(endpoint).wait_for_peer(timeout: 2)

      client << "request"
      routing_id, body = server.recv
      assert_instance_of Integer, routing_id
      assert_equal "request", body

      peer = server.peer_info(routing_id)
      assert_equal "ruby-client", peer[:peer_identity]
      assert_equal :client, peer[:socket_type]
      assert_equal [3, 1], peer[:zmtp_version]
      assert_match(/127\.0\.0\.1:/, peer[:peer_address])
      assert_nil server.peer_info(0xffff_ffff)

      server.send(routing_id, "reply")
      assert_equal ["reply"], client.recv
    end

    it "allows peer_info only on SERVER" do
      assert_raises(RuntimeError) { socket(:pair).peer_info(1) }
    end

    it "runs RADIO/DISH" do
      radio = socket(:radio)
      endpoint = tcp_endpoint(radio)
      dish = socket(:dish, recv_timeout: 2)
      dish.join("weather").connect(endpoint)
      radio.wait_for_subscriber(timeout: 2)

      radio.publish("news", "ignored")
      radio.publish("weather", "rain")

      assert_equal ["weather", "rain"], dish.recv
    end

    it "runs SCATTER/GATHER" do
      gather = socket(:gather, recv_timeout: 2)
      endpoint = tcp_endpoint(gather)
      scatter = socket(:scatter)
      scatter.connect(endpoint).wait_for_peer(timeout: 2)

      scatter << "work"
      assert_equal ["work"], gather.recv
      assert_raises(ArgumentError) { scatter.send("bad", "multipart") }
    end

    it "routes PEER messages by identity" do
      first = socket(:peer, identity: "first", recv_timeout: 2)
      endpoint = tcp_endpoint(first)
      second = socket(:peer, identity: "second", recv_timeout: 2)
      second.connect(endpoint).wait_for_peer(timeout: 2)

      second.send("first", "hello")
      assert_equal ["second", "hello"], first.recv

      first.send("second", "reply")
      assert_equal ["first", "reply"], second.recv
    end

    it "sends over inproc" do
      pull = socket(:pull, recv_timeout: 2)
      pull.bind("inproc://omq-rs-test-#{object_id}")
      push = socket(:push)
      push.connect("inproc://omq-rs-test-#{object_id}")

      push << "local"
      assert_equal ["local"], pull.recv
    end

    it "try-sends and try-receives" do
      pull = socket(:pull)
      endpoint = tcp_endpoint(pull)
      push = socket(:push)
      push.connect(endpoint).wait_for_peer(timeout: 2)

      assert_nil pull.try_recv
      assert push.try_send("ready")

      Timeout.timeout(2) do
        Thread.pass until (message = pull.try_recv)
        assert_equal ["ready"], message
      end
    end

    [1, 2].each do |hwm|
      it "rearms send readiness with a HWM of #{hwm}" do
        pull = socket(:pull, recv_timeout: 2, recv_hwm: hwm)
        endpoint = tcp_endpoint(pull)
        push = socket(:push, send_timeout: 2, send_hwm: hwm)
        push.connect(endpoint).wait_for_peer(timeout: 2)

        sender = Thread.new { 2_000.times { push << "message" } }
        2_000.times { assert_equal ["message"], pull.recv }

        assert sender.join(2), "sender did not finish"
      end
    end

    # Both threads find nothing, but the second one starts to wait only after
    # the first one has taken the signal.
    it "wakes every thread that waits to receive" do
      pull = socket(:pull, recv_timeout: 2)
      endpoint = tcp_endpoint(pull)
      push = socket(:push)
      push.connect(endpoint).wait_for_peer(timeout: 2)
      first, second = waiting_threads(pull) { pull.recv }

      push << "0" << "1"
      # Lets both signals arrive. Too short a wait only hides a lost one.
      sleep 0.1

      assert_equal [["0"], ["1"]], [first.call, second.call]
    end

    it "wakes every thread that waits to send" do
      push = socket(:push, send_timeout: 1, send_hwm: 1)
      endpoint = tcp_endpoint(push)
      queued = 0
      assert_raises(IO::TimeoutError) { loop { push << "queued"; queued += 1 } }
      first, second = waiting_threads(push) { push << "late" }

      pull = socket(:pull, recv_timeout: 2)
      pull.connect(endpoint)
      queued.times { assert_equal ["queued"], pull.recv }

      first.call
      second.call
      2.times { assert_equal ["late"], pull.recv }
    end

    it "leaves the signal of a message to a thread that receives it" do
      pull = socket(:pull, recv_timeout: 2)
      endpoint = tcp_endpoint(pull)
      push = socket(:push)
      push.connect(endpoint).wait_for_peer(timeout: 2)
      calls = Queue.new << -> { pull.wait_readable } << -> { pull.recv }
      first, second = waiting_threads(pull) { calls.pop.call }

      push << "message"

      assert_equal true, first.call
      assert_equal ["message"], second.call
    end

    it "wakes every thread that waits for a peer" do
      push = socket(:push)
      endpoint = tcp_endpoint(push)
      first, second = waiting_threads(push) { push.wait_for_peer(timeout: 2) }

      socket(:pull).connect(endpoint)

      assert_equal [push, push], [first.call, second.call]
    end

    it "waits for a raw peer on STREAM" do
      accepting, connecting = 2.times.map { socket(:stream) }
      connecting.connect(tcp_endpoint(accepting))

      [accepting, connecting].each { |stream| stream.wait_for_peer(timeout: 5) }
    end

    it "wakes every thread that waits for a subscriber" do
      pub = socket(:pub)
      endpoint = tcp_endpoint(pub)
      first, second = waiting_threads(pub) { pub.wait_for_subscriber(timeout: 2) }

      socket(:sub).subscribe.connect(endpoint)

      assert_equal [pub, pub], [first.call, second.call]
    end

    it "raises for a message that a mandatory ROUTER cannot route" do
      router = socket(:router, router_mandatory: true)
      dealer = socket(:dealer, identity: "known", recv_timeout: 5)
      dealer.connect(tcp_endpoint(router)).wait_for_peer(timeout: 2)
      router.wait_for_peer(timeout: 2)

      error = assert_raises(RuntimeError) { router << %w[unknown message] }
      assert_equal "no route to peer", error.message
      assert_raises(RuntimeError) { router.try_send("unknown", "message") }

      router << %w[known message]
      assert_equal ["message"], dealer.recv
    end

    it "keeps the messages of a mandatory ROUTER that wait for room" do
      router = socket(:router, router_mandatory: true, send_hwm: 1, send_timeout: 5, sndbuf: 65_536)
      dealer = socket(:dealer, identity: "slow", recv_hwm: 1, recv_timeout: 5, rcvbuf: 65_536)
      dealer.connect(tcp_endpoint(router)).wait_for_peer(timeout: 2)
      router.wait_for_peer(timeout: 2)

      sent = 0
      sent += 1 while router.try_send("slow", format("%0100000d", sent))
      sender = Thread.new { 50.times { |number| router.send("slow", (sent + number).to_s) } }

      assert_equal (0...sent + 50).to_a, Array.new(sent + 50) { dealer.recv.first.to_i }
      assert sender.join(5)
    end

    it "raises for a message that is too large for a PEER" do
      peers = %w[left right].map { |name| socket(:peer, identity: name, recv_timeout: 5) }
      peers.last.connect(tcp_endpoint(peers.first))
      peers.each { |peer| peer.wait_for_peer(timeout: 2) }

      error = assert_raises(RuntimeError) { peers.first.send("right", "x" * 17_000_000) }
      assert_match(/exceeds/, error.message)

      peers.first.send("right", "small")
      assert_equal "small", peers.last.recv.last
    end

    it "raises for a send or a receive that the pattern does not have" do
      %i[pull sub dish gather].each do |type|
        assert_raises(RuntimeError, type.to_s) { socket(type) << "message" }
      end
      %i[push pub radio scatter].each do |type|
        error = assert_raises(RuntimeError, type.to_s) { socket(type, recv_timeout: 0.2).recv }
        assert_match(/cannot receive/, error.message)
      end
    end

    it "raises for a RADIO group that is too long" do
      radio = socket(:radio)

      error = assert_raises(ArgumentError) { radio.publish("g" * 256, "message") }
      assert_match(/255 bytes/, error.message)
      assert_raises(ArgumentError) { radio.try_send("\u00fc" * 128, "message") }
      radio.publish("g" * 255, "message")
    end

    it "raises for a message without frames" do
      req = socket(:req)

      assert_raises(ArgumentError) { req << [] }
      assert req.try_send("question")
    end

    it "times out a receive" do
      pull = socket(:pull, recv_timeout: 0.02)

      assert_raises(IO::TimeoutError) { pull.recv }
    end

    it "wakes a receive on close" do
      pull = socket(:pull)
      result = Thread.new do
        pull.recv
      rescue StandardError => error
        error
      end

      sleep 0.02
      pull.close

      assert_instance_of IOError, result.value
    end

    it "interrupts wait_for_peer on close" do
      push = socket(:push)
      push.connect("tcp://127.0.0.1:1")

      waiter = Thread.new do
        push.wait_for_peer(timeout: 2)
      rescue StandardError => error
        error
      end
      sleep 0.01 until waiter.status == "sleep"
      push.close

      error = waiter.value
      assert_instance_of IOError, error
      assert_equal "socket closed", error.message
    end
  end
end
