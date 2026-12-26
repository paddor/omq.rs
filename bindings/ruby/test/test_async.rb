# frozen_string_literal: true

require_relative "test_helper"
require "async"
require "socket"

class FiberSchedulerTest < Minitest::Spec
  describe "Fiber scheduler" do
    before do
      skip "Fiber.scheduler unavailable" unless Fiber.respond_to?(:scheduler)
    end

    it "yields to another fiber while receiving" do
      Async do |task|
        pull = socket(:pull, recv_timeout: 2)
        endpoint = tcp_endpoint(pull)
        push = socket(:push)
        push.connect(endpoint).wait_for_peer(timeout: 2)

        task.async do
          sleep 0.02
          push << "from-fiber"
        end

        assert_equal ["from-fiber"], pull.recv
      end.wait
    end

    # As when a name server takes its time to answer.
    it "yields to another fiber while binding and connecting" do
      Async do |task|
        pair = socket(:pair)
        pair.monitor
        native = pair.instance_variable_get(:@native)
        looked_up = Queue.new
        answers = []
        %i[bind connect].each do |call|
          native.define_singleton_method(call) do |endpoint|
            answers << Fiber.blocking { looked_up.pop(timeout: 2) }
            super(endpoint)
          end
          opening = task.async { pair.public_send(call, "inproc://ruby-beside-fibers-#{call}") }
          looked_up << call
          opening.wait
        end

        assert_equal %i[bind connect], answers
        assert_raises(ArgumentError) { pair.connect("nowhere") }
      end.wait
    end

    it "ends the receives of other fibers on close" do
      Async do |task|
        pull = socket(:pull)
        pull.bind("inproc://ruby-close-fibers")
        receivers = 2.times.map do
          task.async do
            Async::Task.current.with_timeout(2) { pull.recv }
          rescue IOError, Async::TimeoutError => error
            error
          end
        end
        # The native socket is gone before the scheduler polls again.
        pull.define_singleton_method(:wait_for_close) do |fd|
          Fiber.blocking { sleep 0.05 }
          super(fd)
        end

        pull.close

        assert_equal ["socket closed"] * 2, receivers.map { |receiver| receiver.wait.message }
      end.wait
    end

    # A close lingers until the peer has read everything and closed its side.
    # A peer running as a fiber on the same thread can only do that while the
    # close yields to it.
    it "yields on close to a peer fiber that reads to EOF" do
      Async do |task|
        server = TCPServer.new("127.0.0.1", 0)
        received = task.async do
          client = server.accept
          client.write(zmtp_greeting + zmtp_ready("PULL"))
          data = +""
          loop { data << client.readpartial(65_536) }
        rescue EOFError
          data
        ensure
          client&.close
        end

        push = socket(:push, linger: 5)
        push.connect("tcp://127.0.0.1:#{server.local_address.ip_port}").wait_for_peer(timeout: 2)
        100.times { |i| push << "message-#{i}" }

        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        push.close
        elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started

        assert_operator elapsed, :<, 2
        assert_includes received.wait, "message-99"
      ensure
        server&.close
      end.wait
    end

    it "serves several sockets waiting in fibers" do
      Async do |task|
        pairs = 3.times.map do
          pull = socket(:pull, recv_timeout: 2)
          endpoint = tcp_endpoint(pull)
          push = socket(:push)
          push.connect(endpoint).wait_for_peer(timeout: 2)
          [push, pull]
        end

        readers = pairs.map do |_push, pull|
          task.async { pull.recv }
        end
        pairs.each_with_index { |(push, _pull), index| push << "message-#{index}" }

        assert_equal 3.times.map { |index| ["message-#{index}"] }, readers.map(&:wait)
      end.wait
    end

    it "accepts a CURVE client on the allowlist in a fiber" do
      Async do
        server, client, client_public = curve_pair(:pull, :push)
        server.set_curve_auth([client_public])
        endpoint = tcp_endpoint(server)
        client.connect(endpoint).wait_for_peer(timeout: 2)

        client << "allowed"
        assert_equal ["allowed"], server.recv
      end.wait
    end

    it "asks a CURVE auth callback in a fiber" do
      Async do
        server, client, client_public = curve_pair(:pull, :push)
        server.set_curve_auth { |peer| peer.public_key == client_public }
        endpoint = tcp_endpoint(server)
        client.connect(endpoint).wait_for_peer(timeout: 2)

        client << "allowed"
        assert_equal ["allowed"], server.recv
      end.wait
    end

    it "passes the peer identity to a CURVE auth callback in a fiber" do
      Async do
        captured = []
        server, client, client_public = curve_pair(:router, :dealer, identity: "async-client")
        server.set_curve_auth do |peer|
          captured << peer.identity
          peer.public_key == client_public && peer.identity == "async-client"
        end
        endpoint = tcp_endpoint(server)
        client.connect(endpoint).wait_for_peer(timeout: 2)

        client << "probe"
        assert_equal ["async-client", "probe"], server.recv
        assert_equal ["async-client"], captured
      end.wait
    end

    private

    # ZMTP 3.1 greeting for the NULL mechanism, as a client.
    def zmtp_greeting
      "\xFF#{"\x00" * 8}\x7F\x03\x01".b + "NULL".ljust(20, "\x00") + "\x00" * 32
    end

    # ZMTP READY command announcing `socket_type`.
    def zmtp_ready(socket_type)
      body = "\x05READY\x0BSocket-Type".b + [socket_type.bytesize].pack("N") + socket_type
      [0x04, body.bytesize].pack("CC") + body
    end

    def curve_pair(server_type, client_type, identity: nil)
      server_public, server_secret = OMQ::Rust.curve_keypair
      client_public, client_secret = OMQ::Rust.curve_keypair
      server = socket(
        server_type,
        recv_timeout: 2,
        curve_server: true,
        curve_publickey: server_public,
        curve_secretkey: server_secret,
      )
      client = socket(
        client_type,
        recv_timeout: 2,
        identity: identity,
        curve_serverkey: server_public,
        curve_publickey: client_public,
        curve_secretkey: client_secret,
      )
      [server, client, client_public]
    end
  end
end
