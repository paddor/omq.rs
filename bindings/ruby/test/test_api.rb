# frozen_string_literal: true

require "tmpdir"
require_relative "test_helper"

class ApiTest < Minitest::Spec
  describe "OMQ::Rust API" do
    it "builds sockets through OMQ.rs and its classes" do
      assert_same OMQ::Rust, OMQ.rs
      assert_instance_of OMQ::Rust::PUSH, socket(:push)
      assert_instance_of OMQ::Rust::PULL, track(OMQ.rs::PULL.new(linger: 0))
      assert_kind_of OMQ::Rust::Socket, socket(:dealer)
    end

    it "rejects an unknown socket type" do
      error = assert_raises(ArgumentError) { OMQ.rs(:unknown) }
      assert_match(/unknown socket type/, error.message)
    end

    it "raises when the first DNS lookup fails" do
      pull = socket(:pull)
      push = socket(:push)
      Timeout.timeout(20) do
        bind_error = assert_raises(RuntimeError) { pull.bind("tcp://omq-no-such-host.invalid:0") }
        connect_error = assert_raises(RuntimeError) { push.connect("tcp://omq-no-such-host.invalid:5555") }
        assert_match(/resolv|lookup/i, bind_error.message)
        assert_match(/resolv|lookup/i, connect_error.message)
      end
    end

    it "materializes every socket class" do
      OMQ::Rust::SOCKET_TYPES.each do |type|
        klass = OMQ::Rust.const_get(type.to_s.upcase)
        instance = track(klass.new(linger: 0))

        assert_equal type, instance.socket_type
        refute instance.closed?
      end
    end

    it "closes the socket after the block" do
      yielded = nil
      result = OMQ.rs(:pull, linger: 0) do |pull|
        yielded = pull
        :done
      end

      assert_equal :done, result
      assert yielded.closed?
    end

    it "sets the I/O thread count" do
      original = OMQ::Rust.io_threads
      OMQ::Rust.io_threads = 2

      assert_equal 2, OMQ::Rust.io_threads
      assert_raises(ArgumentError) { OMQ::Rust.io_threads = 0 }
    ensure
      OMQ::Rust.io_threads = original
    end

    it "accepts the current socket options" do
      dealer = socket(
        :dealer,
        workload_profile: :latency,
        send_hwm: 10,
        recv_hwm: 11,
        recv_rate_limit: {messages_per_second: 1_000, burst: 100},
        recv_ip_rate_limit: {rate: 5_000, burst: 500},
        handshake_timeout: 2,
        max_pending_handshakes: 16,
        large_message_threshold: 65_536,
        arena_threshold: 8_192,
        transmit_slot_cap: 4 * 1024 * 1024,
        on_mute: :drop_oldest,
        reconnect_stop_conn_refused: true,
      )

      refute dealer.closed?
    end

    it "accepts part and subscription limits" do
      refute socket(:pull, max_message_parts: 16).closed?
      refute socket(:pull, max_message_parts: -1).closed?
      refute socket(:pub, max_peer_subscriptions: 0).closed?
      refute socket(:pub, max_peer_subscriptions: -1).closed?
      error = assert_raises(ArgumentError) { OMQ.rs(:pull, max_message_parts: 0) }
      assert_match(/max_message_parts/, error.message)
    end

    it "accepts TCP keepalive options" do
      refute socket(:pull, tcp_keepalive: true).closed?
      refute socket(:pull, tcp_keepalive: false).closed?
      refute socket(:pull, tcp_keepalive: nil, tcp_keepalive_idle: 30).closed?
      refute socket(:pull, tcp_keepalive: true, tcp_keepalive_idle: 30,
                           tcp_keepalive_interval: 5, tcp_keepalive_count: 3).closed?

      error = assert_raises(ArgumentError) { OMQ.rs(:pull, tcp_keepalive: true, tcp_keepalive_count: 0) }
      assert_match(/tcp_keepalive_count must be at least 1/, error.message)
      assert_raises(ArgumentError) { OMQ.rs(:pull, tcp_keepalive_idle: -1) }
      assert_raises(TypeError) { OMQ.rs(:pull, tcp_keepalive: 1) }
    end

    it "takes any HWM, with zero for no limit" do
      [0, 1_000_000_000, 4_294_967_295].each do |hwm|
        pull = track(OMQ.rs(:pull, linger: 0, recv_hwm: hwm, recv_timeout: 5))
        push = track(OMQ.rs(:push, linger: 0, send_hwm: hwm))
        endpoint = "ipc://#{Dir.tmpdir}/omq-rs-hwm-#{$$}-#{hwm}"
        push.connect(endpoint)

        # More than the queues start with, and nobody takes them out.
        5_000.times { |number| assert push.try_send(number.to_s), "full at #{number}" }
        pull.bind(endpoint)

        assert_equal (0...5_000).map(&:to_s), 5_000.times.map { pull.recv.first }
      end
    end

    it "rejects invalid and unknown options" do
      assert_raises(ArgumentError) { OMQ.rs(:pull, send_hwm: -1) }
      assert_raises(ArgumentError) { OMQ.rs(:pull, workload_profile: :fast) }
      assert_raises(ArgumentError) { OMQ.rs(:pull, recv_rate_limit: {rate: 10}) }
      assert_raises(ArgumentError) { OMQ.rs(:req, conflate: true) }
      error = assert_raises(ArgumentError) { OMQ.rs(:pull, send_hmw: 10) }
      assert_match(/unknown socket option: send_hmw/, error.message)
    end

    it "links the API documentation from the gemspec" do
      spec = Gem::Specification.load(File.expand_path("../omq-rs.gemspec", __dir__))

      assert_equal "https://www.rubydoc.info/gems/omq-rs", spec.metadata["documentation_uri"]
    end

    private

    def track(socket)
      (@sockets ||= []) << socket
      socket
    end
  end
end
