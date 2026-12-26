# frozen_string_literal: true

require_relative "test_helper"

class MonitorTest < Minitest::Spec
  describe "monitor" do
    it "reports events of a bind made after subscribing" do
      64.times do
        OMQ.rs(:pull, linger: 0) do |pull|
          monitor = pull.monitor
          endpoint = pull.bind("tcp://127.0.0.1:0")
          event = monitor.recv(timeout: 2)
          assert_equal :listening, event.fetch(:event)
          assert_equal endpoint, event.fetch(:endpoint)
        end
      end
    end

    it "reports events that were lost since nobody read them" do
      pull = socket(:pull)
      monitor = pull.monitor
      count = 0
      listen = ->(times) { times.times { pull.bind("inproc://ruby-monitor-#{count += 1}") } }

      listen.call(300)
      reported = 0
      until reported == 300
        event = monitor.recv(timeout: 2)
        reported += event.fetch(:count, 1)
        lost = event[:count] if event[:event] == :lagged
      end
      assert_operator lost, :>, 0

      listen.call(1)
      assert_equal "inproc://ruby-monitor-301", monitor.recv(timeout: 2)[:endpoint]
    end

    it "wakes a receiver for an event published after an empty poll" do
      published = false
      event = { event: :listening }
      on_poll = lambda do |events, writer, armed|
        unless published
          published = true
          events << event
          writer.write("x") if armed
        end
      end

      with_monitor_pipe(on_poll: on_poll) do |monitor|
        assert_equal event, monitor.recv(timeout: 0.05)
      end
    end

    it "keeps receiving after a stale notification" do
      event = { event: :handshake_succeeded }
      arms = 0
      on_arm = lambda do |events, writer|
        arms += 1
        events << event if arms == 2
        writer.write("x")
      end

      with_monitor_pipe(on_arm: on_arm) do |monitor|
        assert_equal event, monitor.recv(timeout: 0.05)
      end
    end

    it "keeps the receive deadline across stale notifications" do
      on_arm = ->(_events, writer) { writer.write("x") }

      with_monitor_pipe(on_arm: on_arm) do |monitor|
        assert_raises(IO::TimeoutError) { monitor.recv(timeout: 0.02) }
      end
    end

    it "wakes every thread that waits for an event" do
      pull = socket(:pull)
      first, second = waiting_threads(pull) { pull.monitor.recv(timeout: 2) }

      endpoints = 2.times.map { tcp_endpoint(pull) }
      # Lets both signals arrive. Too short a wait only hides a lost one.
      sleep 0.1

      assert_equal endpoints, [first.call, second.call].map { |event| event[:endpoint] }
    end

    private

    # Publication and pipe signaling are separate operations in the native pump.
    # Exercise their ordering through the receive API with a real readiness FD.
    def with_monitor_pipe(on_arm: nil, on_poll: nil)
      pull = socket(:pull)
      monitor = pull.monitor
      original = pull.instance_variable_get(:@native)
      reader, writer = IO.pipe
      events = []
      armed = false
      native = Object.new
      native.define_singleton_method(:closed?) { false }
      native.define_singleton_method(:monitor_waiting) { |_waiting| false }
      native.define_singleton_method(:monitor_fd) do
        armed = true
        on_arm&.call(events, writer)
        reader.fileno
      end
      native.define_singleton_method(:try_recv_monitor) do
        event = events.shift
        on_poll&.call(events, writer, armed)
        event
      end
      pull.instance_variable_set(:@native, native)
      yield monitor
    ensure
      pull&.instance_variable_set(:@native, original) if original
      reader&.close
      writer&.close
    end
  end
end
