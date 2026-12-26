# frozen_string_literal: true

require "minitest/autorun"
require "timeout"
require "omq/rs"

Warning[:experimental] = false

module SocketTestHelpers
  def socket(type, **options)
    value = OMQ.rs(type, linger: 0, **options)
    (@sockets ||= []) << value
    value
  end

  def teardown
    @sockets&.reverse_each(&:close)
  end

  def tcp_endpoint(bound)
    bound.bind("tcp://127.0.0.1:0")
  end

  # Starts two threads that run the block and stop right before they wait.
  # Returns a callable for each that lets it go on and returns its result.
  def waiting_threads(socket)
    waiting = Queue.new
    socket.define_singleton_method(:wait_for) do |*args|
      gate = Thread.current[:gate]
      unless gate.closed?
        waiting << true
        gate.pop
      end
      super(*args)
    end
    2.times.map do
      gate = Queue.new
      thread = Thread.new do
        Thread.current.report_on_exception = false
        Thread.current[:gate] = gate
        yield
      end
      waiting.pop
      lambda do
        gate.close
        thread.value
      end
    end
  end
end

class Minitest::Test
  include SocketTestHelpers
end
