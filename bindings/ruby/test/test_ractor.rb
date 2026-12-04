# frozen_string_literal: true

require_relative "test_helper"

class RactorTest < Minitest::Spec
  describe "Ractor" do
    before do
      skip "Ruby 4.0+ Ractor API required" if Gem::Version.new(RUBY_VERSION) < Gem::Version.new("4.0")
      skip "Ractor API required" unless defined?(Ractor)
    end

    it "builds a socket inside a Ractor" do
      result = Ractor.new do
        OMQ.rs(:pull, linger: 0).close
        :ok
      end.value

      assert_equal :ok, result
    end

    it "configures I/O threads inside a Ractor" do
      expected = OMQ::Rust.io_threads
      result = Ractor.new do
        current = OMQ::Rust.io_threads
        OMQ::Rust.io_threads = current
        OMQ::Rust.io_threads
      end.value

      assert_equal expected, result
    end

    it "runs REQ/REP over TCP with a socket owned by a Ractor" do
      rep = socket(:rep, recv_timeout: 2)
      endpoint = tcp_endpoint(rep)
      worker = Ractor.new(endpoint) do |address|
        req = OMQ.rs(:req, linger: 0, recv_timeout: 2)
        req.connect(address).wait_for_peer(timeout: 2)
        req << "from-ractor"
        response = req.recv
        req.close
        response
      end

      assert_equal ["from-ractor"], rep.recv
      rep << "from-main"
      assert_equal ["from-main"], worker.value
    end

    it "runs REQ/REP over inproc across Ractors" do
      rep = socket(:rep, recv_timeout: 2)
      endpoint = "inproc://omq-rs-ractor-#{object_id}"
      rep.bind(endpoint)
      worker = Ractor.new(endpoint) do |address|
        req = OMQ.rs(:req, linger: 0, recv_timeout: 2)
        req.connect(address).wait_for_peer(timeout: 2)
        req << "inproc-ractor"
        response = req.recv
        req.close
        response
      end

      assert_equal ["inproc-ractor"], rep.recv
      rep << "inproc-main"
      assert_equal ["inproc-main"], worker.value
    end

    it "shares the runtime between concurrent Ractors" do
      server = socket(:server, recv_timeout: 2)
      endpoint = tcp_endpoint(server)
      workers = 4.times.map do |id|
        Ractor.new(endpoint, id) do |address, worker_id|
          client = OMQ.rs(:client, linger: 0, recv_timeout: 2)
          client.connect(address).wait_for_peer(timeout: 2)
          client << worker_id.to_s
          response = client.recv.fetch(0)
          client.close
          response
        end
      end

      4.times do
        routing_id, worker_id = server.recv
        server.send(routing_id, "ack-#{worker_id}")
      end

      assert_equal %w[ack-0 ack-1 ack-2 ack-3], workers.map(&:value).sort
    end
  end
end
