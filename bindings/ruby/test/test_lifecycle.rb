# frozen_string_literal: true

require_relative "test_helper"

class LifecycleTest < Minitest::Spec
  describe "socket lifecycle" do
    it "finishes a close during materialization" do
      skip "TracePoint :c_call is unsupported on TruffleRuby" if RUBY_ENGINE == "truffleruby"
      script = <<~'RUBY'
        50.times do |index|
          socket = OMQ.rs(:pull, linger: 0)
          target = index.even? ? socket : socket.instance_variable_get(:@native)
          called = Queue.new
          trace = TracePoint.new(:c_call) do |event|
            called << true if event.method_id == :materialize
          end
          worker = Thread.new do
            trace.enable(target_thread: Thread.current) do
              if target.equal?(socket)
                socket.bind("inproc://close-materializing-#{index}")
              else
                target.materialize
              end
            rescue IOError, RuntimeError
              raise unless socket.closed?
            end
          end
          called.pop
          target.close
          worker.value
          raise "socket stayed open" unless socket.closed?
        end
      RUBY
      pid = Process.spawn(RbConfig.ruby, "-I", File.expand_path("../lib", __dir__),
                          "-romq/rs", "-e", script)
      _, status = Timeout.timeout(10) { Process.wait2(pid) }
      pid = nil
      assert status.success?, "close during materialization failed"
    ensure
      if pid
        Process.kill("KILL", pid)
        Process.wait(pid)
      end
    end

    it "releases file descriptors on close" do
      assert_fd_growth_at_most(2) do
        20.times { OMQ.rs(:pull, linger: 0).close }
      end
    end

    # Another file gets the number of a descriptor that the socket had.
    it "leaves threads alone that wait on other files" do
      pull = OMQ.rs(:pull, linger: 0)
      pull.bind("inproc://ruby-reused-descriptor")
      number = pull.instance_variable_get(:@recv_io).fileno
      pipes = []
      waiter = nil
      find_pipe = lambda do
        Timeout.timeout(5) do
          pipes << IO.pipe until pipes.any? { |reader, _| reader.fileno == number }
        end
        pipes.find { |reader, _| reader.fileno == number }
      end
      pull.define_singleton_method(:wait_for_close) do |fd|
        super(fd)
        reader, = find_pipe.call
        waiter = Thread.new do
          reader.wait_readable(5)
        rescue IOError => error
          error
        end
        sleep 0.01 until waiter.status == "sleep"
      end

      pull.close
      _, writer = find_pipe.call
      writer.write("x")

      assert_kind_of IO, waiter.value
    ensure
      pipes&.flatten&.each(&:close)
    end

    it "releases file descriptors on GC" do
      assert_fd_growth_at_most(2) do
        20.times { abandon_socket }
        GC.start(full_mark: true, immediate_sweep: true)
      end
    end

    it "collects sockets with queued sends while other threads run" do
      script = <<~'RUBY'
        require "socket"
        require "weakref"

        server = TCPServer.new("127.0.0.1", 0)
        port   = server.addr[1]
        server.close

        def abandon_push(port)
          push = OMQ.rs(:push, linger: 30)
          push.connect("tcp://127.0.0.1:#{port}")
          push << "queued"
          WeakRef.new(push.instance_variable_get(:@native))
        end

        allocator = Thread.new { loop { Array.new(8) { +"x" } } }
        refs      = Array.new(20) { abandon_push(port) }
        5.times { GC.start(full_mark: true, immediate_sweep: true) }
        allocator.kill
        raise "no socket was collected" if refs.all?(&:weakref_alive?)
      RUBY
      pid = Process.spawn(RbConfig.ruby, "-I", File.expand_path("../lib", __dir__),
                          "-romq/rs", "-e", script)
      _, status = Timeout.timeout(10) { Process.wait2(pid) }
      pid = nil
      assert status.success?, "collecting lingering sockets failed: #{status.inspect}"
    ensure
      if pid
        Process.kill("KILL", pid)
        Process.wait(pid)
      end
    end

    it "stops CURVE callback workers on close" do
      workers = []
      10.times do
        public_key, secret_key = OMQ::Rust.curve_keypair
        socket = OMQ.rs(
          :pull,
          linger: 0,
          curve_server: true,
          curve_publickey: public_key,
          curve_secretkey: secret_key,
        )
        before = auth_workers
        socket.set_curve_auth { true }
        created = auth_workers - before
        assert_equal 1, created.length
        workers.concat(created)
        socket.close
      end

      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 2
      while workers.any?(&:alive?) && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
        Thread.pass
      end
      assert_empty workers.select(&:alive?)
    end

    it "releases CURVE callback workers after authentication" do
      2.times do
        server_public, server_secret = OMQ::Rust.curve_keypair
        client_public, client_secret = OMQ::Rust.curve_keypair
        server = socket(
          :pull,
          recv_timeout: 2,
          curve_server: true,
          curve_publickey: server_public,
          curve_secretkey: server_secret,
        )
        client = socket(
          :push,
          curve_serverkey: server_public,
          curve_publickey: client_public,
          curve_secretkey: client_secret,
        )
        server.set_curve_auth { true }
        endpoint = tcp_endpoint(server)
        client.connect(endpoint).wait_for_peer(timeout: 2)

        client << "authenticated"
        assert_equal ["authenticated"], server.recv
        client.close
        server.close
      end
    end

    it "collects CURVE callback workers without deadlock" do
      baseline = auth_workers.length
      10.times { abandon_curve_callback_socket }

      GC.start(full_mark: true, immediate_sweep: true)
      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 2
      while auth_workers.length > baseline && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
        Thread.pass
      end
      assert_operator auth_workers.length, :<=, baseline + 1
    end

    it "drops queued sends on close(linger: 0) despite a configured linger" do
      skip "abstract namespace only on Linux" unless RbConfig::CONFIG["host_os"].include?("linux")

      endpoint = "ipc://@omq-rs-close-linger-#{$$}"
      push     = OMQ.rs(:push, linger: 30)
      push.connect(endpoint)

      push << "dropped"
      push.close(linger: 0)
      pull = OMQ.rs(:pull, linger: 0, recv_timeout: 0.5)
      pull.bind(endpoint)

      assert push.closed?
      assert_raises(IO::TimeoutError) { pull.recv }
    ensure
      pull&.close
    end

    private

    def auth_workers
      Thread.list.select { |thread| thread.name == "omq-auth" }
    end

    def abandon_socket
      OMQ.rs(:pull, linger: 0)
      nil
    end

    def abandon_curve_callback_socket
      public_key, secret_key = OMQ::Rust.curve_keypair
      socket = OMQ.rs(
        :pull,
        curve_server: true,
        curve_publickey: public_key,
        curve_secretkey: secret_key,
      )
      socket.set_curve_auth { true }
      nil
    end

    def assert_fd_growth_at_most(limit)
      OMQ.rs(:pull, linger: 0).close
      baseline = fd_count
      yield
      GC.start(full_mark: true, immediate_sweep: true)
      sleep 0.05
      growth = fd_count - baseline

      assert_operator growth, :<=, limit, "file descriptor growth: #{growth}"
    end

    def fd_count
      path = File.directory?("/proc/self/fd") ? "/proc/self/fd" : "/dev/fd"
      Dir.children(path).length
    end
  end
end
