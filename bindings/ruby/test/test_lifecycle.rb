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
      assert_equal "", run_script(script)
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
      assert_equal "", run_script(script)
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

    it "exits while an authenticator runs" do
      skip "TruffleRuby does not end the thread" if RUBY_ENGINE == "truffleruby"

      assert_equal "asked\n", run_script(<<~'RUBY')
        asked = Queue.new
        authenticator = lambda do |_peer|
          asked << true
          sleep
        end
        pull = OMQ.rs(:pull, plain_server: true, plain_auth: authenticator)
        push = OMQ.rs(:push, plain_username: "alice", plain_password: "secret")
        push.connect(pull.bind("tcp://127.0.0.1:0"))
        asked.pop
        puts "asked"
      RUBY
    end

    it "times out a close that waits for an authenticator" do
      asked = Queue.new
      answers = Queue.new
      authenticator = lambda do |_peer|
        asked << true
        answers.pop
      end
      pull = socket(:pull, plain_server: true, plain_auth: authenticator)
      endpoint = tcp_endpoint(pull)
      3.times do
        socket(:push, plain_username: "alice", plain_password: "secret").connect(endpoint)
      end
      asked.pop
      # Lets the other clients queue up. Too short a wait only hides that they
      # are asked, too.
      sleep 0.2

      assert_raises(Timeout::Error) { Timeout.timeout(0.1) { pull.close } }
      assert_predicate pull, :closed?
      worker = auth_workers.last
      answers.close
      worker&.join(2)
      assert_empty asked
    ensure
      answers&.close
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

    # The peer reads only once it has sent its own messages.
    it "takes messages while it lingers" do
      options = { send_hwm: 1, recv_hwm: 1, recv_timeout: 5, send_timeout: 0.2, sndbuf: 65_536, rcvbuf: 65_536 }
      closing, peer = 2.times.map { socket(:pair, **options) }
      peer.connect(tcp_endpoint(closing)).wait_for_peer(timeout: 2)
      queued = [peer, closing].map do |pair|
        count = 0
        begin
          loop { pair << "x" * 100_000; count += 1 }
        rescue IO::TimeoutError
          count
        end
      end

      closer = Thread.new { closing.close(linger: 20) }
      # More than fits into the queues that the closing socket stopped to read.
      Timeout.timeout(5) do
        20.times { sleep 0.01 until peer.try_send("x" * 100_000) }
      end

      queued.last.times { assert_equal 100_000, peer.recv.first.bytesize }
      assert closer.join(5), "the close still waits"
    end

    # The same wait as in bind and connect, where it can take as long as a name
    # server does not answer.
    it "interrupts a wait for the IO threads" do
      push = socket(:push, linger: 10)
      push.connect("ipc://@omq-rs-interrupt-#{$$}") << "queued"
      native = push.instance_variable_get(:@native)
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)

      assert_raises(Timeout::Error) { Timeout.timeout(0.1) { native.close } }

      assert_operator Process.clock_gettime(Process::CLOCK_MONOTONIC) - started, :<, 5
    end

    it "counts the linger once" do
      push = socket(:push, send_hwm: 1, send_timeout: 0.1)
      push.connect("ipc://@omq-rs-linger-once-#{$$}")
      loop { push << "queued" }
    rescue IO::TimeoutError
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      push.close(linger: 3)
      elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started

      assert_includes 2.9..5, elapsed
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

    it "raises IOError on a closed socket" do
      pair = socket(:pair)
      pair.bind("inproc://omq-rs-closed")
      pair.close

      calls = [-> { pair << "message" }, -> { pair.recv }, -> { pair.bind("inproc://omq-rs-again") }]
      calls.each do |call|
        error = assert_raises(IOError, &call)
        assert_equal "socket closed", error.message
      end
    end

    it "keeps a forked child from waking the parent" do
      skip "fork unavailable" unless Process.respond_to?(:fork)

      assert_equal "nobody\nnobody\n", run_script(<<~'RUBY')
        pub = OMQ.rs(:pub, linger: 0)
        pub.bind("tcp://127.0.0.1:0")
        Process.wait(fork {})
        %i[wait_for_peer wait_for_subscriber].each do |wait|
          pub.public_send(wait, timeout: 0.2)
          puts "somebody"
        rescue IO::TimeoutError
          puts "nobody"
        end
      RUBY
    end

    # Each step of opening a socket comes to run out of descriptors.
    it "opens a socket once there are descriptors again" do
      output = run_script(<<~RUBY)
        files = []
        pull = OMQ.rs(:pull, linger: 0)
        Process.setrlimit(:NOFILE, 64)
        begin
          loop { files << File.open(File::NULL) }
        rescue Errno::EMFILE
        end

        failed = 0
        begin
          endpoint = pull.bind("inproc://omq-rs-descriptors")
        rescue Errno::EMFILE
          failed += 1
          files.pop.close
          retry
        end
        push = OMQ.rs(:push, linger: 0)
        20.times { files.pop&.close }
        push.connect(endpoint) << "message"
        puts failed > 12, pull.recv
        loop { files << File.open(File::NULL) } rescue nil
        [push, pull].each(&:close)
        puts "closed"
      RUBY

      assert_equal %w[true message closed], output.split
    end

    it "closes the parent's sockets in a forked child" do
      skip "fork unavailable" unless Process.respond_to?(:fork)

      assert_equal <<~TEXT, run_script(<<~'RUBY')
        true
        socket closed
        socket closed
        socket closed
        ["child"]
        ["parent"]
      TEXT
        $stdout.sync = true
        pull = OMQ.rs(:pull)
        push = OMQ.rs(:push, linger: Float::INFINITY)
        push.connect(pull.bind("tcp://127.0.0.1:0")).wait_for_peer
        pull.bind("inproc://worker")
        Process.wait(fork do
          puts push.closed?
          [-> { push << "lost" }, -> { pull.recv }, -> { push.bind("tcp://127.0.0.1:0") }].each do |call|
            call.call
            puts "open"
          rescue IOError => error
            puts error.message
          end
          push.close

          pull = OMQ.rs(:pull)
          push = OMQ.rs(:push)
          push.connect(pull.bind("inproc://worker"))
          push << "child"
          p pull.recv
        end)
        push << "parent"
        p pull.recv
      RUBY
    end

    # A child crashed or not depending on where the memory of its parent lay.
    it "opens sockets in the children of several parents with IO threads" do
      skip "fork unavailable" unless Process.respond_to?(:fork)

      assert_equal "ok\n" * 12, run_script(<<~'RUBY')
        $stdout.sync = true
        OMQ::Rust.io_threads = 3
        work = lambda do |seed, count|
          $memory = Array.new(seed * 50) { |i| "x" * (100 + i * 13 % 1500) }
          pull = OMQ.rs(:pull, recv_timeout: 20)
          push = OMQ.rs(:push)
          push.connect(pull.bind("tcp://127.0.0.1:0"))
          count.times { push << "message"; pull.recv }
        end
        parents = 12.times.map do |parent|
          fork do
            work.call(parent, 1)
            sleep 0.05 # Its IO threads go to sleep.
            children = 6.times.map { |child| fork { work.call(child, 30); exit!(0) } }
            Timeout.timeout(30) { children.each { |child| Process.wait(child); $?.success? or exit!(1) } }
            print "ok\n"
            exit!(0)
          end
        end
        parents.each { |parent| Process.wait(parent) }
      RUBY
    end

    it "asks an authenticator of the parent in a forked child" do
      skip "fork unavailable" unless Process.respond_to?(:fork)

      assert_equal "alice\n[\"hello\"]\n", run_script(<<~'RUBY')
        $stdout.sync = true
        pull = OMQ.rs(:pull, plain_server: true, plain_auth: ->(peer) { puts peer.username; true })
        Process.wait(fork do
          push = OMQ.rs(:push, plain_username: "alice", plain_password: "secret")
          push.connect(pull.bind("tcp://127.0.0.1:0"))
          push << "hello"
          p pull.recv
        end)
      RUBY
    end

    private

    # Runs a script in a process of its own and returns its output.
    def run_script(script)
      library = $LOADED_FEATURES.grep(%r{/omq/rs\.rb\z}).first
      output = IO.popen([RbConfig.ruby, "-W0", "-r", "timeout", "-r", library, "-e", script], err: %i[child out], pgroup: true)
      text = Timeout.timeout(60) { output.read }
      output.close
      assert $?.success?, "script failed: #{$?.inspect} #{text}"
      text
    ensure
      if output && !output.closed?
        # With the children of the script.
        Process.kill("KILL", -output.pid)
        output.close
      end
    end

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
