const assert = require("node:assert/strict");
const { execFile } = require("node:child_process");
const path = require("node:path");
const test = require("node:test");
const { promisify } = require("node:util");

const { Context, Dealer, Pull, Push, Router } = require("../dist");
const { delay, freeTcpEndpoint } = require("./support");
const execFileAsync = promisify(execFile);

test("initial DNS failures reject bind and connect", { timeout: 20000 }, async () => {
  const pull = new Pull({ linger: 0 });
  const push = new Push({ linger: 0 });
  try {
    await assert.rejects(pull.bind("tcp://omq-no-such-host.invalid:0"), /resolv|lookup|no such host/i);
    await assert.rejects(push.connect("tcp://omq-no-such-host.invalid:5555"), /resolv|lookup|no such host/i);
  } finally {
    push.close();
    pull.close();
  }
});

test("close rejects pending recv", async () => {
  const pull = new Pull();
  const pending = pull.recv();
  setTimeout(() => pull.close(), 25);
  await assert.rejects(pending, /closed/);
});

test("abort signal rejects pending recv", async () => {
  const pull = new Pull();
  try {
    await assert.rejects(pull.recv({ signal: AbortSignal.timeout(25) }), { name: "AbortError" });
  } finally {
    pull.close();
  }
});

test("aborted recv takes no message", async () => {
  const pull = new Pull();
  const push = new Push({ linger: 0 });
  try {
    push.connect(await pull.bind("inproc://aborted-recvs"));
    const received = [];
    for (let i = 0; i < 2000; i++) {
      const controller = new AbortController();
      const pending = pull.recv({ signal: controller.signal });
      push.sendSync(String(i));
      if (i % 3 > 0) await new Promise((resolve) => setImmediate(resolve));
      if (i % 3 > 1) await new Promise((resolve) => setImmediate(resolve));
      controller.abort();
      const message = await pending.catch((error) => {
        assert.equal(error.name, "AbortError");
        return null;
      });
      if (message !== null) received.push(message.string());
    }
    while (received.length < 2000) {
      received.push((await pull.recv({ signal: AbortSignal.timeout(5000) })).string());
    }
    assert.deepEqual(received, Array.from({ length: 2000 }, (_, i) => String(i)));
  } finally {
    push.close();
    pull.close();
  }
});

for (const receive of ["recv", "tryRecv", "recvSync"]) {
  test(`${receive} leaves messages to a recv that waits`, async () => {
    const pull = new Pull();
    const push = new Push({ linger: 0 });
    try {
      push.connect(await pull.bind(`inproc://waiting-recv-${receive}`));
      for (let round = 0; round < 50; round++) {
        const waiting = pull.recv({ signal: AbortSignal.timeout(5000) });
        for (const body of ["a", "b", "c"]) push.sendSync(body);
        const received = [await pull[receive](), await waiting];
        while (received.length < 3) received.push(await pull.recv());
        assert.deepEqual(received.map((message) => message?.string()).sort(), ["a", "b", "c"]);
      }
    } finally {
      push.close();
      pull.close();
    }
  });
}

test("pending recv does not spin event loop", async () => {
  const pull = new Pull();
  try {
    const started = process.cpuUsage();
    await assert.rejects(pull.recv({ signal: AbortSignal.timeout(250) }), { name: "AbortError" });
    const used = process.cpuUsage(started);
    const cpuMs = (used.user + used.system) / 1000;
    assert.ok(cpuMs < 60, `CPU time ${cpuMs.toFixed(1)}ms during idle recv`);
  } finally {
    pull.close();
  }
});

test("pending send does not block the event loop", async () => {
  const push = new Push();
  const pending = push.send("blocked");
  const winner = await Promise.race([
    pending.then(() => "send"),
    new Promise((resolve) => setTimeout(() => resolve("timer"), 25)),
  ]);
  assert.equal(winner, "timer");
  push.close();
  await assert.rejects(pending, /closed/);
});

test("pending send resumes after a peer connects", async () => {
  const push = new Push();
  const pull = new Pull();
  try {
    const endpoint = await push.bind("tcp://127.0.0.1:0");
    const pending = push.send("queued");
    const winner = await Promise.race([
      pending.then(() => "send"),
      new Promise((resolve) => setTimeout(() => resolve("timer"), 25)),
    ]);
    assert.equal(winner, "timer");

    await pull.connect(endpoint);
    pull.waitConnectedSync(1, 2000);
    await pending;
    assert.equal((await pull.recv()).string(), "queued");
  } finally {
    pull.close();
    push.close();
  }
});

test("sends that wait keep the order of the calls", async () => {
  const push = new Push({ sendHighWaterMark: 5 });
  const pull = new Pull({ receiveHighWaterMark: 5 });
  const sends = [];
  const send = (count) => {
    for (let i = 0; i < count; i++) sends.push(push.send(String(sends.length)));
  };
  try {
    const endpoint = await push.bind("tcp://127.0.0.1:0");
    send(1000);
    await pull.connect(endpoint);
    for (let i = 0; i < 100; i++) {
      await delay(0);
      send(50);
    }
    for (let i = 0; i < sends.length; i++) {
      assert.equal((await pull.recv({ signal: AbortSignal.timeout(5000) })).string(), String(i));
    }
    await Promise.all(sends);
  } finally {
    pull.close();
    push.close();
    await Promise.allSettled(sends);
  }
});

test("sendSync follows the sends that wait", async () => {
  const push = new Push();
  const pull = new Pull();
  try {
    const endpoint = await push.bind("tcp://127.0.0.1:0");
    const sends = [];
    for (let i = 0; i < 300; i++) sends.push(push.send(String(i)));
    await pull.connect(endpoint);
    push.sendSync("last");
    await Promise.all(sends);
    for (let i = 0; i < 300; i++) assert.equal((await pull.recv()).string(), String(i));
    assert.equal((await pull.recv()).string(), "last");
  } finally {
    pull.close();
    push.close();
  }
});

test("a send that waits for one peer does not hold up another", async () => {
  const router = new Router({ routerMandatory: true, sendHighWaterMark: 1 });
  const slow = new Dealer({ identity: "slow", receiveHighWaterMark: 1 });
  const fast = new Dealer({ identity: "fast" });
  const sends = [];
  try {
    const endpoint = await router.bind("tcp://127.0.0.1:0");
    for (const dealer of [slow, fast]) {
      await dealer.connect(endpoint);
      await dealer.send("hello");
      await router.recv();
    }
    const body = "x".repeat(1 << 20);
    let waits = false;
    while (!waits) {
      const send = router.send(["slow", body]);
      sends.push(send);
      waits = await Promise.race([
        send.then(() => false),
        new Promise((resolve) => setTimeout(() => resolve(true), 50)),
      ]);
    }
    await router.send(["fast", "through"]);
    assert.equal((await fast.recv({ signal: AbortSignal.timeout(5000) })).string(), "through");
  } finally {
    router.close();
    slow.close();
    fast.close();
    await Promise.allSettled(sends);
  }
});

test("async recv does not exhaust the libuv worker pool", async () => {
  const dist = path.resolve(__dirname, "../dist");
  const script = `
    const { Context, Pull, Push } = require(${JSON.stringify(dist)});

    (async () => {
      const context = new Context();
      const pulls = [];
      const pushes = [];
      for (let index = 0; index < 5; index++) {
        const pull = new Pull({}, context);
        const push = new Push({}, context);
        const endpoint = \`inproc://node-worker-pool-\${process.pid}-\${index}\`;
        await pull.bind(endpoint);
        await push.connect(endpoint);
        push.waitConnectedSync(1, 2000);
        pulls.push(pull);
        pushes.push(push);
      }

      const pending = pulls.map((pull) => pull.recv());
      await pushes[4].send("ready");
      const message = await Promise.race([
        pending[4],
        new Promise((_, reject) => setTimeout(() => reject(new Error("fifth recv starved")), 500)),
      ]);
      if (message.string() !== "ready") throw new Error("unexpected message");
      process.exit(0);
    })().catch((error) => {
      console.error(error);
      process.exit(1);
    });
  `;

  await execFileAsync(process.execPath, ["-e", script], {
    env: { ...process.env, UV_THREADPOOL_SIZE: "4" },
    timeout: 3000,
  });
});

test("async recv wakes with many TCP sockets", async () => {
  const context = new Context();
  const pulls = [];
  const pushes = [];
  const controllers = [];
  let pending = [];
  try {
    for (let index = 0; index < 12; index++) {
      const pull = new Pull({}, context);
      const push = new Push({}, context);
      const endpoint = await pull.bind("tcp://127.0.0.1:0");
      await push.connect(endpoint);
      push.waitConnectedSync(1, 2000);
      pulls.push(pull);
      pushes.push(push);
    }

    pending = pulls.map((pull) => {
      const controller = new AbortController();
      controllers.push(controller);
      return pull.recv({ signal: controller.signal });
    });
    await pushes[11].send("ready");
    const message = await Promise.race([
      pending[11],
      new Promise((_, reject) => setTimeout(() => reject(new Error("TCP recv starved")), 1000)),
    ]);
    assert.equal(message.string(), "ready");
  } finally {
    for (const controller of controllers) controller.abort();
    await Promise.allSettled(pending);
    for (const push of pushes) push.close();
    for (const pull of pulls) pull.close();
    context.close();
  }
});

test("dispose hooks close resources", () => {
  const context = new Context();
  const pull = new Pull({}, context);
  pull[Symbol.dispose]();
  assert.throws(() => pull.tryRecv(), /closed/);
  context[Symbol.dispose]();
  assert.throws(() => context.shareKey(), /closed/);
});

test("context close closes live sockets", () => {
  const context = new Context();
  const pull = new Pull({}, context);
  context.close();
  assert.throws(() => pull.tryRecv(), /closed/);
  assert.doesNotThrow(() => pull.close());
});

test("context close rejects pending recv", async () => {
  const context = new Context();
  const pull = new Pull({}, context);
  const pending = pull.recv();
  setTimeout(() => context.close(), 25);
  await assert.rejects(pending, /closed/);
  assert.throws(() => pull.tryRecv(), /closed/);
  assert.doesNotThrow(() => pull.close());
});

test("async iterator exits on close", async () => {
  const pull = new Pull();
  const seen = [];
  const done = (async () => {
    for await (const msg of pull) {
      seen.push(msg);
    }
  })();
  setTimeout(() => pull.close(), 25);
  await done;
  assert.deepEqual(seen, []);
});

// Runs `script` with a function `abandon` that drops an open socket which has
// a message left for `endpoint`, and waits until it is collected.
function abandoning(endpoint, script) {
  const prelude = `
    const { Context, Pull, Push } = require(${JSON.stringify(require.resolve("../dist"))});
    const context = new Context();
    async function abandon() {
      (() => {
        const push = new Push({ lingerMs: -1 }, context);
        push.connect(${JSON.stringify(endpoint)});
        push.sendSync(Buffer.alloc(1 << 20, "x"));
      })();
      for (let i = 0; i < 10; i++) {
        gc();
        await new Promise((resolve) => setImmediate(resolve));
      }
    }
  `;
  return execFileAsync(process.execPath, ["--expose-gc", "-e", `${prelude}(async () => {${script}})()`], {
    timeout: 10_000,
  });
}

test("a collected socket sends what is left without blocking the event loop", async () => {
  const endpoint = await freeTcpEndpoint();
  const { stdout } = await abandoning(endpoint, `
    await abandon();
    const other = new Context();
    const pull = new Pull({}, other);
    await pull.bind("${endpoint}");
    console.log((await pull.recv()).string().length);
  `);
  assert.equal(stdout.trim(), String(1 << 20));
});

test("contexts and processes end after their collected sockets", async () => {
  const context = new Context();
  const pull = new Pull({}, context);
  try {
    const endpoint = await pull.bind("tcp://127.0.0.1:0");
    for (const script of ["await abandon();", "await abandon(); context.close(); process.exit();"]) {
      await abandoning(endpoint, script);
      const messages = pull.recvManySync(1, 2000);
      assert.equal(messages.length, 1, `lost the message: ${script}`);
    }
  } finally {
    pull.close();
    context.close();
  }
});
