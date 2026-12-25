# Patterns

The ZeroMQ Guide (https://zguide.zeromq.org/) is the pattern reference. OMQ
ports its main patterns to runnable Rust in
[examples/zguide/](https://github.com/paddor/omq.rs/tree/main/examples/zguide).
Read the matching example before writing a pattern from scratch.

## Choosing sockets

| Need | Sockets | Notes |
| --- | --- | --- |
| Distribute jobs to workers | PUSH -> PULL | Round-robin by message, not by job cost. Workers with full queues are skipped, but jobs already queued wait behind a slow one |
| Collect results | many PUSH -> one PULL | PULL fair-queues across senders |
| Load-balance by worker readiness | DEALER/REQ workers -> ROUTER broker | Workers send "ready"; the broker routes each job to an idle worker by identity |
| Broadcast events | PUB -> SUB | Lossy for slow or late subscribers; see SKILL.md |
| Broadcast to exact groups | RADIO -> DISH | Group match, not prefix; also over `udp://` |
| Simple RPC, one outstanding request | REQ -> REP | Strict alternation; needs Lazy Pirate for timeouts |
| RPC with many outstanding requests | DEALER -> ROUTER | Add a request ID part to match replies |
| Single-part RPC with routing IDs | CLIENT -> SERVER | SERVER replies with `Message::with_routing_id(id)` |
| Exactly two endpoints | PAIR, CHANNEL | One peer at a time; CHANNEL is single-part |
| Mesh with addressed messages | PEER | Identity routing in both directions; of each two sockets, only one connects to the other |
| Talk to plain TCP clients | STREAM | No ZMTP; you frame the bytes |

## ROUTER envelopes

- ROUTER receives `[identity, ...body]`. The identity is the peer's
  `Options::identity` if it set one, otherwise one ROUTER generated.
- To reply, send `[identity, ...body]`, or use `send_to(identity, body)`.
- A send to an identity that is not connected is dropped, unless
  `router_mandatory(true)` makes it an error.
- DEALER sends and receives the body only. REQ adds an empty delimiter part,
  which REP strips and restores; ROUTER facing REQ sees
  `[identity, "", ...body]`.
- Set a stable `Options::identity` on peers that must keep their address
  across reconnects. A new connection with the same identity replaces the
  old one, unless the two authenticated as different principals. If the old
  one came from `connect()`, it reconnects once the new one is gone.

## Reliability patterns

| Problem | Pattern | Example |
| --- | --- | --- |
| Request lost or server down | Lazy Pirate: timeout, recreate REQ, retry | `04_lazy_pirate` |
| Detect a dead publisher or peer | Application heartbeats with liveness counting | `05_heartbeat` |
| Late subscribers need current state | Last value cache, snapshot on request | `06_last_value_cache` |
| Replicated state with snapshots and updates | Clone: sequenced updates over PUB, snapshot over REQ/REP, merge by sequence | `07_clone` |
| Named services and worker pools | Majordomo broker with LRU dispatch | `08_majordomo` |
| Requests must survive restarts | Titanic: persist to disk, hand out a ticket, poll | `09_titanic` |
| Server failover | Binary Star: active/passive pair with heartbeats | `10_binary_star` |
| No broker, several servers | Freelance: failover, shotgun, or tracked | `11_freelance` |

Plain request/reply and brokers are in `01_req_rep`, pub/sub with a
forwarding proxy in `02_pub_sub`, and pipeline fan-out/fan-in in
`03_pipeline`.

## Proxies

`omq::Proxy::new(frontend, backend).run().await` forwards in both directions
and honors each socket's HWM and routing. Typical pairs: XSUB/XPUB for a
pub/sub forwarder, ROUTER/DEALER for a request broker. `proxy_steerable`
adds a control socket that accepts `PAUSE`, `RESUME`, and `TERMINATE`.

## Designing a protocol on top

- Put a protocol name and version in the first part of every message, so
  incompatible peers fail loudly.
- Keep each ordered stream on one sending task (see async.md).
- Give requests IDs; make handlers idempotent or deduplicate by ID, because
  retries resend.
- Number published updates so receivers can detect gaps and request a
  snapshot, as the Clone pattern does.
- Use heartbeats at the application level when the application must notice
  a silent peer; ZMTP heartbeats only close dead connections.
