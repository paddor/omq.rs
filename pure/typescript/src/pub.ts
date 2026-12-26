import type { SocketTypeName } from "./command.ts";
import type { PeerConnection } from "./peer_connection.ts";
import type { Message } from "./message.ts";
import { Socket, type SocketOptions } from "./socket.ts";

function prefixMatches(data: Uint8Array, prefix: Uint8Array): boolean {
  if (data.byteLength < prefix.byteLength) return false;
  for (let i = 0; i < prefix.byteLength; i++) {
    if (data[i] !== prefix[i]) return false;
  }
  return true;
}

/**
 * PUB (publish) socket. Sends messages to all connected peers whose
 * subscriptions match the message topic (first frame). Peers advertise
 * subscriptions via ZMTP SUBSCRIBE/CANCEL commands.
 */
export class Pub extends Socket {
  /** @ignore */
  protected readonly socketType: SocketTypeName = "PUB";
  /** @ignore */
  protected peerSubscriptions: Map<PeerConnection, Uint8Array[]> = new Map();

  /** Create a PUB socket. */
  constructor(opts?: SocketOptions) {
    super(opts);
  }

  /** Send a message to all peers whose subscriptions match the first frame. */
  async send(msg: Message): Promise<void> {
    const topic = msg.parts[0] || new Uint8Array(0);
    const sends: Promise<void>[] = [];
    for (const conn of this.readyConnections) {
      const subs = this.peerSubscriptions.get(conn);
      if (subs && subs.some((prefix) => prefixMatches(topic, prefix))) {
        sends.push(this.sendOnConnection(conn, msg));
      }
    }
    await Promise.all(sends);
  }

  /** @ignore */
  protected override onCommand(
    conn: PeerConnection,
    name: string,
    body: Uint8Array,
  ): void {
    this.changeSubscription(conn, name, body);
  }

  /**
   * Apply a SUBSCRIBE or CANCEL. A peer holds each prefix once, and one CANCEL
   * ends it. Returns whether the peer's subscriptions changed.
   *
   * @ignore
   */
  protected changeSubscription(
    conn: PeerConnection,
    name: string,
    prefix: Uint8Array,
  ): boolean {
    const subs = this.peerSubscriptions.get(conn) ?? [];
    const index = subs.findIndex(
      (held) =>
        held.byteLength === prefix.byteLength && prefixMatches(held, prefix),
    );
    if (name === "SUBSCRIBE" && index < 0) {
      subs.push(prefix.slice());
      this.peerSubscriptions.set(conn, subs);
      return true;
    }
    if (name === "CANCEL" && index >= 0) {
      subs.splice(index, 1);
      return true;
    }
    return false;
  }

  /** @ignore */
  protected override onConnectionClosed(conn: PeerConnection): void {
    this.peerSubscriptions.delete(conn);
    super.onConnectionClosed(conn);
  }

  /** @ignore */
  protected override onConnectionMessage(
    _conn: PeerConnection,
    _msg: Message,
  ): void {
    // PUB never receives application messages
  }
}
