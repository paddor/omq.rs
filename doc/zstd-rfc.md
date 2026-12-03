# ZMTP-Zstd: Zstandard-Compressed TCP Transport for ZMTP

| Field    | Value                                                          |
|----------|----------------------------------------------------------------|
| Status   | Draft                                                          |
| Upstream | [zeromq/rfc#201](https://github.com/zeromq/rfc/pull/201) (54/ZSTDTCP) |
| Editor   | Patrik Wenger                                                  |
| Scheme   | `zstd+tcp://`                                                  |
| Requires | [RFC 37/ZMTP 3.1](https://rfc.zeromq.org/spec/37/), [RFC 8878](https://datatracker.ietf.org/doc/html/rfc8878) |


## 1. Abstract

`zstd+tcp://` is a ZMTP 3.1 transport that compresses message data with
Zstandard ([RFC 8878](https://datatracker.ietf.org/doc/html/rfc8878)).
The greeting and security handshake run over TCP exactly as for
`tcp://`. After the handshake, every data part starts with a 4-byte
sentinel that selects its encoding: uncompressed, Zstandard frames, a
dictionary shipment, or an arena of several complete messages. An
optional dictionary, configured by the application or trained from early
traffic, is shipped in-band at most once per direction per connection.
Both peers select compression through the endpoint scheme. Nothing is
negotiated.

This transport is the Zstandard counterpart of
[53/LZ4TCP](lz4-rfc.md) and uses the same
arena format.


## 2. Language

The key words "MUST", "MUST NOT", "REQUIRED", "SHALL", "SHALL NOT",
"SHOULD", "SHOULD NOT", "RECOMMENDED", "MAY", and "OPTIONAL" in this
document are to be interpreted as described in
[RFC 2119](https://datatracker.ietf.org/doc/html/rfc2119).


## 3. Motivation

Many ZeroMQ deployments are limited by bandwidth: publish/subscribe
fan-out, replication between regions, telemetry over slow or metered
links. Applications that want compression today compress inside their
payload format. Both sides must agree on that format, every application
repeats the work, and small messages compress poorly on their own.

`zstd+tcp://` moves compression into the transport. Applications send
and receive plaintext. Small messages compress well because arenas
compress several queued messages together and a dictionary supplies
common byte strings up front.

### 3.1 Why a transport scheme

The endpoint URI selects compression, the same way it selects TCP or
WebSocket:

- Compression is chosen per endpoint, not per socket. One socket can
  bind `tcp://` for local peers and `zstd+tcp://` for remote peers at
  the same time.
- All peers of an endpoint use the same codec. A fan-out sender can
  compress a message once and send the same bytes to every peer that
  has the same dictionary state.
- Nothing in the transform depends on TCP. It runs on the ZMTP message
  stream after the handshake. Other stream transports can adopt it under
  a `zstd+` scheme of their own. This document defines `zstd+tcp://`
  only.

### 3.2 Why not negotiate

A negotiated option, for example a READY property, would let peers fall
back to plaintext or pick an algorithm at connect time. This
specification does not negotiate:

- Configuration is explicit. A peer that expects compression never runs
  uncompressed by accident.
- Tuning needs no negotiation. The compression level is the sender's
  choice and is not carried on the wire. Every receiver decodes every
  level, so a sender can trade CPU for size, or adapt its level frame by
  frame to link speed and CPU load, without telling its peer.
- A different algorithm is a different scheme: `zstd+tcp://` or
  `lz4+tcp://`.
- No new READY properties, commands, or negotiation states. ZMTP
  implementations that do not support this transport are unaffected.

The cost is that both peers must be configured with the same scheme
(Sec. 9.4).

### 3.3 Why Zstandard

53/LZ4TCP compresses with LZ4, which is very fast and achieves a modest
ratio. Zstandard adds entropy coding. It is the better choice when
bandwidth costs more than CPU:

- Smaller output, especially for small messages with a dictionary.
- A wide range of levels, from negative levels close to LZ4's speed to
  slow, high-ratio levels. One decoder handles all of them.
- A standard dictionary format with a Dictionary_ID, so a receiver
  detects a dictionary mismatch instead of producing wrong data.

LZ4 decompresses much faster than Zstandard. Deployments limited by CPU,
or with many receivers per sender, may prefer `lz4+tcp://`.


## 4. Goals and Non-goals

### 4.1 Goals

- Transparent: applications send and receive plaintext. Any message
  that works over `tcp://` works over `zstd+tcp://`.
- The sender decides per part or per arena whether to compress. Short
  or incompressible data goes uncompressed.
- Works with all ZMTP 3.1 socket types, multipart and single-part.
- Good ratios on small messages through arenas and an optional
  dictionary.
- Standard Zstandard frames and dictionaries (RFC 8878), so existing
  Zstandard libraries can encode and decode them.
- Bounded decoding: a receiver knows each frame's decoded size before
  it decodes the frame.
- No negotiation, no new READY properties, no new commands.

### 4.2 Non-goals

- A new security mechanism, socket type, greeting, or frame flag.
- Compressing the greeting or commands (READY, SUBSCRIBE, PING, ...).
- `inproc://`, which does not serialize messages.
- Streaming (context takeover) compression. Each part and each arena
  decodes on its own. The installed dictionary is the only shared state.
- Replacing a dictionary on a live connection. A connection carries at
  most one dictionary per direction. To change it, reconnect.
- Hiding message sizes or content from on-path observers (Sec. 10).


## 5. Terminology

| Term       | Meaning |
|------------|---------|
| Part       | The body of one ZMTP data frame. A multipart message has several parts, chained by the MORE flag. |
| Wire part  | A part as sent on the connection, after encoding. |
| Sentinel   | The first 4 bytes of a wire part. It selects the part's encoding (Sec. 6.1). |
| Frame      | One Zstandard frame (RFC 8878 Sec. 3.1.1). Not a ZMTP frame. |
| FCS        | The Frame_Content_Size field of a frame header: the frame's decoded size. |
| Dictionary | A Zstandard dictionary in the format of RFC 8878 Sec. 5. It starts with the bytes `37 A4 30 EC`. |
| Arena      | A single-part wire message that carries several complete messages (Sec. 6.6). |
| Budget     | The receiver's maximum message size, if it has one: a cap on the decoded size of one message, summed over its parts (Sec. 8). |


## 6. Encoding

### 6.1 Sentinel dispatch

After the handshake, every wire part starts with one of four sentinels:

| Sentinel (hex)         | Meaning                                      |
|------------------------|----------------------------------------------|
| `00 00 00 00`          | Uncompressed part (Sec. 6.3)                 |
| `28 B5 2F FD`          | Compressed part: Zstandard frames (Sec. 6.4) |
| `37 A4 30 EC`          | Dictionary shipment (Sec. 7)                 |
| `5A 53 54 41` (`ZSTA`) | Arena (Sec. 6.6)                             |

`28 B5 2F FD` is the Zstandard frame magic number and `37 A4 30 EC` the
Zstandard dictionary magic number, as they appear on the wire (RFC 8878
stores both little-endian: 0xFD2FB528 and 0xEC30A437).

A receiver MUST close the connection when a wire part is shorter than
4 bytes or starts with any other 4 bytes.

Dictionary shipments and arenas MUST be single-part messages. A receiver
MUST close the connection when a part of a multipart message starts
with `37 A4 30 EC` or `ZSTA`.

### 6.2 Compression level

The level is the sender's choice and is not carried on the wire. A
receiver decodes frames of every level the same way. A sender MAY
change the level from one frame to the next, for example to follow link
speed or CPU load. Implementations SHOULD let the application configure
the level. This document suggests level -1 as a default.

### 6.3 Uncompressed part

```
+-------------+-------------------+
| 00 00 00 00 | plaintext         |
| (4 bytes)   | (N - 4 bytes)     |
+-------------+-------------------+
```

`N` is the size of the wire part. The plaintext can have any content,
including leading bytes equal to a sentinel.

### 6.4 Compressed part

```
+-----------------+-----------------+-----+
| Zstandard frame | Zstandard frame | ... |
| (28 B5 2F FD..) | (28 B5 2F FD..) |     |
+-----------------+-----------------+-----+
```

The wire part is one or more Zstandard frames (RFC 8878 Sec. 3.1.1)
back to back, with no prefix or separator. The decoded part is the
concatenation of the frames' decoded contents, as for any Zstandard
data of several frames. Each frame MUST meet these rules:

1. FCS is present: Frame_Content_Size_Flag is not 0, or
   Single_Segment_Flag is set.
2. FCS is at least 1 and at most `MAX_FRAME_CONTENT` (2^30 - 1 bytes).
3. Window_Size is at most `MAX_WINDOW` (2^27 bytes). In a single-segment
   frame, Window_Size is the FCS.
4. The Dictionary_ID field follows Sec. 7.4.

The last frame ends at the last byte of the wire part. Skippable frames
and trailing bytes are not allowed. Content_Checksum is OPTIONAL in
each frame. Senders MAY omit it.

Frames decode independently, so a sender can compress the frames of
one part in parallel.

### 6.5 Sender and receiver rules

For each outgoing part, a sender:

1. MAY send any part uncompressed. It SHOULD send parts below a size
   threshold uncompressed. The RECOMMENDED thresholds are 512 bytes
   without a dictionary and 64 bytes with one.
2. MUST split a compressed part larger than `MAX_FRAME_CONTENT` bytes
   into consecutive frames of at most `MAX_FRAME_CONTENT` bytes each.
   It MAY split smaller parts too. Frame sizes are its choice.
3. SHOULD send the part uncompressed if its frames together are not
   smaller than the uncompressed wire part (plaintext size + 4).

For each incoming wire part, a receiver:

1. Closes the connection if the part is shorter than 4 bytes.
2. On `00 00 00 00`: charges `N - 4` bytes to the budget (Sec. 8) and
   returns the plaintext.
3. On `28 B5 2F FD`: decodes frames until the end of the part. For each
   frame, it:
   1. Parses the frame header. It MUST close the connection if the
      bytes do not start with the frame magic number, or if the FCS is
      absent, 0, or larger than `MAX_FRAME_CONTENT`. It MAY close the
      connection if Window_Size is larger than `MAX_WINDOW`.
   2. Charges the FCS to the budget before decoding the frame.
   3. Selects the dictionary as described in Sec. 7.4.
   4. Decodes the frame, writing at most FCS bytes. It MUST close the
      connection if the frame decodes to more or fewer bytes than the
      FCS, if a present checksum does not match, or on any other
      decoding error.

   It returns the decoded frames, concatenated.
4. On `37 A4 30 EC`: handles a dictionary shipment (Sec. 7.3).
5. On `ZSTA`: handles an arena (Sec. 6.6).
6. On any other sentinel: closes the connection.

Because the FCS bounds each frame's output, a receiver never needs a
decoding buffer larger than the FCS, whatever the Window_Size. A small
frame can declare a large FCS, so receivers SHOULD grow the output
buffer as data is decoded instead of reserving a large FCS up front.

### 6.6 Arena

An arena is a single-part wire message that carries up to 256 complete
messages:

```
+------+------+----------+--------------+--------------+------+
| ZSTA | mode | reserved | decoded_size | messages     | data |
| (4)  | (1)  | (3)      | (u32 LE, 4)  | (u32 LE, 4)  |      |
+------+------+----------+--------------+--------------+------+
```

The header is 16 bytes.

- `mode = 0`: `data` is the decoded arena. Its length MUST equal
  `decoded_size`.
- `mode = 1`: `data` is exactly one Zstandard frame that meets the
  rules of Sec. 6.4 and ends at the last byte of the wire part. Its FCS
  MUST equal `decoded_size`, and it MUST decode to exactly
  `decoded_size` bytes.

The reserved bytes MUST be zero. A receiver MUST close the connection on
any other mode or a nonzero reserved byte.

A receiver MUST check these limits before decoding and close the
connection if any is exceeded:

- `1 <= decoded_size <= 65536`.
- `1 <= messages <= 256`.
- The wire part is at most 65552 bytes (header included).

The decoded arena is a sequence of ZMTP data frames as defined in
RFC 37: a flags byte, a 1-byte size or, with the LONG flag, an 8-byte
big-endian size, then the payload. Only MORE (bit 0) and LONG (bit 1)
can be set. MORE marks a part that another part of the same message
follows. A frame with MORE clear ends its message. Payloads are
application data. They carry no sentinels.

A receiver MUST close the connection if the decoded arena contains a
frame with the COMMAND flag or a reserved flag bit, a truncated size or
payload, a last frame with MORE set, trailing bytes, more than 4096
frames, or a number of messages other than `messages`.

A receiver MUST validate the whole arena before it delivers any of its
messages. It applies its budget to each message of the arena, as for a
message received on its own (Sec. 8). It MUST deliver the messages in
order, as separate messages, and MUST NOT deliver the arena itself. It
MAY keep one decoded arena and deliver its messages one at a time. It
SHOULD apply high-water marks, fair queuing, and other per-message
policies to each message of the arena, as if the messages had arrived
on their own.

### 6.7 Arena sender rules

A sender MAY put messages that are already queued for a connection into
an arena. It MUST NOT delay a message to wait for more messages. The
RECOMMENDED target is 32 KiB of decoded data per arena. Messages that
are alone in the queue or large can use per-part encoding instead.

The sender applies its compression threshold to the decoded arena as a
whole. It SHOULD use mode 0 below the threshold, and when the frame
would not be smaller than the decoded arena. Each arena decodes on its
own, with the installed dictionary as the only shared state. The
dictionary shipment MUST precede any arena that uses the dictionary.

Batching MUST NOT change which messages a peer receives. A fan-out
sender applies subscription filters and drop policies to each message
before it builds an arena. It MAY send the same encoded arena to several
peers only if each of them is to receive exactly those messages and has
the same dictionary installed. A slow peer SHOULD NOT delay arenas for
ready peers.


## 7. Dictionary

### 7.1 Dictionary shipment

A dictionary shipment is a single-part message whose body is a Zstandard
dictionary in the format of RFC 8878 Sec. 5: magic number,
Dictionary_ID, entropy tables, then content.

```
+-------------+-------------------------------------------+
| 37 A4 30 EC | Dictionary_ID, entropy tables, content    |
| (4 bytes)   | (D - 4 bytes)                             |
+-------------+-------------------------------------------+
```

The dictionary magic number serves as the sentinel. All `D` bytes,
sentinel included, are the dictionary.

### 7.2 Constraints

- A shipment MUST be a single-part message (Sec. 6.1).
- `D` MUST be at most `MAX_DICT` (8192) bytes.
- The Dictionary_ID MUST NOT be 0 (RFC 8878 Sec. 5).
- A sender MUST ship at most one dictionary per direction per
  connection.
- A sender MUST ship the dictionary before any frame that uses it.

Raw-content dictionaries (RFC 8878 Sec. 5, without the magic number)
cannot be shipped.

### 7.3 Receiver handling

When a receiver gets a dictionary shipment, it:

1. MUST close the connection if the shipment breaks a rule of Sec. 7.2,
   or if the body is not a valid dictionary in the format of RFC 8878
   Sec. 5. It MUST NOT load the body as a raw-content dictionary.
2. Installs the dictionary for this direction of this connection.
3. Does not deliver the shipment to the application.

Dictionary shipments are not messages and are not charged to the
budget. A receiver MUST accept shipments of up to `MAX_DICT` bytes
whatever its budget.

### 7.4 Dictionary_ID in frames

- A frame compressed with the shipped dictionary MUST carry that
  dictionary's Dictionary_ID in its frame header.
- A frame with no Dictionary_ID, or with Dictionary_ID 0, MUST be
  decoded without a dictionary, even if one is installed.
- A receiver MUST close the connection when a frame carries a nonzero
  Dictionary_ID and no dictionary with that ID is installed for this
  direction.

The Dictionary_ID costs 1 to 4 bytes per frame (Sec. 7.7) and lets a
receiver detect a dictionary mismatch.

### 7.5 Sender dictionary scope

The wire protocol installs a dictionary per direction per connection.
Implementations choose who owns the dictionary: the socket, a fan-out
group, or a single connection. Before a sender sends a frame that uses
dictionary `X` on a connection, it MUST have shipped `X` on that
connection, and it MUST NOT ship another dictionary there. A sender
that shares compressed output across connections tracks shipments per
connection:

- A new connection receives `X` before its first frame that uses `X`.
- An existing connection without a dictionary receives `X` before its
  next frame that uses `X`.
- A connection that already received `X` does not receive it again.

A trained dictionary contains byte strings copied from its samples. A
dictionary trained on messages sent to one peer and shipped to another
can disclose those messages. Implementations that ship a dictionary to
peers that were not sent all of its samples MUST document this and
MUST NOT do so by default.

### 7.6 Automatic training

A sender MAY train a dictionary from early traffic. The training
algorithm, trigger, and parameters are implementation choices. A
trained dictionary MUST meet the rules of Sec. 7.2. If training fails,
for example because the samples are too few or too uniform, the sender
continues without a dictionary.

RECOMMENDED parameters:

| Parameter           | Value                                     |
|---------------------|-------------------------------------------|
| Dictionary capacity | 2 KiB                                     |
| Training trigger    | 1000 samples or 100 KiB, whichever comes first |
| Max sample length   | 2048 bytes                                |
| Algorithm           | FastCOVER                                 |

### 7.7 Dictionary_ID values

A trained dictionary SHOULD get a random Dictionary_ID from 32768 to
65535. That range avoids the ranges RFC 8878 reserves for registered
dictionaries, and frames encode it in 2 bytes. A configured dictionary
keeps its own Dictionary_ID.


## 8. Receiver Size Budget

A receiver MAY limit the decoded size of a message, summed over its
parts. This document calls that limit the budget.

- An uncompressed part charges `N - 4` bytes.
- A compressed part charges the FCS of each frame before that frame is
  decoded. A receiver MUST close the connection before decoding a frame
  whose charge exceeds the remaining budget.
- Each message of an arena is charged in the same way, as a message on
  its own. The arena limits of Sec. 6.6 bound the arena itself.
- Dictionary shipments are not charged (Sec. 7.3).

A receiver MAY add a fixed charge per part. If its ZMTP framer limits
frame sizes, it MUST admit arena wire parts of up to 65552 bytes,
dictionary shipments of up to `MAX_DICT` bytes, and uncompressed wire
parts of up to the budget plus 4 bytes.

Without a budget, `MAX_FRAME_CONTENT` and the arena limits still bound
each decoding step, but not the size of a part.


## 9. ZMTP Interaction

### 9.1 Greeting and handshake

The greeting and the security handshake run over TCP exactly as
specified by RFC 37. This transport does not change the greeting, the
mechanisms, the READY properties, or any command. Encoding starts with
the first data frame after the handshake.

### 9.2 Commands

Commands (READY, SUBSCRIBE, CANCEL, JOIN, LEAVE, PING, PONG, ...) are
never encoded. Only data frames, with the COMMAND flag clear, carry
sentinels. Subscriptions sent as data messages, as ZMTP 3.0 peers do,
are data and are encoded like any other message.

### 9.3 Socket types

All socket types that work over `tcp://` work over `zstd+tcp://`. The
transport does not affect routing or the socket type check during the
handshake.

### 9.4 Peer requirement

Both peers MUST use `zstd+tcp://`. There is no fallback to `tcp://` and
no negotiation. A `tcp://` peer connected to a `zstd+tcp://` peer
completes the handshake, but its data parts carry no sentinels. The
`zstd+tcp://` side closes the connection at the first part that does
not start with a valid sentinel. In the other direction, the `tcp://`
peer delivers encoded parts to its application unchanged.


## 10. Security Considerations

### 10.1 Compression and encryption

When an encrypting mechanism such as CURVE is in use, compression runs
before encryption, and the ciphertext length reveals the compressed
length. An attacker who controls part of the plaintext and observes
those lengths can recover other plaintext, byte by byte (CRIME, BREACH).
Arenas and dictionaries share compression history across messages, so
separating secrets and attacker data into different messages does not
prevent the attack.

Implementations SHOULD refuse an encrypting mechanism on `zstd+tcp://`
unless the application explicitly opts in.

### 10.2 Length side channel

The size of a compressed part reveals information about its content to
on-path observers. Applications that must hide it SHOULD pad messages
before sending, or use `tcp://`.

### 10.3 Dictionary contents

A dictionary shipment is not compressed, and contains byte strings from
its samples. Without an encrypting mechanism, it is visible on the
wire. Dictionaries SHOULD NOT contain secrets. Sec. 7.5 covers
dictionaries trained on traffic to other peers.

A receiver parses at most one dictionary of at most 8 KiB per
connection.

### 10.4 Decompression bombs

Zstandard can expand data by a factor above 30,000. These rules bound
the output:

1. Every frame carries its FCS. The receiver charges it to the budget
   before decoding that frame (Sec. 8).
2. The FCS is at most `MAX_FRAME_CONTENT`, even without a budget. A part
   of many frames is bounded only by the budget.
3. The receiver stops at FCS bytes and rejects a frame that would
   produce more.
4. An arena decodes to at most 64 KiB.

Receivers SHOULD set a budget on connections from untrusted peers.


## 11. Constants

| Constant              | Value                                        |
|-----------------------|----------------------------------------------|
| Scheme                | `zstd+tcp`                                   |
| Uncompressed sentinel | `00 00 00 00`                                |
| Frame sentinel        | `28 B5 2F FD` (Zstandard frame magic number) |
| Dictionary sentinel   | `37 A4 30 EC` (Zstandard dictionary magic number) |
| Arena sentinel        | `5A 53 54 41` (`ZSTA`)                       |
| Arena header          | 16 bytes                                     |
| Arena decoded size    | 1 to 65536 bytes                             |
| Arena messages        | 1 to 256                                     |
| Arena frames          | at most 4096                                 |
| Arena wire part       | at most 65552 bytes                          |
| `MAX_FRAME_CONTENT`   | 1,073,741,823 bytes (2^30 - 1), per frame    |
| `MAX_WINDOW`          | 134,217,728 bytes (2^27)                     |
| `MAX_DICT`            | 8192 bytes                                   |

RECOMMENDED values, not wire requirements:

| Parameter                         | Value                        |
|-----------------------------------|------------------------------|
| Default level                     | -1                           |
| Compression threshold, no dictionary   | 512 bytes               |
| Compression threshold, with dictionary | 64 bytes                |
| Arena target                      | 32 KiB decoded               |
| Trained dictionary capacity       | 2 KiB                        |
| Training trigger                  | 1000 samples or 100 KiB      |
| Max sample length                 | 2048 bytes                   |
| Trained Dictionary_ID             | random, 32768 to 65535       |


## 12. References

- [RFC 37/ZMTP 3.1](https://rfc.zeromq.org/spec/37/)
- [53/LZ4TCP](lz4-rfc.md)
- [RFC 2119](https://datatracker.ietf.org/doc/html/rfc2119)
- [RFC 8878: Zstandard Compression and the 'application/zstd' Media Type](https://datatracker.ietf.org/doc/html/rfc8878)
- [Zstandard dictionary builder](https://github.com/facebook/zstd/blob/dev/lib/zdict.h)
- [CRIME](https://en.wikipedia.org/wiki/CRIME)
- [BREACH](https://en.wikipedia.org/wiki/BREACH)
