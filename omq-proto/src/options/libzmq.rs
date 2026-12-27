//! Options of libzmq that the native API does not offer.

use bytes::Bytes;

/// Options that only the C library sets. A bind or connect captures those that
/// belong to its connections.
#[derive(Clone, Debug, Default)]
#[expect(clippy::struct_excessive_bools, reason = "one per option of libzmq")]
pub struct LibzmqOptions {
    /// `ZMQ_HELLO_MSG`: the first message to each peer.
    pub hello_message: Option<Bytes>,
    /// `ZMQ_DISCONNECT_MSG`: received when a peer that connected here is gone.
    pub disconnect_message: Option<Bytes>,
    /// `ZMQ_HICCUP_MSG`: received when a connection of this side is lost.
    pub hiccup_message: Option<Bytes>,
    /// `ZMQ_XPUB_WELCOME_MSG`: the first message to each new subscriber.
    pub welcome_message: Option<Bytes>,
    /// `ZMQ_INVERT_MATCHING`: publish to the peers without a matching
    /// subscription.
    pub invert_matching: bool,
    /// `ZMQ_XPUB_MANUAL`: subscriptions only reach the application of a PUB or
    /// XPUB, which then subscribes the peer itself.
    pub xpub_manual: bool,
    /// `ZMQ_XPUB_MANUAL_LAST_VALUE`: in that mode, what is published behind a
    /// notification goes only to its peer.
    pub xpub_last_value: bool,
    /// An XPUB receives an unsubscribe also for a prefix that its peer had not
    /// subscribed to. Not an option in libzmq: the C library always sets it.
    pub xpub_unknown_cancels: bool,
    /// `ZMQ_XSUB_VERBOSE_UNSUBSCRIBE`: an XSUB passes on every unsubscribe, not
    /// only the last one for a prefix.
    pub xsub_verbose_unsubscribe: bool,
    /// `ZMQ_CONNECT_ROUTING_ID`: how a ROUTER or STREAM names the peer of its
    /// next connect.
    pub connect_routing_id: Option<Bytes>,
    /// `ZMQ_STREAM_NOTIFY` is 0: a STREAM receives no empty messages when a peer
    /// connects or closes.
    pub stream_without_notify: bool,
    /// `ZMQ_ROUTER_NOTIFY`: 1 to receive an empty message from each peer that
    /// connects over a wire, 2 from each one that is lost, 3 for both.
    pub router_notify: i32,
    /// How `ZMQ_MAXMSGSIZE` counts: [`Options::max_message_size`] limits the
    /// bytes of each frame and not those of a message, and there is no limit
    /// over inproc. Not an option in libzmq: the C library always sets it.
    ///
    /// [`Options::max_message_size`]: crate::Options::max_message_size
    pub limits_each_frame: bool,
}
