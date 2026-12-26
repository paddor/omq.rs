//! Options that only the C library changes, on a socket in use.

use omq_proto::options::LibzmqOptions;

use super::{SocketDriver, SocketType};

impl SocketDriver {
    pub(super) fn set_libzmq_options(&mut self, options: LibzmqOptions) {
        // Every socket takes this option. A RADIO goes on to match groups.
        let publishes = matches!(self.socket_type, SocketType::Pub | SocketType::XPub);
        if publishes && options.invert_matching != self.options.libzmq.invert_matching {
            let send_strategy = &self.routing.send_strategy;
            send_strategy.set_inverted(options.invert_matching);
        }

        if options.xpub_manual != self.options.libzmq.xpub_manual
            || options.xpub_last_value != self.options.libzmq.xpub_last_value
        {
            self.routing.xpub_reports.set_manual(options.xpub_manual);
            self.routing.send_strategy.set_manual(&options);
        }

        self.options.libzmq = options;
    }
}
