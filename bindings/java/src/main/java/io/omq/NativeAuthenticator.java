package io.omq;

import java.util.function.Predicate;

/** Runs an authenticator for the native runtime. */
final class NativeAuthenticator {
    private final Predicate<PeerInfo> authenticator;

    NativeAuthenticator(Predicate<PeerInfo> authenticator) {
        this.authenticator = authenticator;
    }

    /** Called by the native runtime. {@code peer} is valid until it returns. */
    private boolean test(long peer) {
        return authenticator.test(Native.authenticatorPeer(peer));
    }
}
