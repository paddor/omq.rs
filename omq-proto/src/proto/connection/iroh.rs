use std::sync::Arc;

use bytes::Bytes;

use super::{Connection, ConnectionConfig, Role};
use crate::{
    Authenticator, PeerPublicKey, Result,
    proto::{MechanismName, command::PeerProperties, mechanism::MechanismSetup},
};

const IROH: MechanismName = MechanismName::from_ascii_panic(b"IROH");

impl ConnectionConfig {
    /// Attach a transport-verified Iroh key and optional inbound admission.
    /// ZMTP continues to advertise NULL on the wire. The caller must obtain
    /// `key` from its authenticated transport, never from peer metadata.
    #[must_use]
    pub fn iroh_peer(mut self, key: [u8; 32], authenticator: Option<Authenticator>) -> Self {
        self.iroh_peer = Some(key);
        self.mechanism = if self.role == Role::Server {
            authenticator.map_or(MechanismSetup::Null, |authenticator| {
                MechanismSetup::NullServer {
                    authenticator: Authenticator::new_with_result(move |peer| {
                        let mut peer = peer.clone();
                        peer.mechanism = IROH;
                        peer.public_key = key;
                        authenticator.authenticate(&peer)
                    }),
                }
            })
        } else {
            MechanismSetup::Null
        };
        self
    }
}

impl Connection {
    pub(super) fn attach_iroh_identity(
        &self,
        mut properties: PeerProperties,
    ) -> Result<PeerProperties> {
        let Some(key) = self.config.iroh_peer else {
            return Ok(properties);
        };
        let address = Bytes::from(crate::proto::z85::encode(&key)?);
        let authentication = Arc::make_mut(&mut properties.authentication);
        authentication.mechanism = Some(IROH);
        authentication.public_key = Some(PeerPublicKey::Iroh(key));
        let user_id = authentication
            .user_id
            .get_or_insert_with(Bytes::new)
            .clone();
        // These reserved properties are local observations, even if the peer
        // supplied different spellings or a ZAP handler supplied a collision.
        properties.other.retain(|(name, _)| {
            !name.eq_ignore_ascii_case("Peer-Address") && !name.eq_ignore_ascii_case("User-Id")
        });
        properties.add("Peer-Address", address);
        properties.add("User-Id", user_id);
        Ok(properties)
    }
}

#[cfg(test)]
mod tests;
