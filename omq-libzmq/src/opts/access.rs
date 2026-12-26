//! Whom listeners admit, `ZMQ_TCP_ACCEPT_FILTER` and `ZMQ_IPC_FILTER_*`, and the
//! network interface of an endpoint, `ZMQ_BINDTODEVICE`.

use std::ffi::c_int;
#[cfg(unix)]
use std::ffi::{CStr, c_char};
use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;

use bytes::Bytes;
use omq_tokio::options::{AcceptFilter, AcceptedPeer};

#[allow(
    clippy::wildcard_imports,
    reason = "option code table; the lint skips test builds"
)]
use super::codes::*;
use super::overlay;
use super::raw::OptIn;
use crate::socket::OmqSocket;

const LINUX: bool = cfg!(any(target_os = "linux", target_os = "android"));

/// The longest name of a network interface, with the final zero.
const DEVICE_NAME_MAX: usize = 16;

/// The options as set. Without a filter for its transport, every peer gets in.
#[derive(Clone, Debug, Default)]
pub(crate) struct AccessOverlay {
    networks: Vec<Network>,
    users: Vec<u32>,
    groups: Vec<u32>,
    processes: Vec<u32>,
    pub(super) device: Option<Bytes>,
}

/// Addresses that start with the same bits. IPv4 is mapped into IPv6.
#[derive(Clone, Copy, Debug)]
struct Network {
    address: u128,
    mask: u128,
}

fn mapped(address: IpAddr) -> u128 {
    match address {
        IpAddr::V4(address) => address.to_ipv6_mapped(),
        IpAddr::V6(address) => address,
    }
    .to_bits()
}

impl Network {
    /// Read `address` or `address/bits`. As in libzmq, `ZMQ_IPV6` allows IPv6
    /// addresses, and then the bits of an IPv4 address count from the start of
    /// its mapped form.
    fn parse(filter: &str, ipv6: bool) -> Option<Self> {
        let (address, bits) = match filter.rsplit_once('/') {
            Some((address, bits)) => (address, Some(bits)),
            None => (filter, None),
        };
        let bare = address
            .strip_prefix('[')
            .and_then(|address| address.strip_suffix(']'));
        let address = bare.unwrap_or(address);

        let (address, width) = if ipv6 {
            (address.parse().ok()?, 128)
        } else {
            (IpAddr::V4(address.parse::<Ipv4Addr>().ok()?), 32)
        };
        let bits = match bits {
            None => width,
            Some("0") => 0,
            Some(bits) => bits
                .parse()
                .ok()
                .filter(|bits| (1..=width).contains(bits))?,
        };

        Some(Self {
            address: mapped(address),
            mask: u128::MAX.checked_shl(width - bits).unwrap_or(0),
        })
    }

    fn contains(&self, address: u128) -> bool {
        (self.address ^ address) & self.mask == 0
    }
}

impl AccessOverlay {
    /// Set what later endpoints use.
    pub(super) fn apply(&self, options: &mut omq_tokio::Options) {
        options.accept_filter = self.filter();
        options.bind_device.clone_from(&self.device);
    }

    fn filter(&self) -> Option<AcceptFilter> {
        let access = self.clone();
        let any = !(self.networks.is_empty() && self.admits_every_process());
        any.then(|| AcceptFilter::new(move |peer| access.admits(peer)))
    }

    fn admits_every_process(&self) -> bool {
        self.users.is_empty() && self.groups.is_empty() && self.processes.is_empty()
    }

    fn admits(&self, peer: AcceptedPeer) -> bool {
        match peer {
            AcceptedPeer::Address(address) => {
                let address = mapped(address);
                self.networks.is_empty()
                    || self
                        .networks
                        .iter()
                        .any(|network| network.contains(address))
            }
            AcceptedPeer::Process { uid, gid, pid } => {
                self.admits_every_process()
                    || self.users.contains(&uid)
                    || self.groups.contains(&gid)
                    || pid.is_some_and(|pid| self.processes.contains(&pid.cast_unsigned()))
                    || is_member(uid, &self.groups)
            }
        }
    }

    fn change(&mut self, option: c_int, optval: OptIn, ipv6: bool) -> Result<(), c_int> {
        match option {
            ZMQ_TCP_ACCEPT_FILTER => change_networks(&mut self.networks, optval, ipv6),
            ZMQ_IPC_FILTER_UID => change_ids(&mut self.users, optval, cfg!(unix)),
            ZMQ_IPC_FILTER_GID => change_ids(&mut self.groups, optval, cfg!(unix)),
            // As in libzmq. Other systems do not tell the process.
            ZMQ_IPC_FILTER_PID => change_ids(&mut self.processes, optval, LINUX),
            _ => {
                self.device = device(optval)?;
                Ok(())
            }
        }
    }
}

/// Add a network, or remove all with a null pointer.
fn change_networks(networks: &mut Vec<Network>, optval: OptIn, ipv6: bool) -> Result<(), c_int> {
    if optval.ptr.is_null() && optval.len == 0 {
        networks.clear();
        return Ok(());
    }

    let value = optval.slice().filter(|value| value.len() <= 255);
    let filter = value
        .and_then(|value| value.split(|byte| *byte == 0).next())
        .and_then(|filter| std::str::from_utf8(filter).ok());
    let network = filter.and_then(|filter| Network::parse(filter, ipv6));
    networks.push(network.ok_or(libc::EINVAL)?);
    Ok(())
}

/// Add an ID, or remove all with a null pointer. Fails for an ID that this
/// system does not tell of a peer.
fn change_ids(ids: &mut Vec<u32>, optval: OptIn, supported: bool) -> Result<(), c_int> {
    if optval.ptr.is_null() && optval.len == 0 {
        ids.clear();
        return Ok(());
    }
    if !supported || optval.len != size_of::<c_int>() {
        return Err(libc::EINVAL);
    }

    ids.push(optval.i32()?.cast_unsigned());
    Ok(())
}

/// The name of a network interface, or none for a null pointer. Whether the
/// interface exists shows at the bind or connect, as in libzmq.
fn device(optval: OptIn) -> Result<Option<Bytes>, c_int> {
    if optval.ptr.is_null() && optval.len == 0 {
        return Ok(None);
    }

    let name = optval
        .slice()
        .filter(|name| LINUX && (1..=DEVICE_NAME_MAX).contains(&name.len()));
    Ok(Some(Bytes::copy_from_slice(name.ok_or(libc::EINVAL)?)))
}

/// Change the options for later endpoints. The others keep theirs.
pub(super) fn set_access_option(
    sock: &Arc<OmqSocket>,
    option: c_int,
    optval: OptIn,
) -> Result<bool, c_int> {
    if !matches!(
        option,
        ZMQ_TCP_ACCEPT_FILTER
            | ZMQ_IPC_FILTER_UID
            | ZMQ_IPC_FILTER_GID
            | ZMQ_IPC_FILTER_PID
            | ZMQ_BINDTODEVICE
    ) {
        return Ok(false);
    }

    let mut options = overlay(sock)?;
    let ipv6 = options.ipv6;
    options.access.change(option, optval, ipv6)?;
    Ok(true)
}

/// Whether the group database lists the user `uid` in one of `groups`.
#[cfg(unix)]
fn is_member(uid: u32, groups: &[u32]) -> bool {
    if groups.is_empty() {
        return false;
    }

    let name = look_up(|entry: *mut libc::passwd, text, size, found| {
        // SAFETY: the pointers are valid for the call, and `text` has `size` bytes.
        unsafe { libc::getpwuid_r(uid, entry, text, size, found) }
    });
    let Some((user, _text)) = name else {
        return false;
    };
    // SAFETY: a found entry has a name, which `_text` holds.
    let user = unsafe { CStr::from_ptr(user.pw_name) };

    groups.iter().any(|&gid| {
        let group = look_up(|entry: *mut libc::group, text, size, found| {
            // SAFETY: as above.
            unsafe { libc::getgrgid_r(gid, entry, text, size, found) }
        });
        // SAFETY: `_text` holds the names and the list, which ends with null.
        group.is_some_and(|(group, _text)| unsafe {
            let mut member = group.gr_mem;
            while !(*member).is_null() {
                if CStr::from_ptr(*member) == user {
                    return true;
                }
                member = member.add(1);
            }
            false
        })
    })
}

#[cfg(not(unix))]
fn is_member(_uid: u32, _groups: &[u32]) -> bool {
    false
}

/// Call a reentrant lookup such as `getgrgid_r` with a buffer that is large
/// enough. Returns the entry and the buffer that its pointers point into.
#[cfg(unix)]
fn look_up<T>(
    call: impl Fn(*mut T, *mut c_char, usize, *mut *mut T) -> c_int,
) -> Option<(T, Vec<c_char>)> {
    let mut text: Vec<c_char> = vec![0; 1024];
    loop {
        let mut entry = std::mem::MaybeUninit::uninit();
        let mut found = std::ptr::null_mut();
        let error = call(
            entry.as_mut_ptr(),
            text.as_mut_ptr(),
            text.len(),
            &raw mut found,
        );
        match error {
            // SAFETY: the call has filled an entry that it found.
            0 if !found.is_null() => return Some((unsafe { entry.assume_init() }, text)),
            libc::ERANGE if text.len() < 1 << 24 => text.resize(text.len() * 4, 0),
            libc::EINTR => {}
            _ => return None,
        }
    }
}

#[cfg(test)]
mod tests;
