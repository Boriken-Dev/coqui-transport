//! Establishing a connection, apart from using one.
//!
//! A [`Connector`] opens a connection to one place it was configured for; a [`Listener`] takes the
//! connections others open to it. Neither is part of a [`Channel`](crate::Channel): an established
//! channel never connects or listens, and a transport implements only what it has. A TCP client
//! connects, a named-pipe server listens, a serial port is opened, and this process's standard
//! input and output are already there, needing neither.

use core::time::Duration;
use std::io;

/// Opens connections to the place it was configured for.
///
/// What it returns is the transport's own: a byte stream to frame with
/// [`StreamChannel`](crate::StreamChannel), or a channel when the transport carries messages
/// natively. A connection is not an authenticated peer.
pub trait Connector {
    /// What a successful connect returns.
    type Connection;
    /// Why a connect failed.
    type Error: core::error::Error;

    /// Opens one connection, giving up after `timeout`.
    ///
    /// # Errors
    ///
    /// Why it could not open, as precisely as the transport can tell; a timeout among them.
    fn connect(&self, timeout: Duration) -> Result<Self::Connection, Self::Error>;
}

/// Takes the connections others open to it.
pub trait Listener {
    /// What an accepted connection is.
    type Connection;
    /// Why accepting failed.
    type Error: core::error::Error;

    /// Waits for the next connection and returns it. A listener with admission rules applies them
    /// before returning.
    ///
    /// # Errors
    ///
    /// Why no connection could be taken. Whether the listener can go on after one is the
    /// transport's to say; [`ListenFault`] is what a host does about it.
    fn accept(&self) -> Result<Self::Connection, Self::Error>;
}

/// Whose failure it is that a listener gave no connection, which decides what its host does next.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum ListenFault {
    /// One connection's: it was refused, broke or went away before it was taken. The listener is
    /// as it was: **go on**, accepting again at once.
    Connection,
    /// The process or the system has no descriptor or memory left for another connection:
    /// **wait, then go on**. The connection stays queued, so accepting again at once only spins.
    Resources,
    /// The listener's own: **end**. It takes nothing more.
    Listener,
}

// What one connection alone can make `accept` answer, beside what has an error kind.
//
// accept(2) of Linux, "Error handling": pending network errors of the new socket are passed on by
// `accept` and are to be retried. EPERM, "Firewall rules forbid connection", refuses that one.
// https://man7.org/linux/man-pages/man2/accept.2.html
#[cfg(any(target_os = "linux", target_os = "android"))]
const CONNECTION: &[i32] = &[
    libc::ENETDOWN,
    libc::EPROTO,
    libc::ENOPROTOOPT,
    libc::EHOSTDOWN,
    libc::ENONET,
    libc::EHOSTUNREACH,
    libc::EOPNOTSUPP,
    libc::ENETUNREACH,
    libc::EPERM,
];
// EPROTO, "A protocol error has occurred", of POSIX `accept`. Elsewhere than Linux, EOPNOTSUPP says
// the listening socket takes no connections.
// https://pubs.opengroup.org/onlinepubs/9799919799/functions/accept.html
#[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
const CONNECTION: &[i32] = &[libc::EPROTO];
// Winsock's `accept` reports a connection its peer ended as WSAECONNRESET, which has a kind.
#[cfg(not(unix))]
const CONNECTION: &[i32] = &[];

// EMFILE and ENFILE of accept(2) on Linux, FreeBSD and macOS; ENOBUFS, "Not enough free memory", of
// Linux's. ENOMEM has a kind.
#[cfg(unix)]
const RESOURCES: &[i32] = &[libc::EMFILE, libc::ENFILE, libc::ENOBUFS];
// WSAEMFILE and WSAENOBUFS.
// https://learn.microsoft.com/en-us/windows/win32/api/winsock2/nf-winsock2-accept
#[cfg(windows)]
const RESOURCES: &[i32] = &[10024, 10055];
#[cfg(not(any(unix, windows)))]
const RESOURCES: &[i32] = &[];

impl ListenFault {
    /// Whose failure an error of accepting a connection is.
    ///
    /// By kind, on every system: aborted, reset, interrupted, timed out and would-block (nothing
    /// waiting on a non-blocking listener) are [`Connection`](Self::Connection), out of memory is
    /// [`Resources`](Self::Resources). By the system's error number:
    ///
    /// - Linux and Android: `ENETDOWN`, `EPROTO`, `ENOPROTOOPT`, `EHOSTDOWN`, `ENONET`,
    ///   `EHOSTUNREACH`, `EOPNOTSUPP`, `ENETUNREACH` and `EPERM` are a connection's; `EMFILE`,
    ///   `ENFILE` and `ENOBUFS` are resources.
    /// - Other Unix systems: `EPROTO` is a connection's; `EMFILE`, `ENFILE` and `ENOBUFS` are
    ///   resources.
    /// - Windows: `WSAEMFILE` and `WSAENOBUFS` are resources.
    ///
    /// Anything else is [`Listener`](Self::Listener). This reads an error of `accept`, or of what
    /// stands in for it: an error of binding, or of a connection already taken, means other things.
    #[must_use]
    pub fn of(error: &io::Error) -> Self {
        use io::ErrorKind::{
            ConnectionAborted, ConnectionReset, Interrupted, OutOfMemory, TimedOut, WouldBlock,
        };
        let is_of = |numbers: &[i32]| {
            error
                .raw_os_error()
                .is_some_and(|number| numbers.contains(&number))
        };
        if matches!(
            error.kind(),
            ConnectionAborted | ConnectionReset | Interrupted | TimedOut | WouldBlock
        ) || is_of(CONNECTION)
        {
            Self::Connection
        } else if error.kind() == OutOfMemory || is_of(RESOURCES) {
            Self::Resources
        } else {
            Self::Listener
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn each(numbers: &[i32], fault: ListenFault) {
        for &number in numbers {
            let error = io::Error::from_raw_os_error(number);
            assert_eq!(ListenFault::of(&error), fault, "{number}: {error}");
        }
    }

    #[test]
    fn a_kind_is_read_without_a_number() {
        use io::ErrorKind as Kind;
        for (kind, fault) in [
            (Kind::ConnectionAborted, ListenFault::Connection),
            (Kind::ConnectionReset, ListenFault::Connection),
            (Kind::Interrupted, ListenFault::Connection),
            (Kind::TimedOut, ListenFault::Connection),
            (Kind::WouldBlock, ListenFault::Connection),
            (Kind::OutOfMemory, ListenFault::Resources),
            (Kind::InvalidInput, ListenFault::Listener),
            (Kind::PermissionDenied, ListenFault::Listener),
            (Kind::Other, ListenFault::Listener),
        ] {
            assert_eq!(ListenFault::of(&kind.into()), fault, "{kind:?}");
        }
    }

    // The numbers of x86 and Arm; some other architectures have their own.
    #[cfg(all(
        any(target_os = "linux", target_os = "android"),
        any(
            target_arch = "x86",
            target_arch = "x86_64",
            target_arch = "arm",
            target_arch = "aarch64",
            target_arch = "riscv64"
        )
    ))]
    #[test]
    fn linux_error_numbers() {
        // EPERM, EINTR, EAGAIN, ENONET, EPROTO, ENOPROTOOPT, EOPNOTSUPP, ENETDOWN, ENETUNREACH,
        // ECONNABORTED, ECONNRESET, ETIMEDOUT, EHOSTDOWN, EHOSTUNREACH.
        each(
            &[1, 4, 11, 64, 71, 92, 95, 100, 101, 103, 104, 110, 112, 113],
            ListenFault::Connection,
        );
        // ENOMEM, ENFILE, EMFILE, ENOBUFS.
        each(&[12, 23, 24, 105], ListenFault::Resources);
        // EBADF, EACCES, EFAULT, EINVAL, ENOTSOCK.
        each(&[9, 13, 14, 22, 88], ListenFault::Listener);
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_error_numbers() {
        // EINTR, EWOULDBLOCK, ECONNABORTED, ECONNRESET, ETIMEDOUT, EPROTO.
        each(&[4, 35, 53, 54, 60, 100], ListenFault::Connection);
        // ENOMEM, ENFILE, EMFILE, ENOBUFS.
        each(&[12, 23, 24, 55], ListenFault::Resources);
        // EBADF, EFAULT, EINVAL, ENOTSOCK, ENETDOWN, EOPNOTSUPP.
        each(&[9, 14, 22, 38, 50, 102], ListenFault::Listener);
    }

    #[cfg(target_os = "freebsd")]
    #[test]
    fn freebsd_error_numbers() {
        // EINTR, EWOULDBLOCK, ECONNABORTED, ECONNRESET, ETIMEDOUT, EPROTO.
        each(&[4, 35, 53, 54, 60, 92], ListenFault::Connection);
        // ENOMEM, ENFILE, EMFILE, ENOBUFS.
        each(&[12, 23, 24, 55], ListenFault::Resources);
        // EBADF, EFAULT, EINVAL, ENOTSOCK, EOPNOTSUPP, ENETDOWN.
        each(&[9, 14, 22, 38, 45, 50], ListenFault::Listener);
    }

    #[cfg(windows)]
    #[test]
    fn windows_error_numbers() {
        // WSAEWOULDBLOCK, WSAECONNABORTED, WSAECONNRESET, WSAETIMEDOUT.
        each(&[10035, 10053, 10054, 10060], ListenFault::Connection);
        // ERROR_NOT_ENOUGH_MEMORY, ERROR_OUTOFMEMORY, WSAEMFILE, WSAENOBUFS.
        each(&[8, 14, 10024, 10055], ListenFault::Resources);
        // WSAEFAULT, WSAEINVAL, WSAENOTSOCK, WSAEOPNOTSUPP, WSAENETDOWN, WSANOTINITIALISED.
        each(
            &[10014, 10022, 10038, 10045, 10050, 10093],
            ListenFault::Listener,
        );
    }
}
