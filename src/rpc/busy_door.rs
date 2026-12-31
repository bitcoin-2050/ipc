// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! A call to a server whose waiting places are all taken.
//!
//! A server lets a few callers wait until it takes them. Linux makes the next one wait as well. Other systems, macOS
//! among them, refuse it with the words they have for a socket that nobody listens on any more: only time tells a
//! server that is busy from one that is gone.

use std::io;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

/// How long a refused caller goes on, unless it has less patience. A busy server has a place again at once; one that is
/// gone is told after this.
pub(super) const TIME_FOR_A_PLACE: Duration = Duration::from_secs(2);
const PAUSE_AT_THE_DOOR: Duration = Duration::from_millis(5);
/// Whether the system refuses a caller for want of a place.
const REFUSES_FOR_WANT_OF_A_PLACE: bool = !cfg!(target_os = "linux");

/// Connects to the server listening on `path`, and waits for a place when it has none: [`TIME_FOR_A_PLACE`], or `patience`
/// when it is shorter.
///
/// # Errors
///
/// The socket's error: that of a refusal once it has lasted.
pub(super) fn connect(path: &Path, patience: Duration) -> io::Result<UnixStream> {
    let end = Instant::now() + patience.min(TIME_FOR_A_PLACE);
    loop {
        let refusal = match UnixStream::connect(path) {
            Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => error,
            answer => return answer,
        };
        if !REFUSES_FOR_WANT_OF_A_PLACE || Instant::now() >= end {
            return Err(refusal);
        }
        thread::sleep(PAUSE_AT_THE_DOOR);
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::net::UnixListener;
    use std::path::PathBuf;

    use super::*;

    /// A folder of its own under the system's: the path of a socket has to be short.
    struct Folder(PathBuf);

    impl Folder {
        fn new(name: &str) -> Folder {
            let folder = std::env::temp_dir().join(format!("ipc-{name}-{}", std::process::id()));
            std::fs::create_dir_all(&folder).unwrap();
            Folder(folder)
        }

        fn socket(&self) -> PathBuf {
            self.0.join("socket")
        }
    }

    impl Drop for Folder {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.0).unwrap();
        }
    }

    /// Every place taken, the next caller has one as soon as the server takes somebody.
    #[cfg(not(target_os = "linux"))]
    #[test]
    fn passing_a_caller_has_a_place_once_one_is_free() {
        let folder = Folder::new("busy");
        let listener = UnixListener::bind(folder.socket()).unwrap();
        let mut waiting = Vec::new();
        while let Ok(stream) = UnixStream::connect(folder.socket()) {
            waiting.push(stream);
        }
        let caller = thread::spawn({
            let socket = folder.socket();
            move || connect(&socket, TIME_FOR_A_PLACE).map(drop)
        });
        thread::sleep(PAUSE_AT_THE_DOOR * 20);
        assert!(!caller.is_finished(), "refused, or taken without a place");

        let _taken = listener.accept().unwrap();

        caller.join().unwrap().unwrap();
    }

    #[test]
    fn breaking_a_socket_that_nobody_listens_on_is_refused() {
        let folder = Folder::new("gone");
        drop(UnixListener::bind(folder.socket()).unwrap());

        let refusal = connect(&folder.socket(), TIME_FOR_A_PLACE).unwrap_err();

        assert_eq!(refusal.kind(), io::ErrorKind::ConnectionRefused);
    }

    /// Whoever has less patience than this door gives is not kept longer.
    #[test]
    fn derived_a_short_patience_is_the_longest_wait() {
        let folder = Folder::new("short");
        drop(UnixListener::bind(folder.socket()).unwrap());
        let start = Instant::now();

        let refusal = connect(&folder.socket(), PAUSE_AT_THE_DOOR).unwrap_err();

        assert_eq!(refusal.kind(), io::ErrorKind::ConnectionRefused);
        assert!(start.elapsed() < TIME_FOR_A_PLACE);
    }

    /// Only a refusal is asked again: what will not change is told at once.
    #[test]
    fn neutral_a_path_without_a_socket_is_told_at_once() {
        let folder = Folder::new("absent");
        let start = Instant::now();

        let refusal = connect(&folder.socket(), TIME_FOR_A_PLACE).unwrap_err();

        assert_eq!(refusal.kind(), io::ErrorKind::NotFound);
        assert!(start.elapsed() < TIME_FOR_A_PLACE);
    }
}
