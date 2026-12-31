// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! How a Unix socket says that its other end is closed, or frozen. The systems differ when that end left with messages unread:
//! macOS ends the stream, and Linux gives `ConnectionReset` once, after everything that end had sent.

use std::io::{self, ErrorKind, IoSlice, Read, Write};
use std::net::Shutdown;
use std::ops::Range;
use std::os::unix::net::UnixStream;
use std::time::Duration;

/// The shortest wait that a socket takes: zero is refused.
const SHORTEST_WAIT: Duration = Duration::from_micros(1);

/// Bytes asked of the system at once. A message is read in three parts, its first word, its table and its body: a short
/// one comes whole with one question to the system, and the end of a long one goes straight to its place.
const READ_AHEAD_BYTES: usize = 8 * 1024;

/// The reading side of a socket, whose stream ends in the same way on every system. What it read ahead is cleared as it is
/// handed over: a message may hold a password, and this room lasts as long as the connection.
pub(crate) struct SocketReader<Socket: Read = UnixStream> {
    socket: Socket,
    ahead: Box<[u8]>,
    /// The bytes of `ahead` not handed over yet.
    left: Range<usize>,
}

impl<Socket: Read> SocketReader<Socket> {
    pub(crate) fn new(socket: Socket) -> SocketReader<Socket> {
        SocketReader {
            socket,
            ahead: vec![0; READ_AHEAD_BYTES].into_boxed_slice(),
            left: 0..0,
        }
    }

    /// The socket itself, to shut it.
    pub(crate) fn socket(&self) -> &Socket {
        &self.socket
    }

    /// Bytes of what was read ahead, as many as `buffer` takes.
    fn hand_over(&mut self, buffer: &mut [u8]) -> usize {
        let left = self.ahead.get_mut(self.left.clone()).unwrap_or_default();
        let count = left.len().min(buffer.len());
        let (taken, _kept) = left.split_at_mut(count);
        let (room, _unfilled) = buffer.split_at_mut(count);
        room.copy_from_slice(taken);
        taken.fill(0);
        self.left.start += count;
        count
    }
}

impl<Socket: Read> Read for SocketReader<Socket> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.left.is_empty() {
            if buffer.len() >= self.ahead.len() {
                return end_when_reset(self.socket.read(buffer));
            }
            self.left = 0..end_when_reset(self.socket.read(&mut self.ahead))?;
        }
        Ok(self.hand_over(buffer))
    }
}

/// On Linux, an end that left with messages unread says so once: the stream has ended, as on macOS.
fn end_when_reset(outcome: io::Result<usize>) -> io::Result<usize> {
    match outcome {
        Err(error) if error.kind() == ErrorKind::ConnectionReset => Ok(0),
        outcome => outcome,
    }
}

/// The writing side of a socket, whose writes may be given a time.
pub(crate) struct SocketWriter {
    socket: UnixStream,
    /// What the socket was last told, to tell it only what changes.
    longest_wait: Option<Duration>,
}

impl SocketWriter {
    pub(crate) fn new(socket: UnixStream) -> SocketWriter {
        SocketWriter {
            socket,
            longest_wait: None,
        }
    }

    /// Writes `parts`, whole, one after the other, and gives up when the other end takes none for `longest_wait`:
    /// [`is_out_of_time`] then knows the error, and some of the bytes may have left. `None` waits for ever.
    pub(crate) fn write_all_within<const PART_COUNT: usize>(
        &mut self,
        longest_wait: Option<Duration>,
        parts: [&[u8]; PART_COUNT],
    ) -> io::Result<()> {
        let longest_wait = longest_wait.map(|wait| wait.max(SHORTEST_WAIT));
        if longest_wait != self.longest_wait {
            self.set_longest_wait(longest_wait)?;
        }
        write_every_part(&mut self.socket, parts.map(IoSlice::new))
    }

    fn set_longest_wait(&mut self, longest_wait: Option<Duration>) -> io::Result<()> {
        match self.socket.set_write_timeout(longest_wait) {
            Ok(()) => {
                self.longest_wait = longest_wait;
                Ok(())
            }
            // macOS refuses it once the other end has left. A write waits for nothing then, and says why itself.
            Err(error) if error.kind() == ErrorKind::InvalidInput => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// Ends both directions. A socket that the other end has already closed is no fault here.
    pub(crate) fn shut_down(&self) {
        self.socket.shutdown(Shutdown::Both).ok();
    }
}

/// Writes `parts` one after the other, however few bytes `output` takes at a time.
fn write_every_part<const PART_COUNT: usize>(
    output: &mut impl Write,
    mut parts: [IoSlice<'_>; PART_COUNT],
) -> io::Result<()> {
    let mut left_to_write = parts.as_mut_slice();
    // Passes over the empty parts: a write of nothing would look like an end that takes nothing.
    IoSlice::advance_slices(&mut left_to_write, 0);
    while !left_to_write.is_empty() {
        match output.write_vectored(left_to_write) {
            Ok(0) => return Err(io::Error::from(ErrorKind::WriteZero)),
            Ok(written_bytes) => IoSlice::advance_slices(&mut left_to_write, written_bytes),
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

/// Whether a write failed because its time was over.
pub(crate) fn is_out_of_time(error: &io::Error) -> bool {
    matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut)
}

/// Whether a write failed because the other end is closed. `ConnectionReset` comes on Linux, when that end leaves in the
/// middle of the write.
pub(crate) fn is_other_end_closed(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        ErrorKind::BrokenPipe | ErrorKind::ConnectionReset
    )
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "a failure is the test failure, with its location"
)]
mod tests {
    use super::{
        ErrorKind, IoSlice, READ_AHEAD_BYTES, Read, SocketReader, Write, io, write_every_part,
    };

    /// An end that takes at most `bytes_at_once`, and is interrupted before each time that it takes some.
    struct SlowEnd {
        taken: Vec<u8>,
        bytes_at_once: usize,
        was_interrupted: bool,
    }

    impl Write for SlowEnd {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.was_interrupted = !self.was_interrupted;
            if self.was_interrupted {
                return Err(io::Error::from(ErrorKind::Interrupted));
            }
            let taken = bytes.len().min(self.bytes_at_once);
            self.taken.extend(bytes.iter().take(taken));
            Ok(taken)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn written_to_an_end_that_takes(
        bytes_at_once: usize,
        parts: [&[u8]; 2],
    ) -> (Vec<u8>, io::Result<()>) {
        let mut end = SlowEnd {
            taken: Vec::new(),
            bytes_at_once,
            was_interrupted: false,
        };
        let outcome = write_every_part(&mut end, parts.map(IoSlice::new));
        (end.taken, outcome)
    }

    /// Every part leaves, whole and in order, an empty one included, whatever the other end takes at a time.
    #[test]
    fn passing_parts_leave_whole_to_an_end_that_takes_little_at_a_time() {
        let messages: [[&[u8]; 2]; 4] = [
            [b"first", b"second"],
            [b"", b"second"],
            [b"first", b""],
            [b"", b""],
        ];
        for parts in messages {
            for bytes_at_once in [1, 4, 5, 6, 100] {
                let (taken, outcome) = written_to_an_end_that_takes(bytes_at_once, parts);
                assert!(outcome.is_ok(), "{parts:?}, {bytes_at_once} at once");
                assert_eq!(taken, parts.concat(), "{bytes_at_once} at once");
            }
        }
    }

    #[test]
    fn breaking_an_end_that_takes_nothing_is_not_asked_for_ever() {
        let (_, outcome) = written_to_an_end_that_takes(0, [b"first", b"second"]);
        assert_eq!(outcome.unwrap_err().kind(), ErrorKind::WriteZero);
    }

    /// A stream that gives at most `at_once` bytes each time.
    struct ShortReads<'bytes> {
        bytes: &'bytes [u8],
        at_once: usize,
    }

    impl Read for ShortReads<'_> {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            let room = buffer.len().min(self.at_once);
            self.bytes.read(buffer.get_mut(..room).unwrap())
        }
    }

    /// Whatever the stream gives at a time and whatever is asked of it, short or longer than what is read ahead, the bytes
    /// come whole and in order.
    #[test]
    fn neutral_what_is_read_ahead_comes_whole_and_in_order() {
        let sent: Vec<u8> = (0..3 * READ_AHEAD_BYTES + 11)
            .map(|place| u8::try_from(place % 251).unwrap())
            .collect();
        for at_once in [1, 7, READ_AHEAD_BYTES - 1, READ_AHEAD_BYTES, sent.len()] {
            for asked in [1, 8, 1_000, READ_AHEAD_BYTES, 2 * READ_AHEAD_BYTES] {
                let mut reader = SocketReader::new(ShortReads {
                    bytes: &sent,
                    at_once,
                });
                let mut received = Vec::new();
                let mut buffer = vec![0; asked];
                loop {
                    let count = reader.read(&mut buffer).unwrap();
                    if count == 0 {
                        break;
                    }
                    received.extend_from_slice(buffer.get(..count).unwrap());
                }
                assert!(received == sent, "{at_once} at once, {asked} asked");
            }
        }
    }

    /// A short message is read ahead whole: once it is handed over, the room of the connection holds nothing of it.
    #[test]
    fn breaking_nothing_of_a_message_stays_where_it_was_read_ahead() {
        let message = b"a password, then the next message";
        let mut reader = SocketReader::new(message.as_slice());
        let mut password = [0; 10];

        reader.read_exact(&mut password).unwrap();
        assert_eq!(&password, b"a password");
        assert!(reader.ahead.starts_with(&[0; 10]));
        let mut rest = Vec::new();
        reader.read_to_end(&mut rest).unwrap();

        assert_eq!(rest, b", then the next message");
        assert!(reader.ahead.iter().all(|byte| *byte == 0));
    }
}
