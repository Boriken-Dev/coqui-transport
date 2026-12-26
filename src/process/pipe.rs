//! A run's ends of the pipes, whose threads can be called back.
//!
//! A Unix descendant can leave the process group and keep a pipe open for ever, so the ends there do
//! not block: a thread waits in short steps and looks at [`Stop`] between them. A Windows job ends
//! every process in it, which closes their ends and wakes a blocked thread.

use alloc::sync::Arc;
use core::sync::atomic::{AtomicBool, Ordering};
use std::io::{self, Read, Write};

/// When the threads on the pipes are to give up on them.
#[derive(Debug, Default)]
pub(super) struct Stop {
    /// Once a pipe has nothing to read and no room to write.
    pub(super) idle: AtomicBool,
    /// Before the next call, whatever the pipe holds.
    pub(super) now: AtomicBool,
}

/// A pipe end that reads the end, or writes a broken pipe, once [`Stop`] says so.
pub(super) struct Stoppable<P> {
    pipe: P,
    stop: Arc<Stop>,
}

impl<P: Pipe> Stoppable<P> {
    pub(super) fn new(pipe: P, stop: &Arc<Stop>) -> io::Result<Self> {
        platform::prepare(&pipe)?;
        Ok(Self {
            pipe,
            stop: Arc::clone(stop),
        })
    }

    /// Repeats `call` while the pipe would block; `None` once it is to be given up.
    fn when_ready<T>(
        &mut self,
        writing: bool,
        mut call: impl FnMut(&mut P) -> io::Result<T>,
    ) -> Option<io::Result<T>> {
        while !self.stop.now.load(Ordering::SeqCst) {
            match call(&mut self.pipe) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    if self.stop.idle.load(Ordering::SeqCst) {
                        break;
                    }
                    if let Err(error) = platform::wait(&self.pipe, writing) {
                        return Some(Err(error));
                    }
                }
                done => return Some(done),
            }
        }
        None
    }
}

impl<P: Pipe + Read> Read for Stoppable<P> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.when_ready(false, |pipe| pipe.read(buffer))
            .unwrap_or(Ok(0))
    }
}

impl<P: Pipe + Write> Write for Stoppable<P> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.when_ready(true, |pipe| pipe.write(bytes))
            .unwrap_or_else(|| Err(io::ErrorKind::BrokenPipe.into()))
    }

    fn flush(&mut self) -> io::Result<()> {
        self.pipe.flush()
    }
}

#[cfg(unix)]
pub(super) use std::os::fd::AsFd as Pipe;

#[cfg(unix)]
mod platform {
    use std::io;

    use rustix::event::{PollFd, PollFlags, Timespec, poll};

    use super::Pipe;

    /// Only this process's end: the child's is a description of its own and stays blocking.
    pub(super) fn prepare(pipe: &impl Pipe) -> io::Result<()> {
        Ok(rustix::io::ioctl_fionbio(pipe, true)?)
    }

    /// Waits a short step for the pipe to be worth another call.
    pub(super) fn wait(pipe: &impl Pipe, writing: bool) -> io::Result<()> {
        let flags = if writing {
            PollFlags::OUT
        } else {
            PollFlags::IN
        };
        let step = Timespec {
            tv_sec: 0,
            tv_nsec: 10_000_000,
        };
        match poll(&mut [PollFd::new(pipe, flags)], Some(&step)) {
            Ok(_) | Err(rustix::io::Errno::INTR) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}

/// Any end: nothing is asked of it where it blocks.
#[cfg(windows)]
pub(super) trait Pipe {}

#[cfg(windows)]
impl<T> Pipe for T {}

#[cfg(windows)]
mod platform {
    use std::io;

    use super::Pipe;

    pub(super) fn prepare(_pipe: &impl Pipe) -> io::Result<()> {
        Ok(())
    }

    /// Not reached: a blocking end never says it would block.
    pub(super) fn wait(_pipe: &impl Pipe, _writing: bool) -> io::Result<()> {
        std::thread::yield_now();
        Ok(())
    }
}
