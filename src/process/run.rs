//! A program run to its end within limits of time and of output.

use alloc::sync::Arc;
use alloc::vec::Vec;
use core::fmt;
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;
use std::io::{self, Read, Write};
use std::sync::Mutex;
use std::thread::{self, JoinHandle};

use coqui_builder::{Describe, NonDefault};
use zeroize::Zeroizing;

use super::pipe::{Stop, Stoppable};
use super::wiped;
use super::{ErrorOutput, Exit, Launch, POLL, Process, ProcessSettings};
use crate::deadline;
use crate::sync::locked;

/// The limits of a [`Process::run`], in the form a file, a form or a peer fills.
///
/// Every limit is a setting with a finite default. Every key is optional (an absent one is its
/// default) and an unknown key is refused; a duration is a number with an optional unit (`30`,
/// `250ms`, `1.5h`). The type is `coqui_builder::Describe`: a `Partial` fills it. It is
/// `#[non_exhaustive]`: start from [`Default`] and assign the fields.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Describe)]
#[map(deny_unknown_fields)]
#[non_exhaustive]
pub struct RunSettings {
    /// The time for the whole run, from the start of the program; `Duration::MAX` is no limit.
    /// Default [`Process::DEFAULT_TIME_LIMIT`].
    #[map(default = RunSettings::new().time_limit)]
    pub time_limit: Duration,
    /// The most bytes of standard output kept. One byte more ends the run. Default
    /// [`Process::DEFAULT_MAX_STDOUT`].
    #[map(default = RunSettings::new().max_stdout)]
    pub max_stdout: usize,
    /// The most recent bytes of standard error kept; older bytes are dropped and counted, and never
    /// end the run. 0 keeps none. Default [`Process::DEFAULT_STDERR_TAIL`].
    #[map(default = RunSettings::new().stderr_tail)]
    pub stderr_tail: usize,
    /// How long, once the program has ended, the run waits for whatever it started to close the
    /// pipes it was given, before ending it; never past the time limit. Default
    /// [`Process::DEFAULT_RUN_LINGER`].
    #[map(default = RunSettings::new().linger)]
    pub linger: Duration,
}

impl RunSettings {
    /// Every setting at its default.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            time_limit: Process::DEFAULT_TIME_LIMIT,
            max_stdout: Process::DEFAULT_MAX_STDOUT,
            stderr_tail: Process::DEFAULT_STDERR_TAIL,
            linger: Process::DEFAULT_RUN_LINGER,
        }
    }

    /// Every setting that differs from its default, named by key path.
    #[must_use]
    pub fn non_defaults(&self) -> Vec<NonDefault> {
        coqui_builder::non_defaults(self)
    }
}

impl Default for RunSettings {
    fn default() -> Self {
        Self::new()
    }
}

/// The limit that cut a [`Process::run`] short.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Limit {
    /// The [`time_limit`](RunSettings::time_limit) passed with the program still running.
    Time,
    /// There was more standard output than [`max_stdout`](RunSettings::max_stdout). Said also when
    /// the time ran out too: it is what tells that the output is not whole.
    Stdout,
}

/// What a [`Process::run`] left. Its bytes may be a secret: they are wiped when it is dropped, and
/// `Debug` tells their number alone.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Output {
    /// How the program ended. Of a program a limit stopped, what the system says of one that was
    /// killed: signal 9 on Unix, code 1 on Windows.
    pub exit: Exit,
    /// Standard output, at most [`max_stdout`](RunSettings::max_stdout) bytes of it, the first ones.
    pub stdout: Zeroizing<Vec<u8>>,
    /// The most recent bytes of standard error, at most
    /// [`stderr_tail`](RunSettings::stderr_tail).
    pub stderr: Zeroizing<Vec<u8>>,
    /// The bytes of standard error that came before those in `stderr`.
    pub stderr_dropped: u64,
    /// The limit that stopped the run, if one did.
    pub stopped: Option<Limit>,
}

impl fmt::Debug for Output {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Output")
            .field("exit", &self.exit)
            .field("stdout_bytes", &self.stdout.len())
            .field("stderr_bytes", &self.stderr.len())
            .field("stderr_dropped", &self.stderr_dropped)
            .field("stopped", &self.stopped)
            .finish()
    }
}

impl Output {
    /// No limit stopped the run, and the program ended by itself with code 0.
    #[must_use]
    pub const fn success(&self) -> bool {
        self.stopped.is_none() && self.exit.success()
    }
}

/// How long the pipes are given to end after the tree was ended, before they are given up: only
/// something outside the tree can still hold one.
const SETTLE: Duration = Duration::from_secs(5);
/// How long a thread told to give up at once is waited for.
const GIVE_UP: Duration = Duration::from_millis(100);

/// The threads on a run's pipes. Dropping it tells them all to give up.
struct Threads {
    stop: Arc<Stop>,
    running: Vec<JoinHandle<io::Result<()>>>,
}

impl Threads {
    fn start(&mut self, work: impl FnOnce() -> io::Result<()> + Send + 'static) -> io::Result<()> {
        let thread = thread::Builder::new()
            .name("coqui-transport run".into())
            .spawn(work)?;
        self.running.push(thread);
        Ok(())
    }

    fn finished(&self) -> bool {
        self.running.iter().all(JoinHandle::is_finished)
    }

    /// Waits until every thread has finished, `until` has passed or `enough` says so.
    fn wait(&self, until: Option<std::time::Instant>, enough: impl Fn() -> bool) {
        while !self.finished() && !deadline::passed(until) && !enough() {
            thread::sleep(POLL);
        }
    }

    /// Joins the threads that finished and tells what failed on their pipes. One still blocked is
    /// left to end when its pipe does.
    fn join(mut self) -> io::Result<()> {
        for thread in self.running.drain(..).filter(JoinHandle::is_finished) {
            thread
                .join()
                .map_err(|_| io::Error::other("a pipe thread panicked"))??;
        }
        Ok(())
    }
}

impl Drop for Threads {
    fn drop(&mut self) {
        self.stop.idle.store(true, Ordering::SeqCst);
        self.stop.now.store(true, Ordering::SeqCst);
    }
}

/// Standard output as far as it is kept.
#[derive(Default)]
struct Taken {
    bytes: Mutex<Zeroizing<Vec<u8>>>,
    over: AtomicBool,
}

impl Taken {
    /// Reads `pipe` to its end, keeping the first `limit` bytes. What follows them is read and
    /// discarded, so the program is not ended by a pipe closed under it before the run ends it.
    fn fill(&self, mut pipe: impl Read, limit: usize) -> io::Result<()> {
        let mut chunk = Zeroizing::new(alloc::vec![0_u8; 64 * 1024]);
        loop {
            let read = match pipe.read(&mut chunk) {
                Ok(0) => return Ok(()),
                Ok(read) => read,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            };
            let mut bytes = locked(&self.bytes);
            let room = limit.saturating_sub(bytes.len());
            wiped::append(&mut bytes, &chunk[..read.min(room)]);
            if read > room {
                self.over.store(true, Ordering::SeqCst);
            }
        }
    }
}

/// Writes the input and closes the pipe. A program that closed its end first has what it wanted.
fn give(mut pipe: impl Write, input: &[u8]) -> io::Result<()> {
    match pipe.write_all(input) {
        Err(error) if error.kind() != io::ErrorKind::BrokenPipe => Err(error),
        _ => Ok(()),
    }
}

impl Process {
    /// The time a [`run`](Self::run) has by default: 60 s.
    pub const DEFAULT_TIME_LIMIT: Duration = Duration::from_secs(60);
    /// The bytes of standard output a [`run`](Self::run) keeps by default: 16 MiB.
    pub const DEFAULT_MAX_STDOUT: usize = 16 * 1024 * 1024;
    /// How long a [`run`](Self::run) waits by default, once the program has ended, for its pipes to
    /// be closed by what it started: 500 ms.
    pub const DEFAULT_RUN_LINGER: Duration = Duration::from_millis(500);

    /// Runs `launch` to its end within `settings`: writes `input` to its standard input and closes
    /// it (an empty input is the end at once), reads its standard output and error meanwhile, and
    /// tells what it left.
    ///
    /// A limit reached is an answer, not an error: [`Output::stopped`] says which, beside what had
    /// been read by then. The run ends at once on a byte of standard output past
    /// [`max_stdout`](RunSettings::max_stdout), and when the
    /// [`time_limit`](RunSettings::time_limit) passes. A program that ends, or closes its input,
    /// without reading all of `input` is no error.
    ///
    /// **Nothing it started outlives the call.** Once the program has ended, what it started has the
    /// [`linger`](RunSettings::linger) to close the pipes it was given; then, or at a limit, the
    /// whole tree is ended and collected, whether or not it holds a pipe. The call leaves no thread
    /// behind, but for the one case on Windows named below.
    ///
    /// What the module says of the tree holds here, so a process out of its reach is left running:
    /// on Unix one that left the process group (Linux and Android still end it while the program
    /// and every process between them run), on Windows one started in the instant before its parent
    /// joined the job. Where the system cannot look at an ended process without collecting it
    /// (OpenBSD, Cygwin), what a program that ended by itself left running is not ended either. On
    /// Unix the call gives up its ends of the pipes such a process holds; on Windows it waits 5 s
    /// for them, and the thread on a pipe still open then stays until that pipe is closed.
    ///
    /// **The bytes may be a secret.** `input`, what was read and every buffer between are wiped from
    /// this process's memory once done with, at a limit and on an error too. An owned `Vec` is taken
    /// as it is; of a slice only the copy made here is wiped. Not wiped: the system's pipe buffers,
    /// and the arguments and environment of `launch`, so give a secret as input.
    ///
    /// The program gets no console window of its own on Windows.
    ///
    /// # Errors
    ///
    /// The program could not be started, a thread could not be started, a pipe failed, or the
    /// system refused to end the process or to tell of it. The tree is ended first, as far as the
    /// system allows.
    pub fn run(
        launch: Launch,
        input: impl Into<Vec<u8>>,
        settings: RunSettings,
    ) -> io::Result<Output> {
        let until = deadline::after(settings.time_limit);
        let input = Zeroizing::new(input.into());
        let (process, stderr) = Self::piped(
            &launch,
            ProcessSettings {
                stderr: ErrorOutput::Capture,
                stderr_tail: settings.stderr_tail,
                console: false,
            },
        )?;
        let Self {
            control,
            stdin,
            stdout,
        } = process;

        let stop = Arc::new(Stop::default());
        let mut threads = Threads {
            stop: Arc::clone(&stop),
            running: Vec::new(),
        };
        if input.is_empty() {
            drop(stdin);
        } else {
            let stdin = Stoppable::new(stdin, &stop)?;
            threads.start(move || give(stdin, &input))?;
        }
        let taken = Arc::new(Taken::default());
        let stdout = Stoppable::new(stdout, &stop)?;
        let filling = Arc::clone(&taken);
        threads.start(move || filling.fill(stdout, settings.max_stdout))?;
        if let Some(stderr) = stderr {
            let stderr = Stoppable::new(stderr, &stop)?;
            let capture = Arc::clone(&control.inner.capture);
            threads.start(move || {
                capture.drain(stderr);
                Ok(())
            })?;
        }

        let over = || taken.over.load(Ordering::SeqCst);
        let timed_out = loop {
            if over() || control.try_wait()?.is_some() {
                break false;
            }
            if deadline::passed(until) {
                break true;
            }
            thread::sleep(POLL);
        };
        if !timed_out {
            let linger = deadline::earlier(deadline::after(settings.linger), until);
            threads.wait(linger, over);
        }

        control.kill()?;
        stop.idle.store(true, Ordering::SeqCst);
        threads.wait(deadline::after(SETTLE), || false);
        stop.now.store(true, Ordering::SeqCst);
        threads.wait(deadline::after(GIVE_UP), || false);
        threads.join()?;

        let exit = control
            .try_wait()?
            .ok_or_else(|| io::Error::other("the process did not end"))?;
        let stderr = locked(&control.inner.capture.tail).bytes();
        let stopped = if over() {
            Some(Limit::Stdout)
        } else {
            timed_out.then_some(Limit::Time)
        };
        let stdout = core::mem::take(&mut *locked(&taken.bytes));
        Ok(Output {
            exit,
            stdout,
            stderr,
            stderr_dropped: control.diagnostics().dropped(),
            stopped,
        })
    }
}
