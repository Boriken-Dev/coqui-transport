//! `Channel::wake`: a blocked `receive` returns early with a timeout, the channel stays usable.

mod support;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use coqui_transport::frame::LengthPrefix;
use coqui_transport::memory;
use coqui_transport::mux::Mux;
use coqui_transport::{Channel, Failure, StreamChannel};
use support::WAIT;

/// Far longer than any wake takes, so a receive that waits it out is plainly the failure.
const LONG: Option<Duration> = Some(Duration::from_secs(30));
/// How soon a woken receive must return: generous for a loaded machine, a tiny fraction of `LONG`.
const PROMPT: Duration = Duration::from_secs(2);

fn streams() -> (StreamChannel, StreamChannel) {
    let (one, other) = memory::pipe(1 << 16);
    (
        StreamChannel::start(one, LengthPrefix::u32_le()).unwrap(),
        StreamChannel::start(other, LengthPrefix::u32_le()).unwrap(),
    )
}

/// Blocks a receive on `reader`, wakes it from this thread, and checks it returned a timeout at once.
fn woken_from_another_thread(reader: &Arc<dyn Channel>) {
    let blocked = Arc::clone(reader);
    let handle = thread::spawn(move || {
        let started = Instant::now();
        (blocked.receive(LONG), started.elapsed())
    });
    thread::sleep(Duration::from_millis(100));
    let woke = Instant::now();
    reader.wake();
    let (outcome, _) = handle.join().unwrap();
    assert_eq!(outcome, Err(Failure::Timeout));
    assert!(woke.elapsed() < PROMPT, "took {:?}", woke.elapsed());
}

fn usable_after(reader: &dyn Channel, writer: &dyn Channel) {
    writer.send(b"after").unwrap();
    assert_eq!(reader.receive(WAIT).unwrap(), Some(b"after".to_vec()));
    reader.send(b"back").unwrap();
    assert_eq!(writer.receive(WAIT).unwrap(), Some(b"back".to_vec()));
    assert!(!reader.is_closed());
}

#[test]
fn a_stream_channel_receive_returns_at_once_on_wake_and_the_channel_goes_on() {
    let (reader, writer) = streams();
    let reader: Arc<dyn Channel> = Arc::new(reader);
    woken_from_another_thread(&reader);
    usable_after(&*reader, &writer);
}

#[test]
fn a_wake_with_no_receive_blocked_ends_the_next_one_only() {
    let (reader, writer) = streams();
    reader.wake();
    let started = Instant::now();
    assert_eq!(reader.receive(LONG), Err(Failure::Timeout));
    assert!(started.elapsed() < PROMPT);
    // The wake was spent: the next receive waits for its own timeout.
    let started = Instant::now();
    assert_eq!(
        reader.receive(Some(Duration::from_millis(150))),
        Err(Failure::Timeout)
    );
    assert!(started.elapsed() >= Duration::from_millis(100));
    usable_after(&reader, &writer);
}

/// What `reader` holds, asked for beside a wake. A timeout says the message had not arrived, so it is asked for again; one every
/// time says a wake hides it.
fn held_beside_a_wake(reader: &dyn Channel) -> Vec<u8> {
    for nap in [50, 200, 1000, 5000] {
        thread::sleep(Duration::from_millis(nap));
        reader.wake();
        match reader.receive(WAIT) {
            Err(Failure::Timeout) => {}
            next => return next.unwrap().unwrap(),
        }
    }
    panic!("a wake hides a message that is held");
}

#[test]
fn a_wake_does_not_hide_a_message_that_is_already_held() {
    let (reader, writer) = streams();
    writer.send(b"held").unwrap();
    assert_eq!(held_beside_a_wake(&reader), b"held");
    // Returning the message spent the wake.
    assert_eq!(
        reader.receive(Some(Duration::from_millis(100))),
        Err(Failure::Timeout)
    );
}

#[test]
fn a_boxed_channel_forwards_wake() {
    let (reader, writer) = streams();
    let reader: Arc<dyn Channel> = Arc::new(Box::new(reader) as Box<dyn Channel>);
    woken_from_another_thread(&reader);
    usable_after(&*reader, &writer);
}

#[test]
fn a_mux_channel_receive_returns_at_once_on_wake_and_the_channel_goes_on() {
    let (one, other) = streams();
    let near = Mux::start(one).unwrap();
    let far = Mux::start(other).unwrap();
    let reader: Arc<dyn Channel> = Arc::new(near.channel(1).unwrap());
    let writer = far.channel(1).unwrap();
    woken_from_another_thread(&reader);
    usable_after(&*reader, &writer);
}

#[test]
fn waking_one_mux_channel_leaves_the_others_blocked() {
    let (one, other) = streams();
    let near = Mux::start(one).unwrap();
    let _far = Mux::start(other).unwrap();
    let woken = near.channel(1).unwrap();
    let other = near.channel(2).unwrap();
    woken.wake();
    assert_eq!(woken.receive(LONG), Err(Failure::Timeout));
    let started = Instant::now();
    assert_eq!(
        other.receive(Some(Duration::from_millis(150))),
        Err(Failure::Timeout)
    );
    assert!(started.elapsed() >= Duration::from_millis(100));
}

#[test]
fn the_default_wake_does_nothing() {
    struct Silent;
    impl Channel for Silent {
        fn send(&self, _: &[u8]) -> Result<(), Failure> {
            Ok(())
        }
        fn receive(&self, _: Option<Duration>) -> Result<Option<Vec<u8>>, Failure> {
            Ok(None)
        }
        fn close(&self) {}
    }
    Silent.wake();
}

#[test]
fn a_wake_with_no_unwake_still_ends_the_next_receive_early() {
    let (reader, _writer) = streams();
    reader.wake();
    let started = Instant::now();
    assert_eq!(reader.receive(LONG), Err(Failure::Timeout));
    assert!(started.elapsed() < PROMPT);
}

#[test]
fn an_unwake_leaves_the_next_receive_waiting_out_its_timeout() {
    let (reader, writer) = streams();
    reader.wake();
    reader.unwake();
    let started = Instant::now();
    assert_eq!(
        reader.receive(Some(Duration::from_millis(300))),
        Err(Failure::Timeout)
    );
    assert!(started.elapsed() >= Duration::from_millis(250));
    usable_after(&reader, &writer);
}

#[test]
fn an_unwake_after_a_message_arrived_leaves_the_message() {
    let (reader, writer) = streams();
    reader.wake();
    writer.send(b"held").unwrap();
    thread::sleep(Duration::from_millis(100));
    reader.unwake();
    assert_eq!(reader.receive(WAIT).unwrap(), Some(b"held".to_vec()));
}

#[test]
fn an_unwake_of_a_mux_channel_and_through_a_box_waits_out_the_timeout() {
    let (one, other) = streams();
    let near = Mux::start(one).unwrap();
    let _far = Mux::start(other).unwrap();
    let channel: Box<dyn Channel> = Box::new(near.channel(1).unwrap());
    channel.wake();
    channel.unwake();
    let started = Instant::now();
    assert_eq!(
        channel.receive(Some(Duration::from_millis(300))),
        Err(Failure::Timeout)
    );
    assert!(started.elapsed() >= Duration::from_millis(250));
}

#[test]
fn the_default_unwake_does_nothing() {
    struct Silent;
    impl Channel for Silent {
        fn send(&self, _: &[u8]) -> Result<(), Failure> {
            Ok(())
        }
        fn receive(&self, _: Option<Duration>) -> Result<Option<Vec<u8>>, Failure> {
            Ok(None)
        }
        fn close(&self) {}
    }
    Silent.unwake();
}

/// What `can_wake` promises, over many short rounds so the wake lands before, inside and after the wait: each `wake` ends one
/// `receive` that has no timeout, a cancelled one ends none, and a `close` ends the last.
fn keeps_its_promise(reader: &Arc<dyn Channel>, writer: &dyn Channel) {
    const ROUNDS: u32 = 2000;
    assert!(reader.can_wake());
    let (ended, ends) = mpsc::channel();
    let blocked = Arc::clone(reader);
    let handle = thread::spawn(move || {
        for _ in 0..ROUNDS {
            ended.send(blocked.receive(None)).unwrap();
        }
    });
    for round in 0..ROUNDS {
        for _ in 0..(round % 50) * 20 {
            std::hint::spin_loop();
        }
        reader.wake();
        assert_eq!(
            ends.recv_timeout(PROMPT * 5),
            Ok(Err(Failure::Timeout)),
            "round {round}"
        );
    }
    handle.join().unwrap();
    reader.wake();
    reader.unwake();
    assert_eq!(
        reader.receive(Some(Duration::from_millis(20))),
        Err(Failure::Timeout)
    );
    usable_after(&**reader, writer);
    let blocked = Arc::clone(reader);
    let handle = thread::spawn(move || blocked.receive(None));
    thread::sleep(Duration::from_millis(20));
    reader.close();
    assert_eq!(handle.join().unwrap(), Ok(None));
}

#[test]
fn a_channel_that_can_be_woken_ends_a_receive_with_no_timeout_every_time() {
    let (reader, writer) = streams();
    keeps_its_promise(&(Arc::new(reader) as Arc<dyn Channel>), &writer);
    let (reader, writer) = streams();
    let boxed: Box<dyn Channel> = Box::new(reader);
    keeps_its_promise(&(Arc::new(boxed) as Arc<dyn Channel>), &writer);
    let (one, other) = streams();
    let near = Mux::start(one).unwrap();
    let far = Mux::start(other).unwrap();
    let reader: Arc<dyn Channel> = Arc::new(near.channel(1).unwrap());
    keeps_its_promise(&reader, &far.channel(1).unwrap());
}

/// A carrier that counts how often a `receive` returns, and can be woken or not.
struct Counted {
    inner: StreamChannel,
    /// Receives begun, and those over.
    begun: Arc<AtomicUsize>,
    returned: Arc<AtomicUsize>,
    wakes: bool,
    /// How long its own close takes, as one that waits for a peer does.
    closing: Duration,
}

impl Channel for Counted {
    fn send(&self, message: &[u8]) -> Result<(), Failure> {
        self.inner.send(message)
    }
    fn receive(&self, timeout: Option<Duration>) -> Result<Option<Vec<u8>>, Failure> {
        self.begun.fetch_add(1, Ordering::SeqCst);
        let next = self.inner.receive(timeout);
        self.returned.fetch_add(1, Ordering::SeqCst);
        next
    }
    fn close(&self) {
        thread::sleep(self.closing);
        self.inner.close();
    }
    fn wake(&self) {
        if self.wakes {
            self.inner.wake();
        }
    }
    fn can_wake(&self) -> bool {
        self.wakes
    }
}

#[test]
fn the_default_channel_and_a_box_of_one_cannot_be_woken() {
    let (inner, _writer) = streams();
    let plain: Box<dyn Channel> = Box::new(Counted {
        inner,
        begun: Arc::default(),
        returned: Arc::default(),
        wakes: false,
        closing: Duration::ZERO,
    });
    assert!(!plain.can_wake());
    struct Silent;
    impl Channel for Silent {
        fn send(&self, _: &[u8]) -> Result<(), Failure> {
            Ok(())
        }
        fn receive(&self, _: Option<Duration>) -> Result<Option<Vec<u8>>, Failure> {
            Ok(None)
        }
        fn close(&self) {}
    }
    assert!(!Silent.can_wake());
}

#[test]
fn an_idle_mux_never_comes_back_from_a_carrier_that_can_be_woken_and_still_closes_at_once() {
    for wakes in [true, false] {
        let (inner, _peer) = streams();
        let returned = Arc::new(AtomicUsize::new(0));
        let mux = Mux::start(Counted {
            inner,
            begun: Arc::default(),
            returned: Arc::clone(&returned),
            wakes,
            closing: Duration::ZERO,
        })
        .unwrap();
        thread::sleep(Duration::from_secs(1));
        let count = returned.load(Ordering::SeqCst);
        // The carrier that cannot be woken shows the count counts.
        assert_eq!(count == 0, wakes, "{count} returns in a second");
        let closing = Instant::now();
        mux.close();
        assert!(closing.elapsed() < PROMPT, "took {:?}", closing.elapsed());
    }
}

#[test]
fn a_closing_mux_stops_its_reader_before_a_slow_carrier_has_closed() {
    let (inner, _peer) = streams();
    let (begun, returned) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let mux = Mux::start(Counted {
        inner,
        begun: Arc::clone(&begun),
        returned: Arc::clone(&returned),
        wakes: true,
        closing: PROMPT * 2,
    })
    .unwrap();
    // A close before the reader waits has nothing to end.
    while begun.load(Ordering::SeqCst) == 0 {
        thread::sleep(Duration::from_millis(1));
    }
    thread::scope(|scope| {
        scope.spawn(|| mux.close());
        let asked = Instant::now();
        while returned.load(Ordering::SeqCst) == 0 {
            assert!(asked.elapsed() < PROMPT, "the reader waits for the close");
            thread::sleep(Duration::from_millis(5));
        }
    });
}
