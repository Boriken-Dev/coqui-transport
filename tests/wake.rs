//! `Channel::wake`: a blocked `receive` returns early with a timeout, the channel stays usable.

mod support;

use std::sync::Arc;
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

#[test]
fn a_wake_does_not_hide_a_message_that_is_already_held() {
    let (reader, writer) = streams();
    writer.send(b"held").unwrap();
    thread::sleep(Duration::from_millis(100));
    reader.wake();
    assert_eq!(reader.receive(WAIT).unwrap(), Some(b"held".to_vec()));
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
