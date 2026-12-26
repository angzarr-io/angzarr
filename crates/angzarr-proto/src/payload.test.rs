//! Why: a message made in this process is handed on as the object it is, and
//! its bytes are made once, when somebody reads them (rulings 385, 479 to
//! 484). What these hold is counted by an object of their own, which nobody
//! can encode, decode or copy unseen: how often each happened, that the bytes
//! are the truth, and that whoever uses `Any`'s fields sees bytes as ever.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Barrier;

use prost::{DecodeError, Message, Name};

use super::*;
use crate::v1::{EventPage, Uuid};

/// How often its objects were encoded and decoded. An object of it has no
/// `Clone`, so none is copied.
#[derive(Default)]
struct Counts {
    encoded: AtomicUsize,
    decoded: AtomicUsize,
}

impl Counts {
    fn both(&self) -> (usize, usize) {
        let count = |count: &AtomicUsize| count.load(Ordering::SeqCst);
        (count(&self.encoded), count(&self.decoded))
    }
}

/// A message, as its author has it.
#[derive(PartialEq, Debug)]
struct Placed(u8);

impl Placed {
    fn id(&self) -> Uuid {
        Uuid {
            value: vec![self.0; 16].into(),
        }
    }
}

/// `Placed(of)`, made here, its encodings counted.
fn placed(of: u8, counts: &Arc<Counts>) -> Any {
    let counts = Arc::clone(counts);
    made(Uuid::type_url(), Placed(of), None, move |placed| {
        counts.encoded.fetch_add(1, Ordering::SeqCst);
        placed.id().encode_to_vec().into()
    })
}

fn read_placed(any: &Any, counts: &Counts) -> Result<Arc<Placed>, DecodeError> {
    read(any, |bytes| {
        counts.decoded.fetch_add(1, Ordering::SeqCst);
        Uuid::decode(bytes).map(|id| Placed(id.value.first().copied().unwrap_or_default()))
    })
}

/// `Placed(of)` as another process sent it.
fn sent(of: u8) -> Any {
    Any::from_msg(&Placed(of).id()).expect("packs")
}

fn page(any: Any) -> EventPage {
    EventPage {
        body: Some(event_page::Body::Event(any)),
        ..EventPage::default()
    }
}

fn event(page: &EventPage) -> &Any {
    match &page.body {
        Some(event_page::Body::Event(any)) => any,
        _ => panic!("an event"),
    }
}

/// Every reader of every copy is given the object that was made, and nobody
/// pays for bytes that nobody reads.
#[test]
fn an_object_reaches_its_readers_as_it_is() {
    let counts = Arc::default();
    let any = placed(7, &counts);
    let copy = any.clone();
    let first = read_placed(&any, &counts).expect("reads");
    let second = read_placed(&copy, &counts).expect("reads");
    assert_eq!(*first, Placed(7));
    assert!(Arc::ptr_eq(&first, &second));
    assert_eq!(any, copy);
    assert_eq!(counts.both(), (0, 0));
}

/// The store and a caller in another process are given the same bytes, made
/// once however many copies and threads ask for them at the same moment.
#[test]
fn an_object_is_encoded_once_for_all_its_copies() {
    let counts = Arc::default();
    let any = placed(7, &counts);
    let gate = Barrier::new(8);
    std::thread::scope(|threads| {
        for _ in 0..8 {
            let copy = any.clone();
            let gate = &gate;
            threads.spawn(move || {
                gate.wait();
                assert_eq!(copy.value, Placed(7).id().encode_to_vec());
            });
        }
    });
    assert_eq!(counts.both(), (1, 0));
}

/// A page that is written holds the same bytes, whether its event is still
/// the object or came as bytes.
#[test]
fn an_object_is_written_as_its_bytes_would_be() {
    let made = page(placed(7, &Arc::default()));
    let sent = page(sent(7));
    assert_eq!(made.encoded_len(), sent.encoded_len());
    assert_eq!(made.encode_to_vec(), sent.encode_to_vec());
    assert_eq!(made, sent);
}

/// One event read from the store for several handlers is decoded by the first
/// of them, also where they ask at the same moment.
#[test]
fn what_several_read_is_decoded_once() {
    let counts = Counts::default();
    let page = shared(page(sent(7)));
    let gate = Barrier::new(8);
    std::thread::scope(|threads| {
        for _ in 0..8 {
            let copy = page.clone();
            let (gate, counts) = (&gate, &counts);
            threads.spawn(move || {
                gate.wait();
                let read = read_placed(event(&copy), counts);
                assert_eq!(*read.expect("reads"), Placed(7));
            });
        }
    });
    assert_eq!(counts.both(), (0, 1));
}

/// A long history is gone through without its objects piling up behind its
/// pages: what one reader decodes is that reader's alone.
#[test]
fn what_one_reads_is_not_kept() {
    let counts = Counts::default();
    let any = sent(7);
    let read = read_placed(&any, &counts).expect("reads");
    assert!(Arc::into_inner(read).is_some());
}

/// Bytes that a newer build wrote hold a field that this one does not know.
/// They are handed on as they came, however often they were read.
#[test]
fn what_came_as_bytes_is_written_as_it_came() {
    let mut odd = Placed(7).id().encode_to_vec();
    odd.extend([0xfa, 0x3e, 1, 9]);
    let came = Any {
        type_url: Uuid::type_url(),
        value: odd.clone().into(),
    };
    let page = shared(page(came));
    let read = read_placed(event(&page), &Counts::default());
    assert_eq!(*read.expect("reads"), Placed(7));
    assert_eq!(event(&page).value, odd);
}

/// Two copies of one crate in a program have two types of one name. The one
/// that did not make the object is given its own, from the bytes.
#[test]
fn another_type_of_the_same_name_is_read_through_the_bytes() {
    let counts = Arc::default();
    let any = placed(7, &counts);
    let read = read(&any, Uuid::decode).expect("reads");
    assert_eq!(*read, Placed(7).id());
    assert_eq!(counts.both(), (1, 0));
}

/// Bytes that are no such message fail each of their readers with the
/// decoder's own error, not only the first.
#[test]
fn what_does_not_decode_fails_every_reader() {
    let page = shared(page(Any {
        type_url: Uuid::type_url(),
        value: vec![0xff].into(),
    }));
    for _ in 0..2 {
        read_placed(event(&page), &Counts::default()).expect_err("no Uuid");
    }
}

/// The stream that an object's root field names, and the object itself, are
/// known of one that was made here, and of no other: bytes say nothing until
/// they are decoded.
#[test]
fn only_what_was_made_here_tells_of_its_object() {
    let cover = Cover {
        aggregate: "order".to_string(),
        ..Cover::default()
    };
    let any = made(String::new(), Placed(7), Some(cover.clone()), |_| {
        panic!("nobody reads its bytes")
    });
    assert_eq!(stream(&any), Some(&cover));
    let held = object(&any).and_then(|object| object.downcast_ref());
    assert_eq!(held, Some(&Placed(7)));
    let sent = shared(page(sent(7)));
    assert_eq!(stream(event(&sent)), None);
    assert!(object(event(&sent)).is_none());
}

/// Code that takes the value off as a buffer, or as bytes of its own, does so
/// as it does of a `Bytes`, whichever it holds.
#[test]
fn a_value_is_used_as_bytes_are() {
    let bytes = Bytes::from(Placed(7).id().encode_to_vec());
    let shared_page = shared(page(sent(7)));
    for value in [
        placed(7, &Arc::default()).value,
        event(&shared_page).value.clone(),
        sent(7).value,
    ] {
        assert_eq!(value, bytes);
        assert_eq!(value, bytes.to_vec());
        assert_eq!(value, bytes[..]);
        assert_eq!(value, &bytes[..]);
        assert_eq!(format!("{value:?}"), format!("{bytes:?}"));
        assert_eq!(Bytes::from(value.clone()), bytes);
        assert_eq!(Vec::from(value.clone()), bytes.to_vec());
        let mut left = value.clone();
        assert_eq!(left.copy_to_bytes(2).as_ptr(), value.as_ptr());
        left.advance(1);
        assert_eq!(left.chunk(), &bytes[3..]);
        assert_eq!(left.remaining(), bytes.len() - 3);
        assert_eq!(value.as_ref(), bytes);
    }
}
