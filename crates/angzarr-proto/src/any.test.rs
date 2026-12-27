//! Why: this `Any` exists so a payload is shared, not copied, as
//! it passes through. These pin that: a clone (each consumer's copy of a
//! page) and a decode from a `Bytes` buffer both alias the payload's one
//! allocation, and packing and the prost-types conversions keep the bytes
//! and the type URL; and that on the wire it is the generated message.

use bytes::Bytes;
use prost::Message;

use super::*;
use crate::v1::{EventPage, Uuid};

fn packed() -> Any {
    Any::from_msg(&Uuid {
        value: Bytes::from_static(&[7; 16]),
    })
    .expect("pack")
}

/// A cloned `Any` is a refcount on the same payload: a copy here would
/// make every fan-out cost the payload's size per consumer.
#[test]
fn a_clone_shares_the_payload() {
    let any = packed();
    let clone = any.clone();
    assert_eq!(any.value.as_ptr(), clone.value.as_ptr());
}

/// A page decoded from a `Bytes` buffer holds its payload as a slice of
/// that buffer: the read's bytes are the payload's, never copied out.
#[test]
fn a_page_decoded_from_bytes_slices_the_buffer() {
    let payload = vec![42u8; 4096];
    let page = EventPage {
        body: Some(crate::v1::event_page::Body::Event(Any {
            type_url: "type.googleapis.com/test.Big".into(),
            value: payload.clone().into(),
        })),
        ..EventPage::default()
    };
    let buffer = Bytes::from(page.encode_to_vec());
    let decoded = EventPage::decode(buffer.clone()).expect("decode");
    let Some(crate::v1::event_page::Body::Event(any)) = decoded.body else {
        panic!("an event page");
    };
    assert_eq!(any.value, payload);
    let within = buffer.as_ptr_range();
    assert!(
        within.contains(&any.value.as_ptr()),
        "the payload is a slice of the read buffer"
    );
}

/// `from_msg` names the message's type and encodes it, as prost-types'
/// `Any::from_msg` does, so packed payloads read the same either way.
#[test]
fn from_msg_matches_prost_types() {
    let id = Uuid {
        value: Bytes::from_static(&[7; 16]),
    };
    let ours = Any::from_msg(&id).expect("pack");
    let theirs = prost_types::Any::from_msg(&id).expect("pack");
    assert_eq!(ours.type_url, theirs.type_url);
    assert_eq!(ours.value, theirs.value);
    assert_eq!(Uuid::decode(ours.value).expect("decode"), id);
}

/// The edge conversions keep type URL and bytes, both ways.
#[test]
fn converts_to_and_from_prost_types() {
    let ours = packed();
    let theirs = prost_types::Any::from(ours.clone());
    assert_eq!(theirs.type_url, ours.type_url);
    assert_eq!(theirs.value, ours.value.to_vec());
    assert_eq!(Any::from(theirs), ours);
}

/// Every event ever stored was written by the generated message: this one
/// writes the same bytes, and reads them back, a payload in pieces and a field
/// that nobody knows included.
#[test]
fn it_reads_and_writes_as_the_generated_message() {
    let ours = packed();
    let theirs = wire::Any {
        type_url: ours.type_url.clone(),
        value: Bytes::from(ours.value.clone()),
    };
    let bytes = theirs.encode_to_vec();
    assert_eq!(ours.encode_to_vec(), bytes);
    assert_eq!(ours.encoded_len(), bytes.len());
    let untyped = Any {
        type_url: String::new(),
        ..ours.clone()
    };
    let generated = wire::Any {
        type_url: String::new(),
        ..theirs.clone()
    };
    assert_eq!(untyped.encode_to_vec(), generated.encode_to_vec());
    assert_eq!(Any::type_url(), wire::Any::type_url());

    // The type URL alone, a field 1000, then the rest: one message to protobuf.
    let mut pieces = wire::Any {
        value: Bytes::new(),
        ..theirs.clone()
    }
    .encode_to_vec();
    pieces.extend([0xc2, 0x3e, 1, 9]);
    pieces.extend(bytes);
    assert_eq!(Any::decode(&*pieces).expect("decodes"), ours);

    let mut cleared = ours;
    cleared.clear();
    assert_eq!(cleared, Any::default());
}

/// A value that is no `Any` is refused, as the generated message refuses it.
#[test]
fn bytes_that_are_no_any_are_refused() {
    let theirs = wire::Any::decode(&[0x08, 1][..]).expect_err("no string");
    let ours = Any::decode(&[0x08, 1][..]).expect_err("no string");
    assert_eq!(ours.to_string(), theirs.to_string());
}

/// The allocations of this thread, counted beside the system's allocator.
mod counted {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::cell::Cell;

    thread_local! {
        // Const-initialized and without a destructor: reading it never
        // allocates, so the allocator may.
        static MADE: Cell<usize> = const { Cell::new(0) };
    }

    struct Counting;

    // SAFETY: every call is the system allocator's, with its arguments
    // unchanged; the count beside it touches no allocation.
    unsafe impl GlobalAlloc for Counting {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let _ = MADE.try_with(|made| made.set(made.get() + 1));
            System.alloc(layout)
        }

        unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
            System.dealloc(pointer, layout);
        }
    }

    #[global_allocator]
    static ALLOCATOR: Counting = Counting;

    /// How many allocations `work` makes on this thread.
    pub fn during(work: impl FnOnce()) -> usize {
        let before = MADE.get();
        work();
        MADE.get() - before
    }
}

/// A payload is measured once for every message around it, and a book has one
/// for every event: a copy of its type URL each time is an allocation each time.
#[test]
fn measuring_and_writing_copy_nothing() {
    let any = packed();
    let mut written = Vec::with_capacity(any.encoded_len());
    let allocations = counted::during(|| {
        assert_eq!(any.encoded_len(), written.capacity());
        any.encode(&mut written).expect("it has room");
    });
    assert_eq!(allocations, 0);
}
