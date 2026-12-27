//! The carrier, as a reactor meets it: outside, and one for every process. It
//! keeps what it was asked under the key it was asked with.

use std::sync::{Arc, Mutex};

use angzarr_embedded::v1::Uuid;

#[derive(Clone, Debug, Default)]
pub struct Carrier(Arc<Mutex<Books>>);

/// What the carrier was asked to do, each in the order it was asked.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Books {
    /// Each booking made: the key it was asked with, and the address.
    pub booked: Vec<(Uuid, String)>,
    /// Each booking called off.
    pub called_off: Vec<String>,
    /// The address of each label printed.
    pub printed: Vec<String>,
}

impl Carrier {
    /// What it was asked to do so far.
    pub fn books(&self) -> Books {
        self.0.lock().expect("no call panicked").clone()
    }

    /// The booking made under `key`, if one was.
    pub async fn find(&self, key: &Uuid) -> Option<String> {
        let books = self.books();
        let at = books.booked.iter().position(|(booked, _)| booked == key)?;
        Some(name(at))
    }

    /// A booking to `address` under `key`.
    pub async fn book(&self, key: &Uuid, address: &str) -> String {
        let booked = &mut self.0.lock().expect("no call panicked").booked;
        booked.push((key.clone(), address.to_string()));
        name(booked.len() - 1)
    }

    pub async fn is_called_off(&self, booking: &str) -> bool {
        (self.books().called_off.iter()).any(|called| called == booking)
    }

    pub async fn call_off(&self, booking: &str) {
        let called_off = &mut self.0.lock().expect("no call panicked").called_off;
        called_off.push(booking.to_string());
    }

    pub async fn print(&self, address: &str) {
        let printed = &mut self.0.lock().expect("no call panicked").printed;
        printed.push(address.to_string());
    }
}

/// The carrier's name for the booking it made as its `at`th.
fn name(at: usize) -> String {
    format!("booking-{at}")
}
