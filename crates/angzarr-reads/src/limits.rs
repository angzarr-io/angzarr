//! [`Limits`]: how many pages and bytes one book may carry.

use angzarr_proto::v1::EventPage;
use prost::Message;

/// The size of one book an answer is cut into: at most `max_pages` pages
/// and `max_bytes` of encoded pages. A book always holds a page, so one
/// larger than `max_bytes` travels alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    pub max_pages: usize,
    pub max_bytes: usize,
}

impl Limits {
    /// 1000 pages and 3 MiB: well under a transport's 4 MiB message.
    pub const DEFAULT: Limits = Limits {
        max_pages: 1000,
        max_bytes: 3 << 20,
    };

    /// `pages`, in order, cut into books within the limits. A cut never
    /// falls inside an upcast split: every part of one stored event travels
    /// in the same book (upcasting.md, section 7), so a split is placed whole,
    /// and one larger than a book travels alone.
    pub fn chunks(&self, pages: Vec<EventPage>) -> Vec<Vec<EventPage>> {
        let mut books = Vec::new();
        let mut book: Vec<EventPage> = Vec::new();
        let mut bytes = 0usize;
        for event in events(pages) {
            let size: usize = event.iter().map(Message::encoded_len).sum();
            let full = !book.is_empty()
                && (book.len().saturating_add(event.len()) > self.max_pages
                    || bytes.saturating_add(size) > self.max_bytes);
            if full {
                books.push(std::mem::take(&mut book));
                bytes = 0;
            }
            bytes = bytes.saturating_add(size);
            book.extend(event);
        }
        if !book.is_empty() {
            books.push(book);
        }
        books
    }
}

/// `pages` grouped by the stored event each is or is a part of: a split's
/// parts together, any other page alone.
fn events(pages: Vec<EventPage>) -> Vec<Vec<EventPage>> {
    let mut events: Vec<Vec<EventPage>> = Vec::new();
    for page in pages {
        match events.last_mut() {
            Some(event) if is_part_of(&page, event) => event.push(page),
            _ => events.push(vec![page]),
        }
    }
    events
}

/// Whether `page` is a later part of the split `event` began.
fn is_part_of(page: &EventPage, event: &[EventPage]) -> bool {
    let sub = page.sequence.as_ref().map_or(0, |at| at.sub);
    sub > 0 && event.first().map(EventPage::plain_sequence) == Some(page.plain_sequence())
}

impl Default for Limits {
    fn default() -> Limits {
        Limits::DEFAULT
    }
}

#[cfg(test)]
#[path = "limits.test.rs"]
mod tests;
