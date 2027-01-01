//! Editing a document in place, for tools that rewrite files people also edit
//! by hand: push, remove or replace one item of a sequence, and every byte
//! outside that item stays as written, comments and blank lines included.
//!
//! A [`Document`] keeps the text. Each edit finds the sequence by a path of
//! mapping keys, splices the item's lines, and parses the result: the edit
//! applies only if the new text reads back as the old value with exactly that
//! change, so an edit never leaves a document that means something else.
//!
//! What belongs to an item: its lines, the comment lines directly above it
//! (no blank line between) indented no deeper than its dash, and comment lines
//! directly below it indented deeper than its dash. Removing an item also
//! removes one blank line where two would otherwise meet, or where one would
//! be left between a key and its first item; emptying a sequence leaves
//! the blank lines after it as they are.
//!
//! A mapping entry is edited the same way: [`Document::set`],
//! [`Document::remove_key`] and [`Document::rename_key`] find the mapping by
//! a path of keys and sequence items ([`Seg`]) and change only that entry's
//! lines (a rename, only its key), and
//! [`Document::update_to`] brings the whole document to a target value
//! through such edits, so only what differs is rewritten.
//!
//! A new item is written with [`crate::write`]'s layout at the sequence's own
//! indent, `flow_depth` levels counted from the item. A flow sequence
//! (`[a, b]`) stays on its line while every item is a scalar, and becomes a
//! block otherwise; one split across lines is written back on its key's
//! line, keeping that line's comment. Removing the last item of a block sequence writes `[]`,
//! so the value stays an empty sequence rather than becoming null.

use std::fmt;

use coded_diagnostic::{code, Arg, Diagnostic};

use crate::{
    flow, inline, is_item, scalar_text, split_key, strip_comment, value_of, write, At, Error,
    Origin, Value,
};

/// A document's text and the value it reads as.
#[derive(Clone, Debug)]
pub struct Document {
    bom: bool,
    lines: Vec<Raw>,
    /// The lines that say something, as the text was read.
    meaningful: Vec<Meaningful>,
    value: Value,
}

/// One meaningful line: its first raw line, its indent, its text and its last raw line.
type Meaningful = (usize, usize, String, usize);

/// One line of the text and the line ending after it (`\n`, `\r\n`, or empty
/// for a last line without one).
#[derive(Clone, Debug, PartialEq, Eq)]
struct Raw {
    text: String,
    eol: String,
}

/// An edit that could not be made, and the path it was given.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EditError {
    pub path: Vec<String>,
    pub problem: EditProblem,
}

/// Why an edit could not be made.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EditProblem {
    /// A key on the path is not there.
    NotFound,
    /// The path goes through a value that is not a mapping.
    NotAMapping,
    /// The path ends at a value that is not a sequence.
    NotASequence,
    /// The path goes into a flow collection (`{a: [b]}`), which is edited as a
    /// whole line, never inside.
    InsideFlow,
    /// The sequence has no item at `index`.
    NoSuchItem { index: usize, len: usize },
    /// The key on a sequence item's dash line (`- name: x`), which is edited
    /// only with the whole item.
    ItemFirstKey,
    /// The edited text would not read back as the value intended. A bug in
    /// this module, refused rather than written.
    Unfaithful,
    /// A rename onto `key`, which the mapping already has.
    KeyExists { key: String },
}

/// One step of a path into a document: a mapping key, or a sequence item by
/// index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Seg<'a> {
    Key(&'a str),
    Item(usize),
}

impl Document {
    /// Read `src`. It must parse; the text is kept exactly, a byte-order mark
    /// and line endings included.
    pub fn parse(src: &str) -> Result<Document, Error> {
        let (bom, body) = match src.strip_prefix('\u{feff}') {
            Some(body) => (true, body),
            None => (false, src),
        };
        Document::read(bom, split(body))
    }

    /// The document of these `lines`, which must parse.
    fn read(bom: bool, lines: Vec<Raw>) -> Result<Document, Error> {
        let body: String = (lines.iter())
            .map(|l| format!("{}{}", l.text, l.eol))
            .collect();
        let read = crate::lines(&body)?;
        let meaningful = (read.iter())
            .map(|l| (l.no - 1, l.indent, l.text.to_string(), l.last - 1))
            .collect();
        let value = value_of(read)?;
        Ok(Document {
            bom,
            lines,
            meaningful,
            value,
        })
    }

    /// This document with its text edited to `lines`, if that reads as `expected`.
    fn take(&mut self, lines: Vec<Raw>, expected: &Value) -> Result<(), EditProblem> {
        match Document::read(self.bom, lines) {
            Ok(edited) if edited.value == *expected => {
                *self = edited;
                Ok(())
            }
            _ => Err(EditProblem::Unfaithful),
        }
    }

    /// The value the text reads as.
    pub fn value(&self) -> &Value {
        &self.value
    }

    /// The text.
    pub fn text(&self) -> String {
        let mut out = String::from(if self.bom { "\u{feff}" } else { "" });
        for l in &self.lines {
            out.push_str(&l.text);
            out.push_str(&l.eol);
        }
        out
    }

    /// The text, consuming the document.
    pub fn into_string(self) -> String {
        self.text()
    }

    /// Append `item` to the sequence at `path`. A missing last key is added,
    /// at the end of its mapping; a key with no value gets a sequence.
    pub fn push(
        &mut self,
        path: &[&str],
        item: &Value,
        flow_depth: usize,
    ) -> Result<(), EditError> {
        self.edit(path, Op::Push(item, flow_depth))
    }

    /// Remove item `index` of the sequence at `path`.
    pub fn remove(&mut self, path: &[&str], index: usize) -> Result<(), EditError> {
        self.edit(path, Op::Remove(index))
    }

    /// Replace item `index` of the sequence at `path` with `item`, keeping the
    /// comment lines above it.
    pub fn replace(
        &mut self,
        path: &[&str],
        index: usize,
        item: &Value,
        flow_depth: usize,
    ) -> Result<(), EditError> {
        self.edit(path, Op::Replace(index, item, flow_depth))
    }

    /// Set `key` in the mapping at `path` to `value`: an existing entry is
    /// rewritten in place, keeping its key as spelled and any comment on its
    /// line; a missing one goes at the end of the mapping. `value` is written
    /// with [`crate::write`]'s layout, `flow_depth` levels counted from the
    /// entry. Only the entry's lines change.
    pub fn set(
        &mut self,
        path: &[Seg<'_>],
        key: &str,
        value: &Value,
        flow_depth: usize,
    ) -> Result<(), EditError> {
        self.map_edit(path, key, MapOp::Set(value, flow_depth))
    }

    /// Take `key` out of the mapping at `path`, with the comment lines directly
    /// above it (no deeper than its key) and the deeper ones directly below
    /// it.
    pub fn remove_key(&mut self, path: &[Seg<'_>], key: &str) -> Result<(), EditError> {
        self.map_edit(path, key, MapOp::Remove)
    }

    /// Rename `from` to `to` in the mapping at `path`, in its place: only the
    /// key on the entry's line is rewritten, its value, the spacing after the
    /// colon and any comment staying as written. Renaming a key to itself
    /// does nothing.
    pub fn rename_key(&mut self, path: &[Seg<'_>], from: &str, to: &str) -> Result<(), EditError> {
        let mut full = path.to_vec();
        full.push(Seg::Key(from));
        let fail = |problem| EditError {
            path: seg_path(&full),
            problem,
        };
        let view = View::descend(self, path).map_err(|p| EditError {
            path: seg_path(path),
            problem: p,
        })?;
        let KeyLine { at, key, .. } = view
            .key_line(from)
            .map_err(fail)?
            .ok_or_else(|| fail(EditProblem::NotFound))?;
        if at == 0 && view.dash_first {
            return Err(fail(EditProblem::ItemFirstKey));
        }
        if from == to {
            return Ok(());
        }
        let mut expected = self.value.clone();
        let Some(Value::Map(entries)) = value_at(&mut expected, path) else {
            return Err(fail(EditProblem::NotAMapping));
        };
        if entries.iter().any(|(k, _)| k == to) {
            return Err(fail(EditProblem::KeyExists {
                key: to.to_string(),
            }));
        }
        for (k, _) in entries.iter_mut().filter(|(k, _)| k == from) {
            *k = to.to_string();
        }
        let raw = view.raw(at);
        let text = &self.lines[raw].text;
        let indent = indent_of(text);
        let mut lines = self.lines.clone();
        lines[raw].text = format!(
            "{}{}{}",
            &text[..indent],
            scalar_text(to, At::Key),
            &text[indent + key.len()..]
        );
        self.take(lines, &expected).map_err(fail)
    }

    /// Edit the document until it reads as `target` (up to the order of
    /// mapping keys: a key `target` adds goes at the end of its mapping),
    /// changing only the entries and items whose values differ, at the
    /// deepest level an edit can be made. Everything else stays as written.
    /// `flow_depth` counts from the root, as for [`crate::write`]. On an error
    /// the document is left as it was.
    pub fn update_to(&mut self, target: &Value, flow_depth: usize) -> Result<(), EditError> {
        let before = self.clone();
        let current = self.value.clone();
        let reached = self.reach(&mut Vec::new(), &current, target, flow_depth);
        match reached {
            Ok(()) if same(&self.value, target) => Ok(()),
            Ok(()) => {
                *self = before;
                Err(EditError {
                    path: Vec::new(),
                    problem: EditProblem::Unfaithful,
                })
            }
            Err(e) => {
                *self = before;
                Err(e)
            }
        }
    }

    /// Bring the value at `path` from `old` to `new`; an error means the
    /// caller must replace it whole.
    fn reach<'v>(
        &mut self,
        path: &mut Vec<Seg<'v>>,
        old: &'v Value,
        new: &'v Value,
        flow_depth: usize,
    ) -> Result<(), EditError> {
        if old == new {
            return Ok(());
        }
        let depth = flow_depth.saturating_sub(path.len());
        match (old, new) {
            (Value::Map(was), Value::Map(now)) => {
                for (k, _) in was {
                    if !now.iter().any(|(n, _)| n == k) {
                        self.remove_key(path, k)?;
                    }
                }
                for (k, v) in now {
                    match was.iter().find(|(o, _)| o == k) {
                        Some((_, ov)) => {
                            path.push(Seg::Key(k));
                            let deeper = self.reach(path, ov, v, flow_depth);
                            path.pop();
                            if deeper.is_err() {
                                self.set(path, k, v, depth)?;
                            }
                        }
                        None => self.set(path, k, v, depth)?,
                    }
                }
                Ok(())
            }
            (Value::Seq(was), Value::Seq(now)) if was.len() == now.len() => {
                for (i, (ov, nv)) in was.iter().zip(now).enumerate() {
                    if ov == nv {
                        continue;
                    }
                    path.push(Seg::Item(i));
                    let deeper = self.reach(path, ov, nv, flow_depth);
                    path.pop();
                    if let Err(e) = deeper {
                        let keys: Option<Vec<&str>> = path
                            .iter()
                            .map(|seg| match seg {
                                Seg::Key(k) => Some(*k),
                                Seg::Item(_) => None,
                            })
                            .collect();
                        match keys {
                            Some(keys) => self.replace(&keys, i, nv, depth)?,
                            None => return Err(e),
                        }
                    }
                }
                Ok(())
            }
            _ => Err(EditError {
                path: seg_path(path),
                problem: EditProblem::NotAMapping,
            }),
        }
    }

    fn map_edit(&mut self, path: &[Seg<'_>], key: &str, op: MapOp) -> Result<(), EditError> {
        let mut full = path.to_vec();
        full.push(Seg::Key(key));
        let fail = |problem| EditError {
            path: seg_path(&full),
            problem,
        };
        let view = View::descend(self, path).map_err(|p| EditError {
            path: seg_path(path),
            problem: p,
        })?;

        let mut expected = self.value.clone();
        let parent = value_at(&mut expected, path).ok_or_else(|| fail(EditProblem::NotAMapping))?;
        let found = view.entry(key, &self.lines).map_err(fail)?;
        if (found.as_ref()).is_some_and(|(line, _)| line.at == 0 && view.dash_first) {
            return Err(fail(EditProblem::ItemFirstKey));
        }
        let Value::Map(entries) = parent else {
            return Err(fail(EditProblem::NotAMapping));
        };
        match op {
            MapOp::Set(value, _) => match entries.iter_mut().find(|(k, _)| k == key) {
                Some((_, v)) => *v = value.clone(),
                None => entries.push((key.to_string(), value.clone())),
            },
            MapOp::Remove => {
                let i = entries
                    .iter()
                    .position(|(k, _)| k == key)
                    .ok_or_else(|| fail(EditProblem::NotFound))?;
                entries.remove(i);
            }
        }

        let mut lines = self.lines.clone();
        match (op, found) {
            (MapOp::Set(value, flow_depth), Some((line, end))) => {
                let mut new = entry_lines(key, value, view.indent, flow_depth);
                let at = view.key_at(&line);
                let first = &self.lines[at.raw].text;
                let value_text = new[0].text.trim_start_matches(' ')
                    [scalar_text(key, At::Key).len() + 1..]
                    .trim_start()
                    .to_string();
                new[0].text = rekey(first, at, &value_text);
                lines.splice(at.raw..=end, new);
            }
            (MapOp::Set(value, flow_depth), None) => {
                let after = view.append_after(&self.lines);
                lines.splice(
                    after + 1..after + 1,
                    entry_lines(key, value, view.indent, flow_depth),
                );
            }
            (MapOp::Remove, Some((line, end))) => {
                let mut start = view.raw(line.at);
                while start > 0
                    && comment_only(&lines[start - 1].text).is_some_and(|i| i <= view.indent)
                {
                    start -= 1;
                }
                lines.drain(start..=end);
                // One blank line where two would meet, and none left trailing.
                let blank_before = start > 0 && blank(&lines[start - 1].text);
                if blank_before && lines.get(start).is_none_or(|l| blank(&l.text)) {
                    lines.remove(start - 1);
                }
            }
            (MapOp::Remove, None) => return Err(fail(EditProblem::NotFound)),
        }
        let lines = normalize_eol(lines, &self.lines);
        self.take(lines, &expected).map_err(fail)
    }

    fn edit(&mut self, path: &[&str], op: Op) -> Result<(), EditError> {
        let fail = |problem| EditError {
            path: path.iter().map(|k| k.to_string()).collect(),
            problem,
        };
        // The mappings on the way are found as a mapping edit finds them;
        // the last key is the sequence's.
        let (parents, key) = match path.split_last() {
            Some((key, parents)) => (parents, Some(*key)),
            None => (path, None),
        };
        let parents: Vec<Seg<'_>> = parents.iter().map(|k| Seg::Key(k)).collect();
        let place = View::descend(self, &parents)
            .and_then(|view| view.sequence(key, matches!(op, Op::Push(..)), &self.lines))
            .map_err(fail)?;

        let mut expected = self.value.clone();
        let seq = expected_seq(&mut expected, path);
        let len = seq.len();
        match op {
            Op::Push(item, _) => seq.push(item.clone()),
            Op::Remove(index) | Op::Replace(index, ..) if index >= len => {
                return Err(fail(EditProblem::NoSuchItem { index, len }))
            }
            Op::Remove(index) => {
                seq.remove(index);
            }
            Op::Replace(index, item, _) => seq[index] = item.clone(),
        }
        let items = seq.clone();

        let mut lines = self.lines.clone();
        splice(&mut lines, &place, &op, &items);
        let lines = normalize_eol(lines, &self.lines);
        self.take(lines, &expected).map_err(fail)
    }
}

#[derive(Clone, Copy)]
enum Op<'a> {
    Push(&'a Value, usize),
    Remove(usize),
    Replace(usize, &'a Value, usize),
}

/// The sequence at `path` in `v`, made one if the last key is missing or
/// null. [`View::sequence`] has already checked the path, so this does not
/// fail.
fn expected_seq<'v>(v: &'v mut Value, path: &[&str]) -> &'v mut Vec<Value> {
    let mut at = v;
    for key in path {
        at = at.entry(key);
    }
    if !matches!(at, Value::Seq(_)) {
        *at = Value::Seq(Vec::new());
    }
    match at {
        Value::Seq(items) => items,
        _ => unreachable!("just made a sequence"),
    }
}

fn split(body: &str) -> Vec<Raw> {
    let pieces: Vec<&str> = body.split('\n').collect();
    let last = pieces.len() - 1;
    let mut out = Vec::new();
    for (i, piece) in pieces.iter().enumerate() {
        if i < last {
            match piece.strip_suffix('\r') {
                Some(text) => out.push(Raw {
                    text: text.to_string(),
                    eol: "\r\n".to_string(),
                }),
                None => out.push(Raw {
                    text: piece.to_string(),
                    eol: "\n".to_string(),
                }),
            }
        } else if !piece.is_empty() {
            out.push(Raw {
                text: piece.to_string(),
                eol: String::new(),
            });
        }
    }
    out
}

/// Give every line but the last an ending, the one `old` mostly uses, and the
/// last one an ending only if `old`'s last line had one.
fn normalize_eol(mut lines: Vec<Raw>, old: &[Raw]) -> Vec<Raw> {
    let eol = old
        .iter()
        .find(|l| !l.eol.is_empty())
        .map_or("\n", |l| l.eol.as_str())
        .to_string();
    let final_newline = old.last().is_none_or(|l| !l.eol.is_empty());
    let n = lines.len();
    for (i, l) in lines.iter_mut().enumerate() {
        if i + 1 < n {
            if l.eol.is_empty() {
                l.eol = eol.clone();
            }
        } else if !final_newline {
            l.eol.clear();
        } else if l.eol.is_empty() {
            l.eol = eol.clone();
        }
    }
    lines
}

fn blank(text: &str) -> bool {
    text.trim_matches([' ', '\t']).is_empty()
}

fn indent_of(text: &str) -> usize {
    text.len() - text.trim_start_matches(' ').len()
}

/// A line holding only a comment, and its indent.
fn comment_only(text: &str) -> Option<usize> {
    text.trim_start_matches(' ')
        .starts_with('#')
        .then(|| indent_of(text))
}

/// Where a key is written: its raw line, and how much of that the key takes, its colon
/// and the space after it too.
#[derive(Clone, Copy)]
struct KeyAt {
    raw: usize,
    len: usize,
}

/// Where the sequence an edit works on is, by raw line.
enum Place {
    /// A block sequence: its items' indent, and each item's first raw line
    /// and the last raw line of its last meaningful line, `last` the last
    /// one's. `key` is where the key is that it is the value of.
    Block {
        key: Option<KeyAt>,
        indent: usize,
        items: Vec<(usize, usize)>,
        last: (usize, usize),
    },
    /// A value on the key's own line (a flow sequence, or null written `~`),
    /// its last line `end` (a flow sequence split across lines ends below),
    /// and the key's indent.
    Inline {
        key: KeyAt,
        end: usize,
        indent: usize,
    },
    /// A key with nothing under it.
    Empty { key: usize, indent: usize },
    /// A key that is not there yet: it goes after line `after`, at `indent`.
    Missing {
        key: String,
        after: usize,
        indent: usize,
    },
}

/// The first raw line of the item `(first, end)` with the comments above
/// it, and its last with the deeper comments below it.
fn item_span(lines: &[Raw], (first, end): (usize, usize), indent: usize) -> (usize, usize) {
    let mut start = first;
    while start > 0 && comment_only(&lines[start - 1].text).is_some_and(|i| i <= indent) {
        start -= 1;
    }
    (start, with_deeper_comments(lines, end, indent))
}

/// Raw line `end`, or the last of the comment lines directly below it
/// indented deeper than `indent`: they belong to what ends at `end` (an
/// item, an entry), not to what follows.
fn with_deeper_comments(lines: &[Raw], mut end: usize, indent: usize) -> usize {
    while end + 1 < lines.len() && comment_only(&lines[end + 1].text).is_some_and(|i| i > indent) {
        end += 1;
    }
    end
}

/// `item` written as a block sequence item at `indent`.
fn item_lines(item: &Value, indent: usize, flow_depth: usize) -> Vec<Raw> {
    let pad = " ".repeat(indent);
    write(&Value::Seq(vec![item.clone()]), flow_depth)
        .lines()
        .map(|l| Raw {
            text: format!("{pad}{l}"),
            eol: String::new(),
        })
        .collect()
}

/// The line `text` of the key `at` with its value replaced by `value` (empty for
/// none), keeping the key and any comment as written.
fn rekey(text: &str, at: KeyAt, value: &str) -> String {
    let body = strip_comment(text).trim_end_matches([' ', '\t']);
    let comment = &text[body.len()..];
    let key = body[..at.len].trim_end_matches([' ', '\t']);
    if value.is_empty() {
        format!("{key}{comment}")
    } else {
        format!("{key} {value}{comment}")
    }
}

fn line(text: String) -> Raw {
    Raw {
        text,
        eol: String::new(),
    }
}

fn splice(lines: &mut Vec<Raw>, place: &Place, op: &Op, items: &[Value]) {
    match place {
        Place::Block {
            key,
            indent,
            items: spans,
            last,
        } => match *op {
            Op::Push(item, flow_depth) => {
                let (_, end) = item_span(lines, *last, *indent);
                let mut new = Vec::new();
                if spans.len() >= 2 {
                    let (_, prev_end) = item_span(lines, spans[spans.len() - 2], *indent);
                    let (start, _) = item_span(lines, *last, *indent);
                    // From the previous item's last line, which is never
                    // blank, to this one's first.
                    if lines[prev_end..start].iter().any(|l| blank(&l.text)) {
                        new.push(line(String::new()));
                    }
                }
                new.extend(item_lines(item, *indent, flow_depth));
                lines.splice(end + 1..end + 1, new);
            }
            Op::Replace(index, item, flow_depth) => {
                let (_, end) = item_span(lines, spans[index], *indent);
                lines.splice(spans[index].0..=end, item_lines(item, *indent, flow_depth));
            }
            Op::Remove(index) => {
                let (start, end) = item_span(lines, spans[index], *indent);
                lines.drain(start..=end);
                if items.is_empty() {
                    match key {
                        Some(k) => lines[k.raw].text = rekey(&lines[k.raw].text, *k, "[]"),
                        None => lines.insert(start, line(format!("{}[]", " ".repeat(*indent)))),
                    }
                }
                let before_blank = start > 0 && blank(&lines[start - 1].text);
                let after_blank = start < lines.len() && blank(&lines[start].text);
                // A blank left under the key goes only if an item follows
                // it; emptied, the sequence is `[]` on the key's line.
                let first_left = index == 0 && !items.is_empty();
                if after_blank && (before_blank || first_left) {
                    lines.remove(start);
                } else if before_blank && index + 1 == spans.len() {
                    lines.remove(start - 1);
                }
            }
        },
        Place::Inline { key, end, indent } => {
            let (k, indent) = (key.raw, *indent);
            // A flow sequence split across lines is written back on the
            // key's line: its other lines go.
            lines.drain(k + 1..=*end);
            let whole = Value::Seq(items.to_vec());
            match flow(&whole).filter(|t| !t.is_empty()) {
                Some(text) => lines[k].text = rekey(&lines[k].text, *key, &text),
                None => {
                    lines[k].text = rekey(&lines[k].text, *key, "");
                    let new: Vec<Raw> = items
                        .iter()
                        .flat_map(|i| item_lines(i, indent + 2, depth_of(op)))
                        .collect();
                    lines.splice(k + 1..k + 1, new);
                }
            }
        }
        Place::Empty { key, indent } => {
            let k = *key;
            let new: Vec<Raw> = items
                .iter()
                .flat_map(|i| item_lines(i, indent + 2, depth_of(op)))
                .collect();
            lines.splice(k + 1..k + 1, new);
        }
        Place::Missing { key, after, indent } => {
            let mut new = vec![line(format!(
                "{}{}:",
                " ".repeat(*indent),
                scalar_text(key, At::Key)
            ))];
            new.extend(
                items
                    .iter()
                    .flat_map(|i| item_lines(i, indent + 2, depth_of(op))),
            );
            lines.splice(after + 1..after + 1, new);
        }
    }
}

fn depth_of(op: &Op) -> usize {
    match *op {
        Op::Push(_, d) | Op::Replace(_, _, d) => d,
        Op::Remove(_) => 2,
    }
}

#[derive(Clone, Copy)]
enum MapOp<'a> {
    Set(&'a Value, usize),
    Remove,
}

fn seg_path(path: &[Seg<'_>]) -> Vec<String> {
    path.iter()
        .map(|seg| match seg {
            Seg::Key(k) => k.to_string(),
            Seg::Item(i) => i.to_string(),
        })
        .collect()
}

/// The value at `path` in `v`, if the path is there.
fn value_at<'v>(v: &'v mut Value, path: &[Seg<'_>]) -> Option<&'v mut Value> {
    let mut at = v;
    for seg in path {
        at = match seg {
            Seg::Key(k) => at.get_mut(k)?,
            Seg::Item(i) => match at {
                Value::Seq(items) => items.get_mut(*i)?,
                _ => return None,
            },
        };
    }
    Some(at)
}

/// Equal, up to the order of mapping keys.
fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Map(x), Value::Map(y)) => {
            x.len() == y.len()
                && x.iter().all(|(k, v)| {
                    y.iter()
                        .find(|(n, _)| n == k)
                        .is_some_and(|(_, w)| same(v, w))
                })
        }
        (Value::Seq(x), Value::Seq(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(v, w)| same(v, w))
        }
        _ => a == b,
    }
}

/// `key: value` written as a mapping entry at `indent`.
fn entry_lines(key: &str, value: &Value, indent: usize, flow_depth: usize) -> Vec<Raw> {
    let pad = " ".repeat(indent);
    write(
        &Value::Map(vec![(key.to_string(), value.clone())]),
        flow_depth,
    )
    .lines()
    .map(|l| Raw {
        text: format!("{pad}{l}"),
        eol: String::new(),
    })
    .collect()
}

/// The meaningful lines of one mapping (or sequence) a path leads to. An
/// item's first line is seen without its dash, at its content's indent;
/// `dash_first` says the first line is such a line.
struct View {
    lines: Vec<Meaningful>,
    dash_first: bool,
    /// The indent new keys go at.
    indent: usize,
    /// The raw line of the view's last line, which new keys go after.
    after: usize,
}

/// A key's line in a mapping: which of the view's lines it is, the key as written, and
/// what follows its colon there.
struct KeyLine<'v> {
    at: usize,
    key: &'v str,
    rest: &'v str,
}

impl View {
    /// The view `path` leads to in `document`.
    fn descend(document: &Document, path: &[Seg<'_>]) -> Result<View, EditProblem> {
        let lines = document.meaningful.clone();
        let mut view = View {
            dash_first: false,
            indent: lines.first().map_or(0, |l| l.1),
            after: lines.last().map_or(0, |l| l.3),
            lines,
        };
        for seg in path {
            view = match seg {
                Seg::Key(k) => view.value_of(k)?,
                Seg::Item(i) => view.item(*i)?,
            };
        }
        Ok(view)
    }

    fn raw(&self, i: usize) -> usize {
        self.lines[i].0
    }

    /// Where the key of `line` is written. Not for an item's first line, whose key
    /// follows the dash.
    fn key_at(&self, line: &KeyLine<'_>) -> KeyAt {
        let (raw, indent, text, _) = &self.lines[line.at];
        KeyAt {
            raw: *raw,
            len: indent + text.len() - line.rest.len(),
        }
    }

    fn is_mapping(&self) -> bool {
        self.lines
            .first()
            .is_some_and(|(_, _, t, _)| !is_item(t) && split_key(t).is_some())
    }

    /// `key`'s line in this mapping, `None` when the key isn't there.
    fn key_line(&self, key: &str) -> Result<Option<KeyLine<'_>>, EditProblem> {
        if !self.is_mapping() {
            return Err(EditProblem::NotAMapping);
        }
        let indent = self.lines[0].1;
        let named = |written: &str| match inline(written, Origin::on(0), 0) {
            Ok(read) => read.as_str() == Some(key),
            Err(_) => false,
        };
        let mut keys = self.lines.iter().enumerate().filter_map(|(at, line)| {
            let (_, ind, text, _) = line;
            let (key, rest) = split_key(text).filter(|_| *ind == indent && !is_item(text))?;
            Some(KeyLine { at, key, rest })
        });
        Ok(keys.find(|line| named(line.key)))
    }

    /// `key`'s line in this mapping and the last raw line of its entry, in
    /// `lines` (the document's): its value's lines and the deeper comments
    /// directly below them. `None` when the key isn't there.
    fn entry(&self, key: &str, lines: &[Raw]) -> Result<Option<(KeyLine<'_>, usize)>, EditProblem> {
        let Some(line) = self.key_line(key)? else {
            return Ok(None);
        };
        let at = line.at;
        // The key's line is the last when its value has none of its own.
        let end = self.lines[self.value_end(at) - 1].3;
        Ok(Some((
            line,
            with_deeper_comments(lines, end, self.lines[at].1),
        )))
    }

    /// One past the last line of the value of the key at `at`: `at + 1` when
    /// the value is on the key's line or empty.
    fn value_end(&self, at: usize) -> usize {
        let indent = self.lines[at].1;
        let mut end = at + 1;
        let same_indent_seq =
            end < self.lines.len() && self.lines[end].1 == indent && is_item(&self.lines[end].2);
        while end < self.lines.len()
            && (self.lines[end].1 > indent
                || same_indent_seq && self.lines[end].1 == indent && is_item(&self.lines[end].2))
        {
            end += 1;
        }
        end
    }

    fn value_of(&self, key: &str) -> Result<View, EditProblem> {
        if !self.is_mapping() {
            return Err(EditProblem::NotAMapping);
        }
        let KeyLine { at, rest, .. } = self.key_line(key)?.ok_or(EditProblem::NotFound)?;
        if !rest.is_empty() {
            return Err(if rest.starts_with('{') || rest.starts_with('[') {
                EditProblem::InsideFlow
            } else {
                EditProblem::NotAMapping
            });
        }
        let end = self.value_end(at);
        // A key with no value is null, not a mapping to edit in.
        View::of(self.lines[at + 1..end].to_vec(), false)
    }

    /// A view of `lines`, which must hold something to edit.
    fn of(lines: Vec<Meaningful>, dash_first: bool) -> Result<View, EditProblem> {
        let (Some(first), Some(last)) = (lines.first(), lines.last()) else {
            return Err(EditProblem::NotAMapping);
        };
        Ok(View {
            indent: first.1,
            after: last.3,
            dash_first,
            lines,
        })
    }

    fn item(&self, index: usize) -> Result<View, EditProblem> {
        if !self.lines.first().is_some_and(|(_, _, t, _)| is_item(t)) {
            return Err(EditProblem::NotASequence);
        }
        let indent = self.lines[0].1;
        let starts: Vec<usize> = (0..self.lines.len())
            .filter(|&i| self.lines[i].1 == indent && is_item(&self.lines[i].2))
            .collect();
        let Some(&start) = starts.get(index) else {
            return Err(EditProblem::NoSuchItem {
                index,
                len: starts.len(),
            });
        };
        let end = starts.get(index + 1).copied().unwrap_or(self.lines.len());
        let (raw, _, text, last) = &self.lines[start];
        let rest = text[1..].trim_start_matches(' ');
        let mut lines = Vec::new();
        let dash_first = !rest.is_empty();
        if dash_first {
            lines.push((
                *raw,
                indent + (text.len() - rest.len()),
                rest.to_string(),
                *last,
            ));
        }
        lines.extend(self.lines[start + 1..end].iter().cloned());
        View::of(lines, dash_first)
    }

    /// Where the sequence a sequence edit works on is: the value of `key` in
    /// this mapping, or, with no key, this view itself. With `push`, a
    /// missing key is a place to add it, after the mapping's last entry and
    /// the deeper comments below it, as [`Document::set`] adds one.
    fn sequence(&self, key: Option<&str>, push: bool, lines: &[Raw]) -> Result<Place, EditProblem> {
        let Some(key) = key else {
            return Self::block_sequence(&self.lines, None);
        };
        let Some(line) = self.key_line(key)? else {
            if !push {
                return Err(EditProblem::NotFound);
            }
            return Ok(Place::Missing {
                key: key.to_string(),
                after: self.append_after(lines),
                indent: self.indent,
            });
        };
        let (at, rest) = (line.at, line.rest);
        let (raw, indent, _, end) = &self.lines[at];
        if !rest.is_empty() {
            return match inline(rest, Origin::on(0), 0) {
                Ok(Value::Seq(_) | Value::Null) => Ok(Place::Inline {
                    key: self.key_at(&line),
                    end: *end,
                    indent: *indent,
                }),
                _ => Err(EditProblem::NotASequence),
            };
        }
        let value = &self.lines[at + 1..self.value_end(at)];
        if value.is_empty() {
            return Ok(Place::Empty {
                key: *raw,
                indent: *indent,
            });
        }
        Self::block_sequence(value, Some(self.key_at(&line)))
    }

    /// `value`, some of this view's lines, as a block sequence, the value
    /// of the key at `key`.
    fn block_sequence(value: &[Meaningful], key: Option<KeyAt>) -> Result<Place, EditProblem> {
        let Some((_, indent, first, _)) = value.first() else {
            return Err(EditProblem::NotASequence);
        };
        let starts: Vec<usize> = (0..value.len())
            .filter(|&i| value[i].1 == *indent && is_item(&value[i].2))
            .collect();
        let items: Vec<(usize, usize)> = starts
            .iter()
            .enumerate()
            .map(|(n, &s)| {
                (
                    value[s].0,
                    value[starts.get(n + 1).map_or(value.len(), |&e| e) - 1].3,
                )
            })
            .collect();
        let (true, Some(&last)) = (is_item(first), items.last()) else {
            return Err(EditProblem::NotASequence);
        };
        Ok(Place::Block {
            key,
            indent: *indent,
            items,
            last,
        })
    }

    /// The raw line a new key goes after: the view's last line and the
    /// deeper comment lines directly below it.
    fn append_after(&self, lines: &[Raw]) -> usize {
        with_deeper_comments(lines, self.after, self.indent)
    }
}

// ------------------------------------------------------------------ errors

fn path_text(path: &[String]) -> String {
    if path.is_empty() {
        "the root".to_string()
    } else {
        path.join(".")
    }
}

impl fmt::Display for EditError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for EditError {}

impl Diagnostic for EditError {
    fn code(&self) -> &str {
        match self.problem {
            EditProblem::NotFound => code!("edit-not-found"),
            EditProblem::NotAMapping => code!("edit-not-a-mapping"),
            EditProblem::NotASequence => code!("edit-not-a-sequence"),
            EditProblem::InsideFlow => code!("edit-inside-flow"),
            EditProblem::NoSuchItem { .. } => code!("edit-no-such-item"),
            EditProblem::ItemFirstKey => code!("edit-item-first-key"),
            EditProblem::Unfaithful => code!("edit-unfaithful"),
            EditProblem::KeyExists { .. } => code!("edit-key-exists"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        let mut args = vec![("path", Arg::from(path_text(&self.path)))];
        match &self.problem {
            EditProblem::NoSuchItem { index, len } => {
                args.push(("index", Arg::from(*index)));
                args.push(("len", Arg::from(*len)));
            }
            EditProblem::KeyExists { key } => args.push(("key", Arg::from(key.as_str()))),
            _ => {}
        }
        args
    }
}

/// One value of every edit error, for the catalog parity test.
pub(crate) fn diagnostic_samples() -> Vec<Box<dyn Diagnostic>> {
    let path = vec!["packages".to_string()];
    [
        EditProblem::NotFound,
        EditProblem::NotAMapping,
        EditProblem::NotASequence,
        EditProblem::InsideFlow,
        EditProblem::NoSuchItem { index: 3, len: 2 },
        EditProblem::ItemFirstKey,
        EditProblem::Unfaithful,
        EditProblem::KeyExists { key: "name".into() },
    ]
    .into_iter()
    .map(|problem| {
        Box::new(EditError {
            path: path.clone(),
            problem,
        }) as Box<dyn Diagnostic>
    })
    .collect()
}

#[cfg(test)]
#[path = "edit.test.rs"]
mod tests;

#[cfg(test)]
#[path = "edit_map.test.rs"]
mod edit_map_tests;
