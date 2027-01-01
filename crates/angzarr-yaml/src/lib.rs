//! A strict subset of YAML, read and written: content files a person edits by
//! hand and a tool rewrites.
//!
//! Supported: block mappings (`key: value`, `key:` then an indented block),
//! block sequences (`- item`, including `- key: value` starting a mapping),
//! flow sequences `[a, b]` and flow mappings `{a: 1, b: 2}` (on one line or
//! split across lines, each break a space, with comments and blank lines
//! between; a quoted scalar in them stays on one line; a comma may end
//! one, and a `: ` ends a plain value in one, so `[a: b]` is refused),
//! plain and quoted scalars, block scalars as a key's or an item's value (literal `|`,
//! folded `>`, each with `-` to strip the final line break or `+` to keep
//! the empty lines after it), `#` comments, and an empty value as null. Not
//! supported, and refused rather than misread, inside a flow collection as
//! outside one: anchors and aliases, tags, a block scalar's indentation
//! indicator (`|2`) or one standing alone on its line or in a flow
//! collection, multiple documents and document markers (`---`, `...`, and
//! at column 0 either one before a space and more: `--- text`), tabs for
//! indentation. In a flow collection an empty entry (`[a, , b]`) and a `#`
//! with no space before it (`[a,#b]`) are refused too, as YAML refuses
//! them. Its tests hold it to the official YAML test suite
//! (`conformance.test.rs`, `testdata/yaml-test-suite-unsupported.txt`).
//!
//! A plain scalar may go on onto the lines under it (YAML 1.2 §7.3.3):
//! lines deeper than its key (or dash), or at its own indent when it stands
//! alone on its line, folded into one value: each line break between two
//! lines of text a space, each empty line between them a line break (§6.5),
//! the space around each line dropped. A comment ends it. A line there that
//! would read as a key (`b: 2`) or an item (`- b`) is refused, not read as
//! text: YAML ends a plain scalar at `: `, and a dash there is most often an
//! item indented too deep. A quoted scalar does not span lines.
//!
//! A block scalar's content is the lines under its header indented deeper
//! than its key (or dash), at the first one's indent or deeper, and the
//! empty lines among them; inside it `#` and quotes are text.
//!
//! Text: whitespace in the grammar is ASCII space and tab, as YAML defines
//! it. Indentation is spaces; a `#` starts a comment at the start of a line
//! or after a space or tab, outside quotes; a quote opens a quoted scalar
//! only where a scalar starts, so `l'épée` is plain. Any other space
//! character (U+00A0, U+3000, ...) is content, and one at the start of a line
//! is refused rather than taken as indentation. Lines end in `\n` or `\r\n`;
//! a lone `\r` is refused, not read as a line break. One leading byte-order
//! mark is skipped.
//!
//! Double-quoted scalars take the escapes `\\` `\"` `\n` `\t` `\r` `\0`,
//! `\uXXXX` and `\UXXXXXXXX`; any other escape is an error. A `\u` or `\U`
//! must name a Unicode scalar value: UTF-16 surrogates, paired or not, are
//! refused, because YAML's `\u` is one character, not a UTF-16 unit (an
//! astral character is `\U0001F5E1`, or just the character). Single quotes
//! take `''` for a quote.
//!
//! The writer writes a scalar plain only when the reader reads it back
//! unchanged, and otherwise double-quotes it, escaping the control characters
//! (C0, DEL, C1), U+2028, U+2029 and U+FEFF. A multi-line string in block
//! style is written as a literal block scalar (`|`, `|-` or `|+`) when that
//! reads back the same: nothing escaped but its line breaks, and a first
//! line of text that does not start with a space. Every written document
//! parses back to the value written, if that value nests no deeper than
//! the reader reads.
//!
//! Collections nest at most 64 deep ([`MAX_DEPTH`]), block and flow
//! levels counted together (`a: [[x]]` is three): a deeper document is
//! refused ([`ParseProblem::NestedTooDeep`]), never read by a recursion
//! that could run out of stack and abort the process. A file a person
//! edits nests a handful of levels; 64 is far past any, and reading 64
//! levels takes little of even a small thread's stack. A block sequence
//! is read in time in proportion to its length.
//!
//! Every scalar is kept as its text: there is no type coercion, so `no`
//! stays `"no"` and `1.10` stays `"1.10"`. The reader of a value decides what
//! it means. Mappings keep their order.
//!
//! Keys compare by bytes, with no Unicode normalization: `é` (U+00E9) and
//! `e` + U+0301 look the same and are two different keys. Normalizing would
//! need Unicode's tables, a dependency this crate does not take. Callers should
//! keep ids (keys and the names other content refers to) ASCII, which
//! [`is_ascii_id`] checks; display text in values can be any Unicode.
//!
//! A document that does not parse gives an [`Error`]: the line and a
//! [`ParseProblem`]. Every error here is an [`coded_diagnostic::Diagnostic`],
//! with its en-US messages in `locales/en-US/messages.ftl` ([`EN_US`]).
//!
//! [`decode`] turns a [`Value`] into any serde type, strictly: scalars parsed
//! only as the type asks, unknown keys refused (under an untagged enum or
//! `#[serde(flatten)]`, only as strictly as the types under them), every
//! failure a key path and a code.
//! [`variables`] gives each setting of such a type an environment variable, and
//! lays those that are set over a document before it is decoded.
//! [`versioned`] loads documents stamped with a root `schema_version` (or a
//! key the kind names), running registered migrations up to the version the
//! code reads. [`edit`] changes
//! one sequence item of a document in place and leaves every other byte,
//! comments included, as written.

pub mod decode;
pub mod edit;
mod error;
pub mod variables;
pub mod versioned;

use std::borrow::Cow;
use std::iter::Peekable;

pub use decode::{from_value, DecodeError};
pub use error::{Error, ParseProblem};

/// A YAML value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Value {
    Null,
    Scalar(String),
    Seq(Vec<Value>),
    Map(Vec<(String, Value)>),
}

/// Whether `s` is an ASCII id: non-empty, and only ASCII letters, digits,
/// `_`, `-` and `.`. Such ids have one spelling, so they compare as the
/// reader expects without Unicode normalization.
pub fn is_ascii_id(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}

fn err<T>(line: usize, problem: ParseProblem) -> Result<T, Error> {
    Err(Error { line, problem })
}

impl Value {
    pub fn scalar(s: impl Into<String>) -> Value {
        Value::Scalar(s.into())
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::Scalar(s) => Some(s),
            _ => None,
        }
    }

    pub fn as_seq(&self) -> Option<&[Value]> {
        match self {
            Value::Seq(v) => Some(v),
            _ => None,
        }
    }

    pub fn as_map(&self) -> Option<&[(String, Value)]> {
        match self {
            Value::Map(m) => Some(m),
            _ => None,
        }
    }

    /// The value at `key`, if this is a mapping that has it.
    pub fn get(&self, key: &str) -> Option<&Value> {
        self.as_map()?
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v)
    }

    /// The value at `key`, mutably, if this is a mapping that has it.
    pub fn get_mut(&mut self, key: &str) -> Option<&mut Value> {
        match self {
            Value::Map(m) => m.iter_mut().find(|(k, _)| k == key).map(|(_, v)| v),
            _ => None,
        }
    }

    /// Take `key` out of this mapping, keeping the rest in order. None if
    /// this is not a mapping or has no such key.
    pub fn remove(&mut self, key: &str) -> Option<Value> {
        let Value::Map(m) = self else { return None };
        let i = m.iter().position(|(k, _)| k == key)?;
        Some(m.remove(i).1)
    }

    /// The value at `key`, inserted as null if missing. Panics on a
    /// non-mapping.
    pub fn entry(&mut self, key: &str) -> &mut Value {
        let Value::Map(m) = self else {
            panic!("entry({key:?}) on a value that is not a mapping")
        };
        let i = match m.iter().position(|(k, _)| k == key) {
            Some(i) => i,
            None => {
                m.push((key.to_string(), Value::Null));
                m.len() - 1
            }
        };
        &mut m[i].1
    }

    /// Lay `patch` over this value: mappings merge key by key (recursively),
    /// sequences append, anything else is replaced.
    pub fn merge(&mut self, patch: &Value) {
        match (self, patch) {
            (Value::Map(mine), Value::Map(theirs)) => {
                for (k, v) in theirs {
                    match mine.iter_mut().find(|(mk, _)| mk == k) {
                        Some((_, mv)) => mv.merge(v),
                        None => mine.push((k.clone(), v.clone())),
                    }
                }
            }
            (Value::Seq(mine), Value::Seq(theirs)) => mine.extend(theirs.iter().cloned()),
            (me, other) => *me = other.clone(),
        }
    }
}

// ---------------------------------------------------------------- reading

/// One meaningful line: its number, indentation, and text without the
/// comment or trailing space. A line ending in a block scalar's header
/// (`key: |`, `- >-`) holds the scalar's value, read from the lines under
/// it, and `last` is the last of them that carries the value (text, or an
/// empty line a `+` keeps). A line opening a flow collection it does not
/// close holds the lines up to the one that closes it, joined, and `last`
/// is that one; `breaks` says where in `text` each later line's piece
/// starts, and that line's number, so an error names the line it is on.
/// Otherwise `last` is `no` and `breaks` is empty.
struct Line<'a> {
    no: usize,
    last: usize,
    indent: usize,
    text: Cow<'a, str>,
    block: Option<String>,
    breaks: Vec<(usize, usize)>,
}

/// A block scalar's header: literal (`|`) or folded (`>`), and its chomping.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct Header {
    folded: bool,
    chomp: Chomp,
}

/// What a block scalar does with its final line break and the empty lines
/// after its last content: clip keeps one break, strip none, keep all.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Chomp {
    Clip,
    Strip,
    Keep,
}

/// `s` as a supported block scalar header: `|` or `>`, then `-`, `+` or
/// nothing. An indentation indicator (`|2`) is not supported.
fn header(s: &str) -> Option<Header> {
    let mut chars = s.chars();
    let folded = match chars.next()? {
        '|' => false,
        '>' => true,
        _ => return None,
    };
    let chomp = match chars.next() {
        None => Chomp::Clip,
        Some('-') => Chomp::Strip,
        Some('+') => Chomp::Keep,
        Some(_) => return None,
    };
    chars.next().is_none().then_some(Header { folded, chomp })
}

/// The header a line at `indent` ends in, if it is a block scalar's value,
/// and the indent its content must be deeper than: the key's column for
/// `key: |`, the dash's for `- |`.
fn block_header(text: &str, indent: usize) -> Option<(Header, usize)> {
    let (mut col, mut t, mut dash) = (indent, text, None);
    while is_item(t) {
        let rest = t[1..].trim_start_matches(SPACE);
        dash = Some(col);
        col += t.len() - rest.len();
        t = rest;
    }
    if let (Some(h), Some(dash)) = (header(t), dash) {
        return Some((h, dash));
    }
    let (_, rest) = split_key(t)?;
    header(rest).map(|h| (h, col))
}

/// A block scalar's value: its content lines, with the content indent taken
/// off, read as `h` says. Trailing empty lines are the chomping's.
fn block_value(content: &[&str], h: Header) -> String {
    let last = content.iter().rposition(|l| !l.is_empty());
    let (body, trailing) = match last {
        Some(i) => (&content[..=i], content.len() - i - 1),
        None => (&content[..0], content.len()),
    };
    let mut out = String::new();
    if h.folded {
        // A line break between two lines of text is a space, one before an
        // empty line is dropped, and around a more-indented line it stays.
        let (mut prev, mut empties): (Option<&str>, usize) = (None, 0);
        for &line in body {
            if line.is_empty() {
                empties += 1;
                continue;
            }
            let indented = |l: &str| l.starts_with([' ', '\t']);
            match prev {
                Some(p) if indented(p) || indented(line) => out.push_str(&"\n".repeat(empties + 1)),
                Some(_) if empties == 0 => out.push(' '),
                _ => out.push_str(&"\n".repeat(empties)),
            }
            out.push_str(line);
            (prev, empties) = (Some(line), 0);
        }
    } else {
        out = body.join("\n");
    }
    match (h.chomp, last.is_some()) {
        (Chomp::Strip, _) | (Chomp::Clip, false) => {}
        (Chomp::Clip, true) => out.push('\n'),
        (Chomp::Keep, true) => out.push_str(&"\n".repeat(trailing + 1)),
        (Chomp::Keep, false) => out.push_str(&"\n".repeat(trailing)),
    }
    out
}

/// Whitespace as the grammar means it: ASCII space and tab, as in YAML. Any
/// other space character (U+00A0, U+3000, ...) is content.
const SPACE: [char; 2] = [' ', '\t'];

fn trim(s: &str) -> &str {
    s.trim_matches(SPACE)
}

/// Cut a `#` comment off: a `#` at the start or after a space or tab, outside
/// quotes. A quote opens a quoted scalar only where a scalar starts: at the
/// start, after a space or tab, or after `[` `{` `,` inside a flow
/// collection. Elsewhere (`l'épée`) it is a plain character.
fn strip_comment(s: &str) -> &str {
    &s[..scan(s, 0).cut]
}

/// One line read as [`strip_comment`] reads it, starting `depth` flow
/// collections deep (a line of a collection split across lines).
struct Scan {
    /// Where the comment starts, or the length.
    cut: usize,
    /// The flow collections still open at the end of the line.
    depth: u32,
    /// Whether a quoted scalar is still open at the end of the line.
    open_quote: bool,
}

fn scan(s: &str, mut depth: u32) -> Scan {
    let b = s.as_bytes();
    let (mut i, mut prev) = (0, b' ');
    let starts = |prev: u8, depth: u32| {
        matches!(prev, b' ' | b'\t') || depth > 0 && matches!(prev, b'[' | b'{' | b',')
    };
    while i < b.len() {
        let c = b[i];
        match c {
            b'"' | b'\'' if starts(prev, depth) => {
                i = closing_quote(b, i);
                if i == b.len() {
                    return Scan {
                        cut: i,
                        depth,
                        open_quote: true,
                    };
                }
            }
            b'#' if matches!(prev, b' ' | b'\t') => {
                return Scan {
                    cut: i,
                    depth,
                    open_quote: false,
                }
            }
            b'[' | b'{' if starts(prev, depth) => depth += 1,
            b']' | b'}' => depth = depth.saturating_sub(1),
            _ => {}
        }
        prev = c;
        i += 1;
    }
    Scan {
        cut: i,
        depth,
        open_quote: false,
    }
}

/// The flow collections a line's value leaves open: its value is what
/// follows its dashes and its key, and only one starting `[` or `{` is a
/// flow collection (`a: x[y` is a plain scalar). Zero if a quote is left
/// open: a quoted scalar does not span lines here.
fn open_flow(text: &str) -> u32 {
    let mut t = text;
    while is_item(t) {
        t = t[1..].trim_start_matches(SPACE);
    }
    if let Some((_, rest)) = split_key(t) {
        t = rest;
    }
    if !t.starts_with(['[', '{']) {
        return 0;
    }
    let s = scan(t, 0);
    if s.open_quote {
        0
    } else {
        s.depth
    }
}

/// The index of the quote closing the quoted scalar that opens at `b[open]`,
/// or the length if it never closes. Inside `"`, a backslash escapes the
/// next character; inside `'`, `''` is a quote.
fn closing_quote(b: &[u8], open: usize) -> usize {
    let q = b[open];
    let mut i = open + 1;
    while i < b.len() {
        match b[i] {
            b'\\' if q == b'"' => i += 2,
            b'\'' if q == b'\'' && b.get(i + 1) == Some(&b'\'') => i += 2,
            c if c == q => return i,
            _ => i += 1,
        }
    }
    b.len()
}

/// The lines of `src`, split at `\n`, each without a `\r` before its `\n`. A
/// carriage return anywhere else is refused, not read as a line break: no
/// editor still writes CR-only files, and inside a value it is written `\r`.
fn raw_lines(src: &str) -> impl Iterator<Item = Result<(usize, &str), Error>> {
    let last = src.split('\n').count() - 1;
    src.split('\n').enumerate().map(move |(i, raw)| {
        let line = if i < last {
            raw.strip_suffix('\r').unwrap_or(raw)
        } else {
            raw
        };
        if line.contains('\r') {
            return err(i + 1, ParseProblem::LoneCarriageReturn);
        }
        Ok((i + 1, line))
    })
}

fn lines(src: &str) -> Result<Vec<Line<'_>>, Error> {
    let mut raw = Raw::of(src);
    let mut out = Vec::new();
    while let Some(next) = raw.take() {
        let (no, raw_line) = next?;
        if let Some(line) = meaningful(no, raw_line)? {
            let line = raw.join_flow(line)?;
            let line = raw.take_block(line)?;
            out.push(raw.join_plain(line, raw_line)?);
        }
    }
    Ok(out)
}

/// Line `no` as a [`Line`] on its own, or `None` if it is empty or a
/// comment: refused if it starts with what this reader does not take.
fn meaningful(no: usize, raw_line: &str) -> Result<Option<Line<'_>>, Error> {
    let body = strip_comment(raw_line).trim_end_matches(SPACE);
    if trim(body).is_empty() {
        return Ok(None);
    }
    let indent = body.len() - body.trim_start_matches(' ').len();
    let text = &body[indent..];
    indented_by_spaces(no, text)?;
    no_document_marker(no, text, indent == 0)?;
    if let Some(problem) = unsupported(text) {
        return err(no, problem);
    }
    Ok(Some(Line {
        no,
        last: no,
        indent,
        text: Cow::Borrowed(text),
        block: None,
        breaks: Vec::new(),
    }))
}

/// Line `no`'s text after its indent spaces starts with no other
/// whitespace: a tab is no indent here, and any other space character is
/// content, which cannot start a line.
fn indented_by_spaces(no: usize, text: &str) -> Result<(), Error> {
    if text.starts_with('\t') {
        return err(no, ParseProblem::TabIndent);
    }
    match text.chars().next().filter(|c| c.is_whitespace()) {
        Some(character) => err(no, ParseProblem::NonAsciiIndent { character }),
        None => Ok(()),
    }
}

/// `text` is no document marker (`---`, `...`): one document per file. At
/// column 0 (`column_0`) a marker followed by a space or tab and more
/// (`--- text`) is one too, never text.
fn no_document_marker(no: usize, text: &str, column_0: bool) -> Result<(), Error> {
    let starts = |m: &str| {
        text == m || column_0 && text.strip_prefix(m).is_some_and(|r| r.starts_with(SPACE))
    };
    match ["---", "..."].into_iter().find(|m| starts(m)) {
        Some(marker) => err(
            no,
            ParseProblem::DocumentMarker {
                marker: marker.to_string(),
            },
        ),
        None => Ok(()),
    }
}

/// A document's raw lines (see [`raw_lines`]), and the next one to read: a
/// line that spans several (a flow collection split across lines, a block
/// scalar's header) reads on past its own.
struct Raw<'a> {
    lines: Vec<Result<(usize, &'a str), Error>>,
    at: usize,
}

impl<'a> Raw<'a> {
    fn of(src: &'a str) -> Raw<'a> {
        let mut lines: Vec<_> = raw_lines(src).collect();
        // The empty piece after a final line break is no line.
        if matches!(lines.last(), Some(Ok((_, "")))) {
            lines.pop();
        }
        Raw { lines, at: 0 }
    }

    /// The next raw line, left to read.
    fn peek(&self) -> Option<Result<(usize, &'a str), Error>> {
        self.lines.get(self.at).cloned()
    }

    /// The next raw line, read.
    fn take(&mut self) -> Option<Result<(usize, &'a str), Error>> {
        let next = self.peek();
        self.at += usize::from(next.is_some());
        next
    }

    /// `line` with the lines that close the flow collection it opens: one
    /// line, each line break inside it a space, the comments cut off each
    /// line.
    fn join_flow(&mut self, mut line: Line<'a>) -> Result<Line<'a>, Error> {
        let mut depth = open_flow(&line.text);
        let mut joined: Option<String> = None;
        while depth > 0 {
            let Some(next) = self.peek() else { break };
            let (next_no, l) = next?;
            let s = scan(l, depth);
            let piece = l[..s.cut].trim_end_matches(SPACE);
            let content = piece.trim_start_matches(' ');
            indented_by_spaces(next_no, content)?;
            no_document_marker(next_no, piece, true)?;
            if s.open_quote {
                return err(next_no, ParseProblem::UnterminatedQuote);
            }
            self.at += 1;
            depth = s.depth;
            if !content.is_empty() {
                let joined = joined.get_or_insert_with(|| line.text.to_string());
                joined.push(' ');
                line.breaks.push((joined.len(), next_no));
                joined.push_str(content);
                line.last = next_no;
            }
        }
        if let Some(joined) = joined {
            line.text = Cow::Owned(joined);
        }
        Ok(line)
    }

    /// `line` with its block scalar's value, if it ends in a header: the
    /// lines deeper than the header's parent, at the first one's indent or
    /// deeper, and the empty lines among them, as written (comments and
    /// quotes are text there).
    fn take_block(&mut self, mut line: Line<'a>) -> Result<Line<'a>, Error> {
        let Some((h, parent)) = block_header(&line.text, line.indent) else {
            return Ok(line);
        };
        let mut content: Vec<&str> = Vec::new();
        let mut deep: Option<usize> = None;
        while let Some(next) = self.peek() {
            let (next_no, l) = next?;
            let spaces = l.len() - l.trim_start_matches(' ').len();
            let blank = spaces == l.len();
            match deep {
                None if blank => content.push(""),
                None if spaces > parent => {
                    deep = Some(spaces);
                    content.push(&l[spaces..]);
                }
                Some(m) if blank => content.push(l.get(m..).unwrap_or("")),
                Some(m) if spaces >= m => content.push(&l[m..]),
                _ => break,
            }
            // Empty lines after the text are the line's only when they
            // are the value's (kept); otherwise they are layout.
            if h.chomp == Chomp::Keep || content.last().is_some_and(|c| !c.is_empty()) {
                line.last = next_no;
            }
            self.at += 1;
        }
        line.block = Some(block_value(&content, h));
        Ok(line)
    }

    /// `line` with its plain value folded, if that value goes on under it
    /// (YAML 1.2 §7.3.3): the lines at its [`plain_start`] column or deeper,
    /// each without its indent, the space around it and its comment, joined
    /// by a space, or by a line break for each empty line between (§6.5).
    /// A comment ends the value, and so does a line that would read as a
    /// key or an item: YAML ends a plain scalar at `: `, and a dash there is
    /// most often an item indented too deep, refused rather than read as
    /// text. `raw_line` is the line as written, to see its comment.
    fn join_plain(&mut self, mut line: Line<'a>, raw_line: &str) -> Result<Line<'a>, Error> {
        let Some((min, first)) = plain_start(&line.text, line.indent) else {
            return Ok(line);
        };
        if strip_comment(raw_line).len() < raw_line.len() {
            return Ok(line);
        }
        let mut value = first.to_string();
        let mut empties = 0;
        while let Some(next) = self.peek() {
            let (next_no, l) = next?;
            let l = l.trim_end_matches(SPACE);
            let spaces = l.len() - l.trim_start_matches(' ').len();
            let content = l.trim_start_matches(SPACE);
            if content.is_empty() {
                empties += 1;
                self.at += 1;
                continue;
            }
            if spaces < min || content.starts_with('#') || is_item(content) {
                break;
            }
            if split_key(content).is_some() {
                break;
            }
            indented_by_spaces(next_no, content)?;
            no_document_marker(next_no, l, true)?;
            let cut = plain_comment(content);
            match empties {
                0 => value.push(' '),
                n => value.push_str(&"\n".repeat(n)),
            }
            value.push_str(content[..cut].trim_end_matches(SPACE));
            (line.last, empties) = (next_no, 0);
            self.at += 1;
            if cut < content.len() {
                break;
            }
        }
        if line.last > line.no {
            line.block = Some(value);
        }
        Ok(line)
    }
}

/// The plain value a line at `indent` ends in, if it is one, and the indent
/// a line under it must have to go on with it: deeper than the key's column
/// for `key: value`, than the dash's for `- value`, and at least the line's
/// own for a value alone on its line. A quoted value, a flow collection, a
/// block scalar's header and what this reader refuses are not plain.
fn plain_start(text: &str, indent: usize) -> Option<(usize, &str)> {
    let (mut col, mut t, mut min) = (indent, text, indent);
    while is_item(t) {
        let rest = t[1..].trim_start_matches(SPACE);
        min = col + 1;
        col += t.len() - rest.len();
        t = rest;
    }
    if let Some((_, rest)) = split_key(t) {
        min = col + 1;
        t = rest;
    }
    let first = t.chars().next()?;
    (!"[{\"'|>&*!".contains(first)).then_some((min, t))
}

/// Where a comment starts in a plain scalar's continuation line, or its
/// length: a `#` after a space or tab. Quotes are text there.
fn plain_comment(s: &str) -> usize {
    let b = s.as_bytes();
    (1..b.len())
        .find(|&i| b[i] == b'#' && matches!(b[i - 1], b' ' | b'\t'))
        .unwrap_or(b.len())
}

/// Parse a document. One leading byte-order mark is skipped: editors add it,
/// and it is never part of the first key.
pub fn parse(src: &str) -> Result<Value, Error> {
    let src = src.strip_prefix('\u{feff}').unwrap_or(src);
    value_of(lines(src)?)
}

/// What a document's `lines` say.
fn value_of(lines: Vec<Line<'_>>) -> Result<Value, Error> {
    let indent = lines.first().map_or(0, |first| first.indent);
    let mut p = Parser {
        lines,
        at: 0,
        dash_rest: None,
    };
    let v = p.block(indent, 0)?;
    if let Some(l) = p.peek() {
        return err(l.no, ParseProblem::UnexpectedIndent);
    }
    Ok(v)
}

/// How deep collections may nest, block and flow levels counted together:
/// past it a document is refused ([`ParseProblem::NestedTooDeep`]). Far past
/// what a person writes by hand, and shallow enough that reading it takes
/// little stack.
const MAX_DEPTH: usize = 64;

/// The depth inside a collection opening on line `no` within `depth`
/// others: `depth + 1`, refused past [`MAX_DEPTH`].
fn nest(no: usize, depth: usize) -> Result<usize, Error> {
    if depth >= MAX_DEPTH {
        return err(no, ParseProblem::NestedTooDeep { limit: MAX_DEPTH });
    }
    Ok(depth + 1)
}

/// The lines, and the next one to read. `dash_rest` is the rest of the
/// item's dash line just read (`- key: value` gives `key: value`), at its
/// content's indent: it is read next, before `lines[at]`.
struct Parser<'a> {
    lines: Vec<Line<'a>>,
    at: usize,
    dash_rest: Option<Line<'a>>,
}

/// Split `key: rest` at the first `:` followed by a space, a tab or the end
/// of the line. A quoted key is the whole quoted scalar, then the `:`. A line
/// starting `[` or `{` is a flow collection, never a key.
fn split_key(s: &str) -> Option<(&str, &str)> {
    let b = s.as_bytes();
    let separator =
        |i: usize| b[i] == b':' && (i + 1 == b.len() || matches!(b[i + 1], b' ' | b'\t'));
    let split = |i: usize| {
        Some((
            s[..i].trim_end_matches(SPACE),
            s[i + 1..].trim_start_matches(SPACE),
        ))
    };
    match b.first()? {
        b'[' | b'{' => None,
        b'"' | b'\'' => {
            let mut i = closing_quote(b, 0) + 1;
            while i < b.len() && matches!(b[i], b' ' | b'\t') {
                i += 1;
            }
            (i < b.len() && separator(i)).then(|| split(i)).flatten()
        }
        _ => (0..b.len()).find(|&i| separator(i)).and_then(split),
    }
}

impl<'a> Parser<'a> {
    fn peek(&self) -> Option<&Line<'a>> {
        self.dash_rest.as_ref().or_else(|| self.lines.get(self.at))
    }

    /// Past the line [`Parser::peek`] gives.
    fn advance(&mut self) {
        // Each step counted, with what it costs the line store, by the
        // tests that hold the parser to linear time.
        #[cfg(test)]
        tests::stepped(self.lines.len(), self.at);
        if self.dash_rest.take().is_none() {
            self.at += 1;
        }
    }

    /// A block at exactly `indent`, within `depth` collections: a sequence
    /// if it starts with `- `, else a mapping, else a single scalar line.
    /// Null where no line is left.
    fn block(&mut self, indent: usize, depth: usize) -> Result<Value, Error> {
        let Some(first) = self.peek() else {
            return Ok(Value::Null);
        };
        if is_item(&first.text) {
            self.seq(indent, nest(first.no, depth)?)
        } else if split_key(&first.text).is_some() {
            self.map(indent, nest(first.no, depth)?)
        } else {
            let (no, text, block) = (first.no, first.text.clone(), first.block.clone());
            let breaks = first.breaks.clone();
            self.advance();
            match block {
                Some(value) => Ok(Value::Scalar(value)),
                None => inline(&text, Origin::of(no, &breaks, 0), depth),
            }
        }
    }

    /// A block sequence at `indent`, `depth` collections deep counting
    /// itself.
    fn seq(&mut self, indent: usize, depth: usize) -> Result<Value, Error> {
        let mut items = Vec::new();
        while let Some(l) = self.peek() {
            if l.indent < indent {
                break;
            }
            if l.indent > indent {
                return err(l.no, ParseProblem::UnexpectedIndent);
            }
            if !is_item(&l.text) {
                break;
            }
            let (no, text) = (l.no, l.text.clone());
            let skip = text.len() - text[1..].trim_start_matches(SPACE).len();
            let rest = &text[skip..];
            let inner = indent + skip;
            let (last, block) = (l.last, l.block.clone());
            let breaks = l.breaks.iter().map(|&(at, n)| (at - skip, n)).collect();
            self.advance();
            if rest.is_empty() {
                items.push(self.nested(indent, depth)?);
            } else if let (Some(value), Some(_)) = (&block, header(rest)) {
                items.push(Value::Scalar(value.clone()));
            } else {
                // The rest of the dash line is a block at the item's own
                // indent: `- key: value` starts a mapping (or `- - x` a
                // sequence) whose further lines sit there, and anything else
                // is that one line's value. It is read next, in place: no
                // line moves.
                self.dash_rest = Some(Line {
                    no,
                    last,
                    indent: inner,
                    text: match text {
                        Cow::Borrowed(t) => Cow::Borrowed(&t[skip..]),
                        Cow::Owned(t) => Cow::Owned(t[skip..].to_string()),
                    },
                    block,
                    breaks,
                });
                items.push(self.block(inner, depth)?);
            }
        }
        Ok(Value::Seq(items))
    }

    /// A block mapping at `indent`, `depth` collections deep counting
    /// itself.
    fn map(&mut self, indent: usize, depth: usize) -> Result<Value, Error> {
        let mut entries: Vec<(String, Value)> = Vec::new();
        while let Some(l) = self.peek() {
            if l.indent < indent {
                break;
            }
            if l.indent > indent {
                return err(l.no, ParseProblem::UnexpectedIndent);
            }
            if is_item(&l.text) {
                break;
            }
            let (no, block, text) = (l.no, l.block.clone(), l.text.clone());
            let breaks = l.breaks.clone();
            let Some((key, rest)) = split_key(&text) else {
                return err(
                    no,
                    ParseProblem::ExpectedKeyValue {
                        found: text.to_string(),
                    },
                );
            };
            let key = match inline(key, Origin::of(no, &breaks, 0), depth)? {
                Value::Scalar(k) => k,
                _ => return err(no, ParseProblem::KeyNotScalar),
            };
            if entries.iter().any(|(k, _)| *k == key) {
                return err(no, ParseProblem::DuplicateKey { key });
            }
            self.advance();
            let value = if rest.is_empty() {
                // A sequence may sit at the key's own indent.
                match self.peek() {
                    Some(n) if n.indent == indent && is_item(&n.text) => {
                        self.seq(indent, nest(n.no, depth)?)?
                    }
                    _ => self.nested(indent, depth)?,
                }
            } else if let Some(value) = block {
                Value::Scalar(value)
            } else {
                inline(
                    rest,
                    Origin::of(no, &breaks, text.len() - rest.len()),
                    depth,
                )?
            };
            entries.push((key, value));
        }
        Ok(Value::Map(entries))
    }

    /// The block under a line at `indent`, within `depth` collections, or
    /// null if nothing is deeper.
    fn nested(&mut self, indent: usize, depth: usize) -> Result<Value, Error> {
        match self.peek() {
            Some(n) if n.indent > indent => {
                let i = n.indent;
                self.block(i, depth)
            }
            _ => Ok(Value::Null),
        }
    }
}

fn is_item(text: &str) -> bool {
    text == "-" || text.starts_with("- ")
}

/// The feature a line or value starts with that this reader refuses. A
/// `#` starts one only inside a flow collection (`[a,#b]`): anywhere else
/// a `#` that starts a value follows a space and is a comment.
fn unsupported(text: &str) -> Option<ParseProblem> {
    match text.as_bytes().first()? {
        b'&' => Some(ParseProblem::Anchor),
        b'*' => Some(ParseProblem::Alias),
        b'!' => Some(ParseProblem::Tag),
        b'|' | b'>' => Some(ParseProblem::BlockScalar),
        b'#' => Some(ParseProblem::UnspacedComment),
        _ => None,
    }
}

/// Where a value's text is: the line its line starts on, and where each
/// later line's piece starts in that line's text ([`Line`]'s `breaks`),
/// the value starting `offset` bytes in.
#[derive(Clone, Copy)]
struct Origin<'b> {
    no: usize,
    breaks: &'b [(usize, usize)],
    offset: usize,
}

impl<'b> Origin<'b> {
    fn of(no: usize, breaks: &'b [(usize, usize)], offset: usize) -> Origin<'b> {
        Origin { no, breaks, offset }
    }

    /// A value alone on line `no`.
    fn on(no: usize) -> Origin<'static> {
        Origin::of(no, &[], 0)
    }

    /// The line byte `at` of the value is on.
    fn line(&self, at: usize) -> usize {
        let at = self.offset + at;
        self.breaks
            .iter()
            .rev()
            .find(|(start, _)| *start <= at)
            .map_or(self.no, |&(_, no)| no)
    }
}

/// A value written on one line, within `depth` collections: a flow
/// collection or a scalar. `origin` says which line each byte of it is on.
fn inline(text: &str, origin: Origin<'_>, depth: usize) -> Result<Value, Error> {
    let mut f = Flow {
        s: text,
        at: 0,
        origin,
    };
    let v = f.value(depth)?;
    f.space();
    if f.at != f.s.len() {
        return err(
            f.line(),
            ParseProblem::Unexpected {
                found: f.s[f.at..].to_string(),
            },
        );
    }
    Ok(v)
}

struct Flow<'a> {
    s: &'a str,
    at: usize,
    origin: Origin<'a>,
}

impl<'a> Flow<'a> {
    fn rest(&self) -> &'a str {
        &self.s[self.at..]
    }

    /// The line the reading is on: an error is said there.
    fn line(&self) -> usize {
        self.origin.line(self.at)
    }

    fn space(&mut self) {
        self.at += self.rest().len() - self.rest().trim_start_matches(SPACE).len();
    }

    fn eat(&mut self, c: char) -> bool {
        self.space();
        if self.rest().starts_with(c) {
            self.at += c.len_utf8();
            true
        } else {
            false
        }
    }

    /// A value within `depth` collections.
    fn value(&mut self, depth: usize) -> Result<Value, Error> {
        self.space();
        if self.eat('[') {
            let depth = nest(self.line(), depth)?;
            let mut items = Vec::new();
            if self.eat(']') {
                return Ok(Value::Seq(items));
            }
            loop {
                self.no_empty_entry()?;
                items.push(self.value(depth)?);
                if self.eat(']') {
                    return Ok(Value::Seq(items));
                }
                if !self.eat(',') {
                    return err(self.line(), ParseProblem::ExpectedSeqSeparator);
                }
                // A comma may end the sequence: `[a, b, ]` is two items.
                if self.eat(']') {
                    return Ok(Value::Seq(items));
                }
            }
        }
        if self.eat('{') {
            let depth = nest(self.line(), depth)?;
            let mut entries: Vec<(String, Value)> = Vec::new();
            if self.eat('}') {
                return Ok(Value::Map(entries));
            }
            loop {
                self.no_empty_entry()?;
                let key_line = self.line();
                let key = match self.scalar(true)? {
                    Value::Scalar(k) => k,
                    _ => return err(key_line, ParseProblem::KeyNotScalar),
                };
                if !self.eat(':') {
                    return err(self.line(), ParseProblem::ExpectedColon);
                }
                let v = self.value(depth)?;
                if entries.iter().any(|(k, _)| *k == key) {
                    return err(key_line, ParseProblem::DuplicateKey { key });
                }
                entries.push((key, v));
                if self.eat('}') {
                    return Ok(Value::Map(entries));
                }
                if !self.eat(',') {
                    return err(self.line(), ParseProblem::ExpectedMapSeparator);
                }
                if self.eat('}') {
                    return Ok(Value::Map(entries));
                }
            }
        }
        self.scalar(false)
    }

    /// A scalar: quoted, or plain up to the end — or, inside a flow
    /// collection, up to `,` `]` `}`, and `:` for a key or, for a value, a
    /// `:` before a space, a tab, `,` `]` `}` or the end (YAML's `: ` ends a
    /// plain scalar there: `[a: b]` is refused, never the text `a: b`).
    /// A plain scalar starts with no indicator this reader refuses
    /// ([`unsupported`]), in a flow collection as outside one.
    fn scalar(&mut self, key: bool) -> Result<Value, Error> {
        self.space();
        match self.rest().chars().next() {
            Some(q @ ('"' | '\'')) => self.quoted(q),
            None => Ok(Value::Null),
            Some(_) => match unsupported(self.rest()) {
                Some(problem) => err(self.line(), problem),
                None => Ok(self.plain(key)),
            },
        }
    }

    /// The next entry of a flow collection is not an empty one (`[a, , b]`,
    /// `[ , a]`): YAML refuses it, so it is never read as a null.
    fn no_empty_entry(&mut self) -> Result<(), Error> {
        self.space();
        if self.rest().starts_with(',') {
            return err(self.line(), ParseProblem::EmptyFlowEntry);
        }
        Ok(())
    }

    /// The scalar quoted by `q`, which opens it: inside `"`, a backslash
    /// starts an escape ([`unescape`]); inside `'`, `''` is a quote.
    fn quoted(&mut self, q: char) -> Result<Value, Error> {
        let mut out = String::new();
        let mut chars = self.rest().char_indices().skip(1).peekable();
        while let Some((i, c)) = chars.next() {
            match c {
                '\'' if q == '\'' && chars.next_if(|&(_, c)| c == '\'').is_some() => out.push(c),
                c if c == q => {
                    self.at += i + 1;
                    return Ok(Value::Scalar(out));
                }
                '\\' if q == '"' => match unescape(&mut chars) {
                    Ok(c) => out.push(c),
                    Err(problem) => return err(self.line(), problem),
                },
                c => out.push(c),
            }
        }
        err(self.line(), ParseProblem::UnterminatedQuote)
    }

    /// A plain scalar: `~`, `null` and nothing are null.
    fn plain(&mut self, key: bool) -> Value {
        let rest = self.rest();
        let nested = self.s.starts_with('[') || self.s.starts_with('{');
        let b = rest.as_bytes();
        let ends = |i: usize| match b[i] {
            b',' | b']' | b'}' => true,
            b':' => key || matches!(b.get(i + 1), None | Some(b' ' | b'\t' | b',' | b']' | b'}')),
            _ => false,
        };
        let end = if nested {
            (0..b.len()).find(|&i| ends(i)).unwrap_or(b.len())
        } else {
            b.len()
        };
        let text = rest[..end].trim_end_matches(SPACE);
        self.at += end;
        if text.is_empty() || text == "~" || text == "null" {
            return Value::Null;
        }
        Value::Scalar(text.to_string())
    }
}

/// The escapes a double-quoted scalar takes by name, each `\` and the
/// letter, and the character it stands for: what the reader reads and the
/// writer writes.
const NAMED_ESCAPES: [(char, char); 6] = [
    ('"', '"'),
    ('\\', '\\'),
    ('n', '\n'),
    ('t', '\t'),
    ('r', '\r'),
    ('0', '\0'),
];

/// The character the escape after a backslash names, read from `chars`: a
/// [`NAMED_ESCAPES`] letter, or `u` and four hex digits or `U` and eight
/// naming a Unicode scalar value.
fn unescape(
    chars: &mut Peekable<impl Iterator<Item = (usize, char)>>,
) -> Result<char, ParseProblem> {
    let Some((_, e)) = chars.next() else {
        return Err(ParseProblem::UnknownEscape {
            escape: String::from("\\"),
        });
    };
    if let Some(&(_, c)) = NAMED_ESCAPES.iter().find(|(name, _)| *name == e) {
        return Ok(c);
    }
    let n = match e {
        'u' => 4,
        'U' => 8,
        _ => {
            return Err(ParseProblem::UnknownEscape {
                escape: format!("\\{e}"),
            })
        }
    };
    let digits: String = (0..n)
        .map_while(|_| {
            chars
                .next_if(|(_, c)| c.is_ascii_hexdigit())
                .map(|(_, c)| c)
        })
        .collect();
    u32::from_str_radix(&digits, 16)
        .ok()
        .filter(|_| digits.len() == n)
        .and_then(char::from_u32)
        .ok_or_else(|| ParseProblem::BadUnicodeEscape {
            escape: format!("\\{e}{digits}"),
        })
}

// ---------------------------------------------------------------- writing

/// Where a scalar is written.
#[derive(Clone, Copy, PartialEq, Eq)]
enum At {
    Key,
    Value,
    FlowKey,
    FlowValue,
}

/// A character written as an escape: the control characters (C0, DEL, C1,
/// tab and line feed included), the Unicode line and paragraph separators,
/// and the byte-order mark.
fn escaped(c: char) -> bool {
    c.is_control() || matches!(c, '\u{2028}' | '\u{2029}' | '\u{feff}')
}

/// Whether a scalar can be written plain at `at` and read back the same.
fn plain_ok(s: &str, at: At) -> bool {
    let (Some(first), Some(last)) = (s.chars().next(), s.chars().next_back()) else {
        return false;
    };
    // A marker before a space and more (`--- x`) is one at column 0, where
    // a root key or scalar sits ([`no_document_marker`]); a tab after it is
    // escaped below.
    if matches!(s, "~" | "null" | "---" | "...")
        || s.starts_with("--- ")
        || s.starts_with("... ")
        || first.is_whitespace()
        || last.is_whitespace()
        || s.chars().any(escaped)
    {
        return false;
    }
    if "-?:,[]{}#&*!|>'\"%@`".contains(first)
        && !(first == '-' && s.len() > 1 && !s.starts_with("- "))
    {
        return false;
    }
    // `: ` would end a key, ` #` start a comment, and a quote after a space
    // or `[` `{` `,` open a quoted scalar.
    if s.contains(": ") || s.ends_with(':') || s.contains(" #") {
        return false;
    }
    if s.as_bytes()
        .windows(2)
        .any(|w| matches!(w[0], b' ' | b'[' | b'{' | b',') && matches!(w[1], b'"' | b'\''))
    {
        return false;
    }
    match at {
        At::Value => true,
        At::Key => !s.contains(['[', ']', '{', '}']),
        At::FlowValue => !s.contains([',', '[', ']', '{', '}']),
        At::FlowKey => !s.contains([',', '[', ']', '{', '}', ':']),
    }
}

fn scalar_text(s: &str, at: At) -> String {
    if plain_ok(s, at) {
        return s.to_string();
    }
    let mut out = String::from("\"");
    for c in s.chars() {
        if let Some(&(name, _)) = NAMED_ESCAPES.iter().find(|(_, named)| *named == c) {
            out.push('\\');
            out.push(name);
        } else if escaped(c) {
            out.push_str(&format!("\\u{:04X}", c as u32));
        } else {
            out.push(c);
        }
    }
    out.push('"');
    out
}

/// `s` as a literal block scalar, if it is one the reader reads back: its
/// header (`|`, `|-` or `|+`, by how many line breaks end it) and its lines.
/// A multi-line string with nothing escaped but its line breaks, some text,
/// and a first line of text that does not start with a space (which would
/// read as indentation).
fn literal(s: &str) -> Option<(&'static str, Vec<&str>)> {
    if !s.contains('\n') || s.chars().any(|c| c != '\n' && escaped(c)) {
        return None;
    }
    let body = s.trim_end_matches('\n');
    let trailing = s.len() - body.len();
    let mut lines: Vec<&str> = body.split('\n').collect();
    let first = lines.iter().find(|l| !l.is_empty())?;
    if first.starts_with(' ') {
        return None;
    }
    let header = match trailing {
        0 => "|-",
        1 => "|",
        _ => "|+",
    };
    lines.extend(std::iter::repeat_n("", trailing.saturating_sub(1)));
    Some((header, lines))
}

/// `v` as a literal block scalar, if it is a scalar that is one ([`literal`]).
fn literal_of(v: &Value) -> Option<(&'static str, Vec<&str>)> {
    match v {
        Value::Scalar(text) => literal(text),
        _ => None,
    }
}

/// Write `lines` under a block scalar's header, at `indent`; an empty line
/// is written empty.
fn literal_lines(lines: &[&str], indent: usize, out: &mut String) {
    let pad = " ".repeat(indent);
    for l in lines {
        if l.is_empty() {
            out.push('\n');
        } else {
            out.push_str(&format!("{pad}{l}\n"));
        }
    }
}

/// A value on one line, if it is small enough: scalars, and collections of
/// scalars.
fn flow(v: &Value) -> Option<String> {
    match v {
        Value::Null => Some(String::new()),
        Value::Scalar(s) => Some(scalar_text(s, At::Value)),
        Value::Seq(items) => {
            let parts: Option<Vec<String>> = items
                .iter()
                .map(|i| match i {
                    Value::Scalar(s) => Some(scalar_text(s, At::FlowValue)),
                    _ => None,
                })
                .collect();
            Some(format!("[{}]", parts?.join(", ")))
        }
        Value::Map(entries) => {
            let parts: Option<Vec<String>> = entries
                .iter()
                .map(|(k, v)| match v {
                    Value::Scalar(s) => Some(format!(
                        "{}: {}",
                        scalar_text(k, At::FlowKey),
                        scalar_text(s, At::FlowValue)
                    )),
                    _ => None,
                })
                .collect();
            Some(format!("{{{}}}", parts?.join(", ")))
        }
    }
}

/// Write a value as a document: block style, with small collections of
/// scalars on one line once they are nested (`flow_depth` levels deep).
pub fn write(v: &Value, flow_depth: usize) -> String {
    match v {
        // Nothing in block style would read back as null.
        Value::Map(m) if m.is_empty() => "{}\n".to_string(),
        Value::Seq(s) if s.is_empty() => "[]\n".to_string(),
        _ => {
            let mut out = String::new();
            block(v, 0, 0, flow_depth, &mut out);
            out
        }
    }
}

/// Whether `v`, a value at `depth`, is written as an indented block: it is a
/// non-empty collection, and it is above `flow_depth` or has no flow form.
fn as_block(v: &Value, depth: usize, flow_depth: usize) -> bool {
    let empty = match v {
        Value::Map(m) => m.is_empty(),
        Value::Seq(s) => s.is_empty(),
        _ => true,
    };
    let inline = depth + 1 >= flow_depth && flow(v).is_some();
    !empty && !inline
}

fn block(v: &Value, indent: usize, depth: usize, flow_depth: usize, out: &mut String) {
    let pad = " ".repeat(indent);
    match v {
        Value::Map(entries) => {
            for (k, val) in entries {
                let key = scalar_text(k, At::Key);
                match literal_of(val) {
                    Some((header, lines)) => {
                        out.push_str(&format!("{pad}{key}: {header}\n"));
                        literal_lines(&lines, indent + 2, out);
                    }
                    None if as_block(val, depth, flow_depth) => {
                        out.push_str(&format!("{pad}{key}:\n"));
                        block(val, indent + 2, depth + 1, flow_depth, out);
                    }
                    None => {
                        let text = flow(val).unwrap_or_default();
                        if text.is_empty() {
                            out.push_str(&format!("{pad}{key}:\n"));
                        } else {
                            out.push_str(&format!("{pad}{key}: {text}\n"));
                        }
                    }
                }
            }
        }
        Value::Seq(items) => {
            for item in items {
                match (item, literal_of(item)) {
                    (_, Some((header, lines))) => {
                        out.push_str(&format!("{pad}- {header}\n"));
                        literal_lines(&lines, indent + 2, out);
                    }
                    (Value::Map(_), None) if as_block(item, depth, flow_depth) => {
                        let mut inner = String::new();
                        block(item, indent + 2, depth + 1, flow_depth, &mut inner);
                        // The first line moves up beside the dash.
                        let first = inner.trim_start_matches(' ');
                        out.push_str(&format!("{pad}- {first}"));
                    }
                    (Value::Seq(_), None) if as_block(item, depth, flow_depth) => {
                        out.push_str(&format!("{pad}-\n"));
                        block(item, indent + 2, depth + 1, flow_depth, out);
                    }
                    (_, None) => {
                        let text = flow(item).unwrap_or_default();
                        out.push_str(&format!("{pad}- {text}\n").replace("- \n", "-\n"));
                    }
                }
            }
        }
        other => out.push_str(&format!("{pad}{}\n", flow(other).unwrap_or_default())),
    }
}

/// This crate's en-US Fluent catalog, its name first: what a dependent
/// embeds to render this crate's diagnostics. The text of
/// `locales/en-US/messages.ftl`, its ids under the crate's package name
/// (`coded_diagnostic::build`).
pub const EN_US: (&str, &str) = (
    env!("CARGO_PKG_NAME"),
    include_str!(concat!(env!("OUT_DIR"), "/en-US.ftl")),
);

/// This crate's catalogs by locale, under the same name: every
/// `locales/<locale>/messages.ftl`, from the table the build writes
/// (`coded_diagnostic::build`), so a locale added there is offered with
/// no other edit. en-US alone ships.
pub const LOCALES: (&str, &[(&str, &str)]) = (
    env!("CARGO_PKG_NAME"),
    include!(concat!(env!("OUT_DIR"), "/locales.rs")),
);

/// One value of every error this crate defines, each variant once, for the
/// catalog parity test: each one's code must have a message in every locale,
/// using exactly its args. Its messages are in [`EN_US`].
pub fn diagnostic_samples() -> Vec<Box<dyn coded_diagnostic::Diagnostic>> {
    let text = |s: &str| s.to_string();
    let parse = [
        ParseProblem::LoneCarriageReturn,
        ParseProblem::TabIndent,
        ParseProblem::NonAsciiIndent {
            character: '\u{a0}',
        },
        ParseProblem::DocumentMarker {
            marker: text("---"),
        },
        ParseProblem::Anchor,
        ParseProblem::Alias,
        ParseProblem::Tag,
        ParseProblem::BlockScalar,
        ParseProblem::UnspacedComment,
        ParseProblem::EmptyFlowEntry,
        ParseProblem::NestedTooDeep { limit: MAX_DEPTH },
        ParseProblem::UnexpectedIndent,
        ParseProblem::ExpectedKeyValue { found: text("b") },
        ParseProblem::KeyNotScalar,
        ParseProblem::DuplicateKey { key: text("a") },
        ParseProblem::Unexpected { found: text("x") },
        ParseProblem::ExpectedSeqSeparator,
        ParseProblem::ExpectedColon,
        ParseProblem::ExpectedMapSeparator,
        ParseProblem::BadUnicodeEscape {
            escape: text(r"\uD83D"),
        },
        ParseProblem::UnknownEscape {
            escape: text(r"\x"),
        },
        ParseProblem::UnterminatedQuote,
    ];
    let mut samples: Vec<Box<dyn coded_diagnostic::Diagnostic>> = Vec::new();
    samples.extend(
        parse
            .into_iter()
            .map(|problem| Box::new(Error { line: 3, problem }) as _),
    );
    samples.extend(versioned::diagnostic_samples());
    samples.extend(edit::diagnostic_samples());
    samples.extend(decode::diagnostic_samples());
    samples.extend(variables::diagnostic_samples());
    samples
}

#[cfg(test)]
#[path = "lib.test.rs"]
mod tests;

#[cfg(test)]
#[path = "block.test.rs"]
mod block_tests;

#[cfg(test)]
#[path = "plain.test.rs"]
mod plain_tests;

// The property tests' seeded random stream.
#[cfg(test)]
#[path = "rng.test.rs"]
pub(crate) mod rng;

#[cfg(test)]
#[path = "conformance.test.rs"]
mod conformance_tests;
