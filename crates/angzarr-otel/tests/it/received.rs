//! What a collector was sent: read over HTTP, and by the numbers of the messages' fields, as
//! no crate here has their types. The tests of angzarr-app and
//! of angzarr-coordinator-app have this file too.

use std::collections::BTreeMap;

use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::TcpStream;

/// One message that was sent.
#[derive(Clone, Debug)]
pub struct Got {
    pub is_traces: bool,
    pub authorization: Option<String>,
    pub body: Vec<u8>,
}

/// The requests of one connection over HTTP, each handed to `keeps`, which answers with a
/// status and a text.
pub async fn requests<F>(caller: TcpStream, keeps: impl Fn(Got) -> F)
where
    F: Future<Output = (&'static str, String)>,
{
    let mut caller = BufReader::new(caller);
    loop {
        let mut head = Vec::new();
        loop {
            let mut line = String::new();
            if caller.read_line(&mut line).await.unwrap_or(0) == 0 {
                return;
            }
            match line.trim_end() {
                "" => break,
                line => head.push(line.to_string()),
            }
        }
        let header = |name: &str| {
            let of = |line: &String| {
                let (known, value) = line.split_once(':')?;
                let is_it = known.eq_ignore_ascii_case(name);
                is_it.then(|| value.trim().to_string())
            };
            head.iter().find_map(of)
        };
        let length = header("content-length").expect("one that says its length");
        let mut body = vec![0; length.parse().expect("a number")];
        caller.read_exact(&mut body).await.expect("the whole of it");
        let got = Got {
            is_traces: match head[0].as_str() {
                "POST /v1/traces HTTP/1.1" => true,
                "POST /v1/metrics HTTP/1.1" => false,
                other => panic!("{other}"),
            },
            authorization: header("authorization"),
            body,
        };
        let (status, answer) = keeps(got).await;
        let length = answer.len();
        let answer = format!("HTTP/1.1 {status}\r\ncontent-length: {length}\r\n\r\n{answer}");
        caller.write_all(answer.as_bytes()).await.expect("answered");
    }
}

/// A step that was sent.
#[derive(Clone, Debug)]
pub struct Step {
    pub name: String,
    /// The id of the trace that it is in.
    pub trace: Vec<u8>,
    pub attributes: BTreeMap<String, String>,
    /// How many lines of the log came with it.
    pub lines: usize,
}

/// One value of a measure, or what a histogram counted.
#[derive(Clone, Debug)]
pub struct Point {
    pub measure: String,
    pub attributes: BTreeMap<String, String>,
    pub value: u64,
}

impl Got {
    /// Who sent it: his attributes.
    pub fn sender(&self) -> BTreeMap<String, String> {
        // resource_spans or resource_metrics, its resource.
        let sender = all(&self.body, &[1, 1]);
        attributes(&sender[0], 1)
    }

    pub fn steps(&self) -> Vec<Step> {
        if !self.is_traces {
            return Vec::new();
        }
        // resource_spans, scope_spans, spans.
        let steps = all(&self.body, &[1, 2, 2]);
        let step = |step: &Vec<u8>| Step {
            name: text(step, 5),
            trace: all(step, &[1]).pop().unwrap_or_default(),
            attributes: attributes(step, 9),
            lines: all(step, &[11]).len(),
        };
        steps.iter().map(step).collect()
    }

    pub fn points(&self) -> Vec<Point> {
        if self.is_traces {
            return Vec::new();
        }
        // resource_metrics, scope_metrics, metrics.
        let measures = all(&self.body, &[1, 2, 2]);
        let points = measures.iter().flat_map(|measure| {
            // A gauge's or a sum's as_int, or a histogram's count, and its attributes.
            [(5, 6, 7), (7, 6, 7), (9, 4, 9)]
                .into_iter()
                .flat_map(move |(kind, value, said)| {
                    all(measure, &[kind, 1])
                        .into_iter()
                        .map(move |point| Point {
                            measure: text(measure, 1),
                            attributes: attributes(&point, said),
                            value: number_of(&point, value),
                        })
                })
        });
        points.collect()
    }

    /// Whether `text` is in it anywhere.
    pub fn holds(&self, text: &str) -> bool {
        self.body
            .windows(text.len())
            .any(|part| part == text.as_bytes())
    }
}

/// The messages in `message` that `path`, the numbers of fields one in the other, leads to.
fn all(message: &[u8], path: &[u64]) -> Vec<Vec<u8>> {
    let mut found = vec![message.to_vec()];
    for number in path {
        let within = found.iter().flat_map(|message| fields(message));
        let named = within.filter_map(|(field, value)| match value {
            Value::Bytes(bytes) if field == *number => Some(bytes),
            _ => None,
        });
        found = named.collect();
    }
    found
}

fn text(message: &[u8], number: u64) -> String {
    let text = all(message, &[number]).pop().unwrap_or_default();
    String::from_utf8(text).expect("text")
}

fn number_of(message: &[u8], number: u64) -> u64 {
    let found = fields(message).into_iter().find_map(|field| match field {
        (field, Value::Number(value)) if field == number => Some(value),
        _ => None,
    });
    found.unwrap_or_default()
}

/// The attributes in the field `number` that are texts.
fn attributes(message: &[u8], number: u64) -> BTreeMap<String, String> {
    let all = all(message, &[number]);
    let one = |one: &Vec<u8>| {
        let value = self::all(one, &[2]).pop().unwrap_or_default();
        (text(one, 1), text(&value, 1))
    };
    all.iter().map(one).collect()
}

/// One number or one text of a message.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Value {
    Number(u64),
    Bytes(Vec<u8>),
}

/// The fields of `message`, each with its number.
fn fields(mut message: &[u8]) -> Vec<(u64, Value)> {
    fn taken<'a>(message: &mut &'a [u8], count: usize) -> &'a [u8] {
        let (taken, rest) = message.split_at(count);
        *message = rest;
        taken
    }
    fn number(message: &mut &[u8]) -> u64 {
        let mut number = 0;
        for place in 0.. {
            let byte = taken(message, 1)[0];
            number |= u64::from(byte & 0x7f) << (7 * place);
            if byte < 0x80 {
                break;
            }
        }
        number
    }
    let mut fields = Vec::new();
    while !message.is_empty() {
        let key = number(&mut message);
        let value = match key & 7 {
            0 => Value::Number(number(&mut message)),
            1 => {
                let eight = taken(&mut message, 8).try_into().expect("eight");
                Value::Number(u64::from_le_bytes(eight))
            }
            2 => {
                let length = usize::try_from(number(&mut message)).expect("a length");
                Value::Bytes(taken(&mut message, length).to_vec())
            }
            5 => {
                let four = taken(&mut message, 4).try_into().expect("four");
                Value::Number(u64::from(u32::from_le_bytes(four)))
            }
            other => panic!("no such field: {other}"),
        };
        fields.push((key >> 3, value));
    }
    fields
}
