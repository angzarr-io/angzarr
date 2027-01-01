//! Black's layout of the generated Python: a signature, a call and a
//! docstring at [`WIDTH`](super::WIDTH) columns.

use super::WIDTH;

/// `{def}({params}) -> {returns}:{tail}` at `indent`: on one line when it
/// fits, else its parameters on one line of their own, else one a line, and a type that is too
/// long for a line on several.
pub(super) fn head(
    indent: usize,
    def: &str,
    params: &[String],
    returns: &str,
    tail: &str,
) -> String {
    let pad = " ".repeat(indent);
    let line = format!("{pad}{def}({}) -> {returns}:{tail}", params.join(", "));
    if line.len() <= WIDTH {
        return line;
    }
    let inner = format!("{pad}    {}", params.join(", "));
    if inner.len() <= WIDTH && params.len() > 1 {
        return format!("{pad}{def}(\n{inner}\n{pad}) -> {returns}:{tail}");
    }
    let exploded: String = (params.iter())
        .map(|param| match param.split_once(": ") {
            Some((name, ty)) => typed(indent + 4, &format!("{name}: "), ty, ","),
            None => format!("{pad}    {param},\n"),
        })
        .collect();
    let returns = typed(indent, ") -> ", returns, &format!(":{tail}"));
    format!("{pad}{def}(\n{exploded}{}", returns.trim_end_matches('\n'))
}

/// `{lead}{ty}{tail}` at `indent`, a line or, where the type is too long for one, more:
/// what is in its brackets, and each part of a union, on lines of their own.
fn typed(indent: usize, lead: &str, ty: &str, tail: &str) -> String {
    let pad = " ".repeat(indent);
    let line = format!("{pad}{lead}{ty}{tail}\n");
    if line.len() <= WIDTH + 1 {
        return line;
    }
    if apart(ty, " | ").len() > 1 {
        return format!("{pad}{lead}(\n{}{pad}){tail}\n", inner(indent + 4, ty, ""));
    }
    let Some((name, held)) = ty.strip_suffix(']').and_then(|ty| ty.split_once('[')) else {
        return line;
    };
    let held = apart(held, ", ");
    let comma = if held.len() > 1 { "," } else { "" };
    let held: String = (held.iter())
        .map(|held| inner(indent + 4, held, comma))
        .collect();
    format!("{pad}{lead}{name}[\n{held}{pad}]{tail}\n")
}

/// `ty` within brackets at `indent`: a union's parts, where it is too long, a line each.
fn inner(indent: usize, ty: &str, tail: &str) -> String {
    let pad = " ".repeat(indent);
    let line = format!("{pad}{ty}{tail}\n");
    let parts = apart(ty, " | ");
    if line.len() <= WIDTH + 1 || parts.len() == 1 {
        return typed(indent, "", ty, tail);
    }
    let last = parts.len() - 1;
    let part = |(at, part): (usize, &&str)| {
        let or = if at == 0 { "" } else { "| " };
        typed(indent, or, part, if at == last { tail } else { "" })
    };
    parts.iter().enumerate().map(part).collect()
}

/// `text` split at each `at` that is in no brackets.
fn apart<'a>(text: &'a str, at: &str) -> Vec<&'a str> {
    let (mut parts, mut start, mut depth) = (Vec::new(), 0, 0usize);
    for (i, c) in text.char_indices() {
        match c {
            '[' => depth += 1,
            ']' => depth = depth.saturating_sub(1),
            _ if depth == 0 && i >= start && text[i..].starts_with(at) => {
                parts.push(&text[start..i]);
                start = i + at.len();
            }
            _ => {}
        }
    }
    parts.push(&text[start..]);
    parts
}

/// `text` wrapped at 79 columns, on spaces.
pub(super) fn wrap(text: &str) -> String {
    crate::common::wrap(text, 79)
}

/// `head(args)` at `indent`, on one line when it fits, else black's
/// right-hand split.
pub(super) fn call(indent: usize, head: &str, args: &str) -> String {
    let pad = " ".repeat(indent);
    let line = format!("{pad}{head}({args})\n");
    if line.len() <= WIDTH + 1 {
        return line;
    }
    format!("{pad}{head}(\n{pad}    {args}\n{pad})\n")
}

#[cfg(test)]
#[path = "layout.test.rs"]
mod tests;
