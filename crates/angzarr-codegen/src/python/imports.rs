//! What a module of an author's imports, read by Python's own rules of where a statement
//! ends, and where the imports that it lacks go.

/// What `--missing` has to import for the methods it adds.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Imports {
    /// The text, and where in the author's file it goes: after the last import before the
    /// first class.
    At(usize, String),
    /// The lines, each an import of one name, for a file whose imports are not understood
    /// for certain.
    Unplaced(Vec<String>),
}

/// The lines that import what `added`, methods of `fresh`, name and `existing` has not, as
/// `fresh` imports it.
pub(super) fn imports(fresh: &str, existing: &str, added: &str) -> Imports {
    let here = top(existing);
    let needed = |name: &String| {
        let bound = bound(name);
        let there = |here: &Top| here.names.iter().any(|name| name == bound);
        words(added).any(|word| word == bound) && !here.as_ref().is_some_and(there)
    };
    let missing: Vec<(String, Vec<String>)> = top(fresh)
        .unwrap_or_default()
        .imported
        .into_iter()
        .map(|(module, names)| (module, names.into_iter().filter(needed).collect()))
        .collect();
    let Some(here) = here else {
        let line = |(module, names): (String, Vec<String>)| {
            let line = move |name| format!("from {module} import {name}");
            names.into_iter().map(line)
        };
        return Imports::Unplaced(missing.into_iter().flat_map(line).collect());
    };
    let statement = |(module, names): (String, Vec<String>)| {
        let names: String = names.iter().map(|name| format!("    {name},\n")).collect();
        (!names.is_empty()).then(|| format!("from {module} import (\n{names})\n"))
    };
    Imports::At(
        here.end,
        missing.into_iter().filter_map(statement).collect(),
    )
}

/// The name that an import of `name`, as it is written (`UUID as PythonUUID`), gives.
fn bound(name: &str) -> &str {
    name.split_whitespace().last().unwrap_or_default()
}

/// The words of `text`.
fn words(text: &str) -> impl Iterator<Item = &str> {
    text.split(|c: char| !c.is_alphanumeric() && c != '_')
}

/// What a module has before its first class: what each of its `from` statements imports, by
/// its module and as the module names it; the names that all its imports give it; and where
/// the last ends.
#[derive(Default)]
struct Top {
    imported: Vec<(String, Vec<String>)>,
    names: Vec<String>,
    end: usize,
}

/// [`Top`] of `source`; `None` where that is not certain: a statement or a text in quotes
/// that does not end, or an import that shares its line with another statement.
fn top(source: &str) -> Option<Top> {
    let (mut top, mut at) = (Top::default(), 0);
    while at < source.len() {
        let (code, length) = statement(&source[at..])?;
        at += length;
        if code.starts_with("class ") {
            break;
        }
        if !code.starts_with("from ") && !code.starts_with("import ") {
            continue;
        }
        if code.contains(';') {
            return None;
        }
        top.read(&code)?;
        top.end = at;
    }
    Some(top)
}

impl Top {
    /// Adds the import statement `code`.
    fn read(&mut self, code: &str) -> Option<()> {
        let parted = code.split_whitespace().collect::<Vec<_>>().join(" ");
        if let Some(modules) = parted.strip_prefix("import ") {
            let given = |module: &str| match module.contains(" as ") {
                true => bound(module).to_string(),
                false => module
                    .trim()
                    .split('.')
                    .next()
                    .unwrap_or_default()
                    .to_string(),
            };
            self.names.extend(modules.split(',').map(given));
            return Some(());
        }
        let (module, names) = parted.strip_prefix("from ")?.split_once(" import")?;
        let names = names
            .trim()
            .trim_matches(['(', ')'])
            .split(',')
            .map(str::trim);
        let names: Vec<String> = names.filter(|n| !n.is_empty()).map(String::from).collect();
        self.names
            .extend(names.iter().map(|name| bound(name).to_string()));
        self.imported.push((module.to_string(), names));
        Some(())
    }
}

/// Where each statement of `source` begins and ends, comments and blank lines left out.
/// `None` where that is not certain.
pub(super) fn statements(source: &str) -> Option<Vec<(usize, usize)>> {
    let (mut spans, mut at) = (Vec::new(), 0);
    while at < source.len() {
        let (code, length) = statement(&source[at..])?;
        if !code.trim().is_empty() {
            spans.push((at, at + length));
        }
        at += length;
    }
    Some(spans)
}

/// The statement that `text` begins with, without its comments, what it has in quotes and
/// the backslashes that it goes on after; and its length, to the end of its last line.
/// `None` where it does not end.
fn statement(text: &str) -> Option<(String, usize)> {
    let (mut code, mut open, mut at) = (String::new(), 0_usize, 0);
    while let Some(c) = text[at..].chars().next() {
        let rest = &text[at..];
        match c {
            '#' => {
                at += rest.find('\n').unwrap_or(rest.len());
                continue;
            }
            '"' | '\'' => {
                at += quoted(rest, c)?;
                code.push_str("\"\"");
                continue;
            }
            '\\' => {
                let after = rest[1..].strip_prefix('\r').unwrap_or(&rest[1..]);
                let after = after.strip_prefix('\n')?;
                at += rest.len() - after.len();
                code.push(' ');
                continue;
            }
            '(' | '[' | '{' => open += 1,
            ')' | ']' | '}' => open = open.checked_sub(1)?,
            '\n' if open == 0 => return Some((code, at + 1)),
            _ => {}
        }
        code.push(c);
        at += c.len_utf8();
    }
    (open == 0).then_some((code, at))
}

/// The length of the text in quotes that `text` begins with, its quotes included; `None`
/// where it does not end.
fn quoted(text: &str, quote: char) -> Option<usize> {
    let long = quote.to_string().repeat(3);
    let (end, mut at) = match text.starts_with(&long) {
        true => (long, 3),
        false => (quote.to_string(), 1),
    };
    while let Some(c) = text[at..].chars().next() {
        if text[at..].starts_with(&end) {
            return Some(at + end.len());
        }
        match c {
            '\n' if end.len() == 1 => return None,
            '\\' => at += 1 + text[at + 1..].chars().next()?.len_utf8(),
            _ => at += c.len_utf8(),
        }
    }
    None
}

#[cfg(test)]
#[path = "imports.test.rs"]
mod tests;
