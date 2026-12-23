//! The regular expression in a psql `\d` pattern, read as Python's `re` reads it.
//!
//! `fancy-regex` differs from `re` in what it accepts and in what `\w`, `$`, `{` or a `[` inside
//! a class mean, so a pattern is parsed here as CPython's `re._parser` does, and rewritten.
//! Inline flags, lookbehind, conditional groups and `\N{...}` are refused; psql writes none of
//! them.

use std::iter::Peekable;
use std::str::Chars;

use fancy_regex::Regex;

use crate::pg::compat::text::{SPACE, WORD};

/// `re` refuses a repetition count from here on.
const MAXREPEAT: u64 = u32::MAX as u64;
const NEVER: &str = r"[^\x{0}-\x{10ffff}]";

/// What a quantifier would repeat.
#[derive(Clone, Copy)]
enum Item {
    Nothing,
    Anchor,
    Repeat,
    /// Starts at this offset of the output.
    Atom(usize),
    /// A lookahead or a group that consumes nothing, from this offset. `fancy-regex` cannot
    /// repeat some of them.
    ZeroWidth(usize),
}

struct Group {
    start: usize,
    /// The capture group number.
    number: Option<usize>,
    assertion: bool,
    /// Whether it has anything that can consume a character.
    consumes: bool,
}

/// A compiled pattern, which matches whole values only.
pub struct Pattern(Regex);

impl Pattern {
    /// Compile a Python pattern that will match values of at most `length` characters.
    pub fn new(source: &str, length: usize) -> Result<Self, String> {
        let translated = Translator::new(source, length as u64 + 1).run()?;
        Regex::new(&format!(r"\A(?:{translated})\z"))
            .map(Self)
            .map_err(|error| error.to_string())
    }

    pub fn matches(&self, value: &str) -> Result<bool, String> {
        self.0.is_match(value).map_err(|error| error.to_string())
    }
}

struct Translator<'a> {
    chars: Peekable<Chars<'a>>,
    out: String,
    item: Item,
    groups: Vec<Group>,
    /// Whether each capture group is closed, from group 1.
    closed: Vec<bool>,
    names: Vec<(String, usize)>,
    /// Counts above this match no differently, and would only make a large regex.
    cap: u64,
}

impl<'a> Translator<'a> {
    fn new(source: &'a str, cap: u64) -> Self {
        Self {
            chars: source.chars().peekable(),
            out: String::new(),
            item: Item::Nothing,
            groups: Vec::new(),
            closed: Vec::new(),
            names: Vec::new(),
            cap,
        }
    }

    fn run(mut self) -> Result<String, String> {
        while let Some(c) = self.chars.next() {
            match c {
                '\\' => self.escape()?,
                '[' => self.class()?,
                '(' => self.open()?,
                ')' => self.close()?,
                '|' => {
                    self.out.push('|');
                    self.item = Item::Nothing;
                }
                '.' => self.atom(r"[^\n]"),
                '^' => self.anchor(r"\A"),
                '$' => self.anchor(r"(?=\n?\z)"),
                '*' => self.repeat(0, None)?,
                '+' => self.repeat(1, None)?,
                '?' => self.repeat(0, Some(1))?,
                '{' => self.counted()?,
                _ => self.atom(&literal(u32::from(c))),
            }
        }
        if !self.groups.is_empty() {
            return Err("missing ), unterminated subpattern".into());
        }
        Ok(self.out)
    }

    fn atom(&mut self, text: &str) {
        self.item = Item::Atom(self.out.len());
        self.out.push_str(text);
        self.consume();
    }

    fn consume(&mut self) {
        if let Some(group) = self.groups.last_mut() {
            group.consumes = true;
        }
    }

    fn anchor(&mut self, text: &str) {
        self.item = Item::Anchor;
        self.out.push_str(text);
    }

    fn repeat(&mut self, min: u64, max: Option<u64>) -> Result<(), String> {
        let (start, zero_width) = match self.item {
            Item::Nothing | Item::Anchor => return Err("nothing to repeat".into()),
            Item::Repeat => return Err("multiple repeat".into()),
            Item::Atom(start) => (start, false),
            Item::ZeroWidth(start) => (start, true),
        };
        let lazy = self.chars.next_if_eq(&'?').is_some();
        let possessive = !lazy && self.chars.next_if_eq(&'+').is_some();
        if zero_width {
            // It consumes nothing, so it matches once, or else at most once.
            if min == 0 {
                let mut atom = self.out.split_off(start);
                if max == Some(0) {
                    // Never tried, but it keeps the numbers of the groups.
                    atom.insert_str(0, "(?!)");
                }
                let (first, second) = if lazy || max == Some(0) {
                    ("", &*atom)
                } else {
                    (&*atom, "")
                };
                self.out.push_str(&format!("(?:{first}|{second})"));
            }
        } else {
            let min = min.min(self.cap);
            let max = max.map(|max| max.min(self.cap).to_string());
            self.out
                .push_str(&format!("{{{min},{}}}", max.unwrap_or_default()));
            if lazy {
                self.out.push('?');
            }
        }
        if possessive {
            self.out.insert_str(start, "(?>");
            self.out.push(')');
        }
        self.item = Item::Repeat;
        Ok(())
    }

    /// A `{` is a quantifier only as `{m}`, `{m,}`, `{,n}` or `{m,n}`, and else a literal.
    fn counted(&mut self) -> Result<(), String> {
        let rest = self.chars.clone();
        if self.chars.peek() != Some(&'}') {
            let low = self.digits();
            let high = if self.chars.next_if_eq(&',').is_some() {
                self.digits()
            } else {
                low.clone()
            };
            if self.chars.next_if_eq(&'}').is_some() {
                let count = |digits: &str| -> Result<Option<u64>, String> {
                    if digits.is_empty() {
                        return Ok(None);
                    }
                    match digits.parse() {
                        Ok(number) if number < MAXREPEAT => Ok(Some(number)),
                        _ => Err("the repetition number is too large".into()),
                    }
                };
                let (min, max) = (count(&low)?.unwrap_or(0), count(&high)?);
                if max.is_some_and(|max| max < min) {
                    return Err("min repeat greater than max repeat".into());
                }
                return self.repeat(min, max);
            }
        }
        self.chars = rest;
        self.atom(&literal(u32::from('{')));
        Ok(())
    }

    fn digits(&mut self) -> String {
        std::iter::from_fn(|| self.chars.next_if(char::is_ascii_digit)).collect()
    }

    fn open(&mut self) -> Result<(), String> {
        let mut group = Group {
            start: self.out.len(),
            number: None,
            assertion: false,
            consumes: false,
        };
        let mut name = None;
        if self.chars.next_if_eq(&'?').is_none() {
            self.out.push('(');
        } else {
            match self.next("unexpected end of pattern")? {
                ':' => self.out.push_str("(?:"),
                kind @ ('=' | '!') => {
                    group.assertion = true;
                    self.out.extend(['(', '?', kind]);
                }
                '>' => self.out.push_str("(?>"),
                '#' => {
                    // As `re` reads it, an escaped ")" does not end the comment.
                    const UNTERMINATED: &str = "missing ), unterminated comment";
                    loop {
                        match self.next(UNTERMINATED)? {
                            ')' => return Ok(()),
                            '\\' => {
                                self.next(UNTERMINATED)?;
                            }
                            _ => {}
                        }
                    }
                }
                'P' => match self.next("unexpected end of pattern")? {
                    '<' => {
                        name = Some(self.group_name('>')?);
                        self.out.push('(');
                    }
                    '=' => {
                        let name = self.group_name(')')?;
                        let number = self.names.iter().find(|(known, _)| *known == name);
                        let number = number.ok_or("unknown group name")?.1;
                        return self.reference(number);
                    }
                    _ => return Err("unknown extension".into()),
                },
                _ => return Err("this (?...) group is not supported".into()),
            }
        }
        if self.out[group.start..] == *"(" {
            self.closed.push(false);
            group.number = Some(self.closed.len());
        }
        if let (Some(name), Some(number)) = (name, group.number) {
            if self.names.iter().any(|(known, _)| *known == name) {
                return Err("redefinition of group name".into());
            }
            self.names.push((name, number));
        }
        self.groups.push(group);
        self.item = Item::Nothing;
        Ok(())
    }

    fn group_name(&mut self, end: char) -> Result<String, String> {
        let mut name = String::new();
        loop {
            match self.next("missing group name terminator")? {
                c if c == end => break,
                c => name.push(c),
            }
        }
        // Python's `str.isidentifier`, near enough.
        let mut chars = name.chars();
        match chars.next() {
            Some(first)
                if (first.is_alphabetic() || first == '_')
                    && chars.all(|c| c.is_alphanumeric() || c == '_') =>
            {
                Ok(name)
            }
            _ => Err("bad character in group name".into()),
        }
    }

    fn close(&mut self) -> Result<(), String> {
        let group = self.groups.pop().ok_or("unbalanced parenthesis")?;
        self.out.push(')');
        if let Some(number) = group.number {
            self.closed[number - 1] = true;
        }
        self.item = if group.consumes && !group.assertion {
            self.consume();
            Item::Atom(group.start)
        } else {
            Item::ZeroWidth(group.start)
        };
        Ok(())
    }

    fn reference(&mut self, number: usize) -> Result<(), String> {
        match self.closed.get(number.wrapping_sub(1)) {
            Some(true) => {
                self.atom(&format!(r"(?:\{number})"));
                Ok(())
            }
            Some(false) => Err("cannot refer to an open group".into()),
            None => Err(format!("invalid group reference {number}")),
        }
    }

    fn next(&mut self, error: &str) -> Result<char, String> {
        self.chars.next().ok_or_else(|| error.to_string())
    }

    /// An escape outside a class.
    fn escape(&mut self) -> Result<(), String> {
        let c = self.next("bad escape (end of pattern)")?;
        match c {
            'A' => self.anchor(r"\A"),
            'Z' | 'z' => self.anchor(r"\z"),
            'b' => self.anchor(&format!("(?:(?<={WORD})(?!{WORD})|(?<!{WORD})(?={WORD}))")),
            'B' => self.anchor(&format!("(?:(?<={WORD})(?={WORD})|(?<!{WORD})(?!{WORD}))")),
            '1'..='9' => {
                let mut digits = String::from(c);
                if let Some(second) = self.chars.next_if(char::is_ascii_digit) {
                    digits.push(second);
                    let octal = |d: char| d.is_digit(8);
                    if octal(c)
                        && octal(second)
                        && let Some(third) = self.chars.next_if(|d| octal(*d))
                    {
                        digits.push(third);
                        let code = byte(&digits)?;
                        self.atom(&literal(code));
                        return Ok(());
                    }
                }
                let number = digits.parse().map_err(|_| "bad escape")?;
                self.reference(number)?;
            }
            _ => match category(c) {
                Some(class) => self.atom(&class),
                None => {
                    let code = self.character(c)?;
                    self.atom(&literal(code));
                }
            },
        }
        Ok(())
    }

    /// The code point of an escape that stands for one character, inside a class or not.
    fn character(&mut self, c: char) -> Result<u32, String> {
        let simple = match c {
            'a' => Some(7),
            'f' => Some(12),
            'n' => Some(10),
            'r' => Some(13),
            't' => Some(9),
            'v' => Some(11),
            _ => None,
        };
        if let Some(code) = simple {
            return Ok(code);
        }
        match c {
            'x' => self.hex(2),
            'u' => self.hex(4),
            'U' => self.hex(8),
            '0'..='7' => {
                let mut digits = String::from(c);
                while digits.len() < 3
                    && let Some(digit) = self.chars.next_if(|d| d.is_digit(8))
                {
                    digits.push(digit);
                }
                byte(&digits)
            }
            _ if c.is_ascii_alphanumeric() => Err(format!("bad escape \\{c}")),
            _ => Ok(u32::from(c)),
        }
    }

    fn hex(&mut self, length: usize) -> Result<u32, String> {
        let digits: String = (0..length)
            .map_while(|_| self.chars.next_if(char::is_ascii_hexdigit))
            .collect();
        match u32::from_str_radix(&digits, 16) {
            Ok(code) if digits.len() == length && code <= 0x10ffff => Ok(code),
            _ => Err("incomplete or bad escape".into()),
        }
    }

    fn class(&mut self) -> Result<(), String> {
        const UNTERMINATED: &str = "unterminated character set";
        let negated = self.chars.next_if_eq(&'^').is_some();
        let mut items = String::new();
        let mut first = true;
        loop {
            let c = self.next(UNTERMINATED)?;
            if c == ']' && !first {
                break;
            }
            first = false;
            let low = self.class_item(c)?;
            if self.chars.next_if_eq(&'-').is_none() {
                push_item(&mut items, low);
                continue;
            }
            let c = self.next(UNTERMINATED)?;
            if c == ']' {
                push_item(&mut items, low);
                push_item(&mut items, Ok(u32::from('-')));
                break;
            }
            match (low, self.class_item(c)?) {
                (Ok(low), Ok(high)) if low <= high => push_range(&mut items, low, high),
                _ => return Err("bad character range".into()),
            }
        }
        let class = match (items.is_empty(), negated) {
            (false, false) => format!("[{items}]"),
            (false, true) => format!("[^{items}]"),
            (true, false) => NEVER.into(),
            (true, true) => r"[\x{0}-\x{10ffff}]".into(),
        };
        self.atom(&class);
        Ok(())
    }

    /// A code point, or else the class of an escape such as `\d`.
    fn class_item(&mut self, c: char) -> Result<Result<u32, String>, String> {
        if c != '\\' {
            return Ok(Ok(u32::from(c)));
        }
        let c = self.next("bad escape (end of pattern)")?;
        Ok(match category(c) {
            Some(class) => Err(class),
            None if c == 'b' => Ok(8),
            None if matches!(c, '8' | '9') => return Err(format!("bad escape \\{c}")),
            None => Ok(self.character(c)?),
        })
    }
}

/// The class that `\d`, `\s`, `\w` or its negation stands for.
fn category(c: char) -> Option<String> {
    Some(match c {
        'd' => r"\d".into(),
        'D' => r"\D".into(),
        's' => SPACE.into(),
        'S' => SPACE.replacen('[', "[^", 1),
        'w' => WORD.into(),
        'W' => WORD.replacen('[', "[^", 1),
        _ => return None,
    })
}

/// The value of an octal escape, which must fit in a byte.
fn byte(digits: &str) -> Result<u32, String> {
    match u32::from_str_radix(digits, 8) {
        Ok(code) if code <= 0o377 => Ok(code),
        _ => Err("octal escape value outside of range 0-0o377".into()),
    }
}

/// A character for `fancy-regex`. A surrogate, which no string holds, matches nothing.
fn literal(code: u32) -> String {
    match char::from_u32(code) {
        Some(c) if c.is_ascii_alphanumeric() || c == '_' => c.into(),
        Some(_) => format!(r"\x{{{code:x}}}"),
        None => NEVER.into(),
    }
}

fn push_item(items: &mut String, item: Result<u32, String>) {
    match item {
        Ok(code) if char::from_u32(code).is_some() => items.push_str(&literal(code)),
        Ok(_) => {}
        Err(class) => items.push_str(&class),
    }
}

/// Add a range, leaving out the surrogates at its ends.
fn push_range(items: &mut String, low: u32, high: u32) {
    let low = if (0xd800..=0xdfff).contains(&low) {
        0xe000
    } else {
        low
    };
    let high = if (0xd800..=0xdfff).contains(&high) {
        0xd7ff
    } else {
        high
    };
    if low <= high {
        items.push_str(&format!("{}-{}", literal(low), literal(high)));
    }
}
