//! How Python spells text, so that messages and EXPLAIN output match the reference.

use unicode_general_category::{GeneralCategory, get_general_category};

/// `str.isspace()`, which also accepts the separators U+001C to U+001F.
pub(crate) fn is_space(c: char) -> bool {
    c.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&c)
}

/// `str.isprintable()` for one character.
pub(crate) fn is_printable(c: char) -> bool {
    use GeneralCategory::*;
    c == ' '
        || !matches!(
            get_general_category(c),
            Control
                | Format
                | Surrogate
                | PrivateUse
                | Unassigned
                | LineSeparator
                | ParagraphSeparator
                | SpaceSeparator
        )
}

/// `repr()` of a `str`.
pub(crate) fn repr_str(text: &str) -> String {
    let quote = if text.contains('\'') && !text.contains('"') {
        '"'
    } else {
        '\''
    };
    let mut out = String::from(quote);
    for c in text.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            c if c == quote => {
                out.push('\\');
                out.push(c);
            }
            c if is_printable(c) => out.push(c),
            c => match u32::from(c) {
                code @ ..=0xff => out.push_str(&format!("\\x{code:02x}")),
                code @ ..=0xffff => out.push_str(&format!("\\u{code:04x}")),
                code => out.push_str(&format!("\\U{code:08x}")),
            },
        }
    }
    out.push(quote);
    out
}

/// `repr()` of a `float`: the shortest digits that round-trip, with an exponent below 1e-4 and
/// from 1e16.
pub(crate) fn repr_float(value: f64) -> String {
    if value.is_nan() {
        return "nan".into();
    }
    if value.is_infinite() {
        return if value > 0.0 {
            "inf".into()
        } else {
            "-inf".into()
        };
    }
    let mut scientific = format!("{value:e}");
    // Halfway between two shortest spellings, Rust rounds up and Python takes the even digit,
    // which is what formatting to that many digits does.
    let digits = scientific.split('e').next().unwrap_or_default();
    let precision = digits
        .chars()
        .filter(char::is_ascii_digit)
        .count()
        .saturating_sub(1);
    let rounded = format!("{value:.precision$e}");
    if rounded.parse() == Ok(value) {
        scientific = rounded;
    }
    let (mantissa, exponent) = scientific
        .split_once('e')
        .expect("LowerExp writes an exponent");
    let exponent: i32 = exponent.parse().expect("the exponent is an integer");
    if !(-4..16).contains(&exponent) {
        let sign = if exponent < 0 { '-' } else { '+' };
        return format!("{mantissa}e{sign}{:02}", exponent.abs());
    }
    // The same digits, written without an exponent.
    let decimals = (precision as i32 - exponent).max(1) as usize;
    format!("{value:.decimals$}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spells_floats_as_python() {
        for (value, text) in [
            (1.0, "1.0"),
            (-0.0, "-0.0"),
            (0.1, "0.1"),
            (1e15, "1000000000000000.0"),
            (1e16, "1e+16"),
            (1.5e300, "1.5e+300"),
            (0.0001, "0.0001"),
            (1e-7, "1e-07"),
            (-2.5e-10, "-2.5e-10"),
            (1_664_210_000_000_000.2, "1664210000000000.2"),
            (100.0, "100.0"),
            (-123.456, "-123.456"),
            (f64::INFINITY, "inf"),
        ] {
            assert_eq!(repr_float(value), text);
        }
    }

    #[test]
    fn quotes_strings_as_python() {
        assert_eq!(repr_str("a"), "'a'");
        assert_eq!(repr_str("it's"), "\"it's\"");
        assert_eq!(repr_str("'\""), "'\\'\"'");
        assert_eq!(
            repr_str("\\\n\x01é\u{2028}\u{e0001}"),
            "'\\\\\\n\\x01é\\u2028\\U000e0001'"
        );
        assert_eq!(repr_str("\u{a0}"), "'\\xa0'");
    }

    #[test]
    fn separators_count_as_space() {
        assert!(is_space('\u{1c}') && is_space('\u{1f}') && is_space('\u{a0}'));
        assert!(!is_space('\u{1b}') && !is_space('\u{200b}'));
    }
}
