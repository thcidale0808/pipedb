//! How Python spells text, so that messages and EXPLAIN output match the reference. The rules
//! live in `core::python`; these are the shapes the SQL engine calls.

use crate::core::python::{PyFloat, PyRepr};

/// `str.isspace()`, which also accepts the separators U+001C to U+001F.
pub(crate) fn is_space(c: char) -> bool {
    c.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&c)
}

/// `str.isprintable()` for one character.
pub(crate) fn is_printable(c: char) -> bool {
    c == ' ' || PyRepr::is_printable(c)
}

/// `repr()` of a `str`.
pub(crate) fn repr_str(text: &str) -> String {
    PyRepr(text).to_string()
}

/// `repr()` of a `float`.
pub(crate) fn repr_float(value: f64) -> String {
    PyFloat(value).to_string()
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
