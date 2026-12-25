//! The pieces of Python behaviour that pipedb exposes: `repr()`, `int()`, `float()` and
//! `pathlib`.

use std::fmt::{self, Write as _};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use serde_json::Value as Json;
use unicode_general_category::{GeneralCategory, get_general_category};

use crate::error::{IoContext, Result};

/// `repr()` of a `str`.
pub struct PyRepr<'a>(pub &'a str);

impl PyRepr<'_> {
    pub(crate) fn is_printable(c: char) -> bool {
        use GeneralCategory::*;
        !matches!(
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
}

impl fmt::Display for PyRepr<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let quote = if self.0.contains('\'') && !self.0.contains('"') {
            '"'
        } else {
            '\''
        };
        f.write_char(quote)?;
        for c in self.0.chars() {
            match c {
                '\t' => f.write_str("\\t")?,
                '\n' => f.write_str("\\n")?,
                '\r' => f.write_str("\\r")?,
                '\\' => f.write_str("\\\\")?,
                c if c == quote => write!(f, "\\{c}")?,
                ' '..='~' => f.write_char(c)?,
                c if !c.is_ascii() && Self::is_printable(c) => f.write_char(c)?,
                c => match u32::from(c) {
                    n @ ..=0xff => write!(f, "\\x{n:02x}")?,
                    n @ ..=0xffff => write!(f, "\\u{n:04x}")?,
                    n => write!(f, "\\U{n:08x}")?,
                },
            }
        }
        f.write_char(quote)
    }
}

/// `repr()` of a `float`.
pub struct PyFloat(pub f64);

impl PyFloat {
    /// The shortest digits that round-trip, as `d.ddde<exponent>`.
    fn shortest(number: f64) -> String {
        let shortest = format!("{number:e}");
        // Where two such forms are equally near, Rust rounds the last digit up and Python makes
        // it even, as formatting to a set precision does.
        let mantissa = shortest.split('e').next().unwrap_or_default();
        let precision = mantissa
            .split_once('.')
            .map_or(0, |(_, fraction)| fraction.len());
        let even = format!("{number:.precision$e}");
        if even.parse() == Ok(number) {
            even
        } else {
            shortest
        }
    }
}

impl fmt::Display for PyFloat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let number = self.0;
        if number.is_nan() {
            return f.write_str("nan");
        }
        if number.is_infinite() {
            return f.write_str(if number > 0.0 { "inf" } else { "-inf" });
        }
        let shortest = Self::shortest(number);
        let (mantissa, exponent) = shortest.split_once('e').unwrap_or((&shortest, "0"));
        let exponent: i32 = exponent.parse().unwrap_or(0);
        let (sign, mantissa) = match mantissa.strip_prefix('-') {
            Some(rest) => ("-", rest),
            None => ("", mantissa),
        };
        if !(-4..16).contains(&exponent) {
            let exponent_sign = if exponent < 0 { '-' } else { '+' };
            return write!(
                f,
                "{sign}{mantissa}e{exponent_sign}{:02}",
                exponent.unsigned_abs()
            );
        }
        let digits = mantissa.replace('.', "");
        if exponent < 0 {
            let zeros = "0".repeat(exponent.unsigned_abs() as usize - 1);
            return write!(f, "{sign}0.{zeros}{digits}");
        }
        let whole = exponent as usize + 1;
        if digits.len() > whole {
            write!(f, "{sign}{}.{}", &digits[..whole], &digits[whole..])
        } else {
            write!(f, "{sign}{digits}{}.0", "0".repeat(whole - digits.len()))
        }
    }
}

/// A parsed JSON value seen as the Python object that `json.loads` would return.
pub struct PyJson<'a>(pub &'a Json);

impl PyJson<'_> {
    /// The text of the number if it is an `int` in Python, having no fraction or exponent.
    pub fn int_text(&self) -> Option<String> {
        let Json::Number(number) = self.0 else {
            return None;
        };
        let text = number.to_string();
        (!text.contains(['.', 'e', 'E'])).then_some(text)
    }

    /// The value of a non-negative `int` that fits in 64 bits.
    pub fn unsigned(&self) -> Option<u64> {
        self.int_text()?.parse().ok()
    }

    /// Python's `bool()`.
    pub fn truthy(&self) -> bool {
        match self.0 {
            Json::Null => false,
            Json::Bool(flag) => *flag,
            Json::Number(number) => number.as_f64() != Some(0.0),
            Json::String(text) => !text.is_empty(),
            Json::Array(items) => !items.is_empty(),
            Json::Object(map) => !map.is_empty(),
        }
    }

    /// Python's `str()`.
    pub fn text(&self) -> String {
        match self.0 {
            Json::String(text) => text.clone(),
            _ => self.to_string(),
        }
    }
}

/// Python's `repr()`.
impl fmt::Display for PyJson<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Json::Null => f.write_str("None"),
            Json::Bool(true) => f.write_str("True"),
            Json::Bool(false) => f.write_str("False"),
            Json::Number(number) => match self.int_text() {
                Some(text) => f.write_str(&text),
                None => {
                    let value = number.to_string().parse().unwrap_or(f64::NAN);
                    PyFloat(value).fmt(f)
                }
            },
            Json::String(text) => PyRepr(text).fmt(f),
            Json::Array(items) => {
                f.write_char('[')?;
                for (index, item) in items.iter().enumerate() {
                    if index > 0 {
                        f.write_str(", ")?;
                    }
                    PyJson(item).fmt(f)?;
                }
                f.write_char(']')
            }
            Json::Object(map) => {
                f.write_char('{')?;
                for (index, (key, value)) in map.iter().enumerate() {
                    if index > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{}: {}", PyRepr(key), PyJson(value))?;
                }
                f.write_char('}')
            }
        }
    }
}

/// Text to be read by Python's `int()` or `float()`.
pub struct PyNumber<'a>(pub &'a str);

impl PyNumber<'_> {
    /// `int()` refuses longer strings, to bound the time a conversion takes.
    const MAX_INT_DIGITS: usize = 4300;

    /// Strip whitespace, turn any Unicode decimal digit into ASCII and drop the underscores
    /// that separate digits. None if the text holds an underscore anywhere else.
    fn normalized(&self) -> Option<String> {
        let chars: Vec<char> = self
            .0
            .trim_matches(char::is_whitespace)
            .chars()
            .map(|c| Self::ascii_digit(c).unwrap_or(c))
            .collect();
        let mut text = String::with_capacity(chars.len());
        for (index, &c) in chars.iter().enumerate() {
            if c != '_' {
                text.push(c);
                continue;
            }
            let before = index.checked_sub(1).map(|i| chars[i]);
            let after = chars.get(index + 1);
            if !before.is_some_and(|c| c.is_ascii_digit())
                || !after.is_some_and(char::is_ascii_digit)
            {
                return None;
            }
        }
        Some(text)
    }

    /// Unicode decimal digits come in runs of ten, from zero to nine.
    fn ascii_digit(c: char) -> Option<char> {
        let is_digit = |c| get_general_category(c) == GeneralCategory::DecimalNumber;
        if c.is_ascii() || !is_digit(c) {
            return None;
        }
        let preceding = (1..)
            .map_while(|back| char::from_u32(u32::from(c) - back))
            .take_while(|&c| is_digit(c))
            .count();
        char::from_digit(preceding as u32 % 10, 10)
    }

    /// The `int()` of the text, as a sign and ASCII digits of any length.
    pub fn int_digits(&self) -> Option<String> {
        let text = self.normalized()?;
        let digits = text.strip_prefix(['+', '-']).unwrap_or(&text);
        if digits.is_empty()
            || digits.len() > Self::MAX_INT_DIGITS
            || !digits.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        Some(text)
    }

    pub fn float(&self) -> Option<f64> {
        self.normalized()?.parse().ok()
    }
}

/// The `pathlib.Path` operations whose behaviour shows in results and error messages.
pub struct PyPath<'a>(pub &'a Path);

impl PyPath<'_> {
    /// `Path.absolute()`: drop `.` and repeated separators, but keep `..` and symlinks.
    pub fn absolute(&self) -> Result<PathBuf> {
        let path = if self.0.is_absolute() {
            self.0.to_path_buf()
        } else {
            std::env::current_dir().unnamed()?.join(self.0)
        };
        Ok(path.components().collect())
    }

    /// `Path.mkdir(parents=True, exist_ok=exist_ok)`.
    pub fn mkdir_parents(&self, exist_ok: bool) -> Result<()> {
        match fs::create_dir(self.0) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => match self.0.parent() {
                Some(parent) => {
                    PyPath(parent).mkdir_parents(true)?;
                    match fs::create_dir(self.0) {
                        Err(error) if !(exist_ok && self.0.is_dir()) => Err(error).at(self.0),
                        _ => Ok(()),
                    }
                }
                None => Err(error).at(self.0),
            },
            Err(_) if exist_ok && self.0.is_dir() => Ok(()),
            Err(error) => Err(error).at(self.0),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repr_quotes_like_python() {
        for (text, expected) in [
            ("a", "'a'"),
            ("it's", "\"it's\""),
            ("'\"", "'\\'\"'"),
            ("a\\b\n\t\r\x00\x7f", "'a\\\\b\\n\\t\\r\\x00\\x7f'"),
            (
                "café 🐍\u{a0}\u{2028}\u{e000}\u{10ffff}",
                "'café 🐍\\xa0\\u2028\\ue000\\U0010ffff'",
            ),
        ] {
            assert_eq!(PyRepr(text).to_string(), expected);
        }
    }

    #[test]
    fn float_repr_matches_python() {
        for (number, expected) in [
            (1.0, "1.0"),
            (-0.0, "-0.0"),
            (1.25, "1.25"),
            (100.0, "100.0"),
            (1e15, "1000000000000000.0"),
            (1e16, "1e+16"),
            (1.5e-7, "1.5e-07"),
            (0.0001, "0.0001"),
            (1e-5, "1e-05"),
            (-1e100, "-1e+100"),
            // Exact ties between two shortest forms.
            (f64::from_bits(0x430c_6bf5_2634_0002), "1000000000000000.2"),
            (2.0_f64.powi(-25), "2.9802322387695312e-08"),
            (f64::NAN, "nan"),
            (f64::NEG_INFINITY, "-inf"),
        ] {
            assert_eq!(PyFloat(number).to_string(), expected);
        }
    }

    #[test]
    fn numbers_parse_like_python() {
        for (text, expected) in [
            (" 12 ", Some("12")),
            ("1_000", Some("1000")),
            ("١٢", Some("12")),
            ("１２", Some("12")),
            ("𝟗𝟘", Some("90")),
            ("\u{85}-7\u{3000}", Some("-7")),
            ("\u{1c}1", None),
            ("1__0", None),
            ("_1", None),
            ("1_", None),
            ("- 1", None),
            ("", None),
            ("1.0", None),
        ] {
            assert_eq!(PyNumber(text).int_digits().as_deref(), expected, "{text:?}");
        }
        assert_eq!(PyNumber(" 1_000.5e1_0 ").float(), Some(1000.5e10));
        assert_eq!(PyNumber(".5").float(), Some(0.5));
        assert_eq!(PyNumber("1._5").float(), None);
        assert_eq!(PyNumber(&"1".repeat(4301)).int_digits(), None);
    }
}
