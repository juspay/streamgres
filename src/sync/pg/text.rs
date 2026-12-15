//! The text forms Postgres uses for the values the engine carries in a
//! form of its own: the epoch-millisecond reading of a time, a JSON array
//! read from `to_json(column)`, and the `{a,b}` array literal the change
//! feed delivers, each turned into the [`Value`] the column's declared
//! type calls for; and the **standard form** of a JSON value, the one text
//! every JSON cell and every JSON literal is brought into, so that two
//! equal values are two equal texts.
//!
//! # The standard form of JSON
//!
//! It is the text `jsonb` writes, with numbers written one way: a space
//! after every `:` and `,`, an object's keys once each, by length and then
//! by bytes, strings escaped as JSON, and a number as its plain decimal
//! digits without an exponent and without zeros padding its fraction
//! (`1.50` and `1.5` are both `1.5`, `1.0` and `1e0` are both `1`, `-0` is
//! `0`). Three things arrive and each is brought into it where it enters:
//!
//! - a `jsonb` cell, from a read (`column::jsonb::text`) or the change
//!   feed, is already that text except for a padded fraction, which
//!   [`standard_json`] looks for at the speed of a copy and trims without
//!   parsing the document;
//! - a `json` cell is whatever text was stored: a read has Postgres turn
//!   it into `jsonb` (the same `::jsonb` cast), and the change feed, which
//!   delivers the stored text, parses and rewrites it ([`json_as_jsonb`]);
//! - a literal from a client's query is written by [`jsonb_text`].

use std::borrow::Cow;

use crate::model::{Day, Time, Timestamp, Value, ValueType};

/// A JSON value in the standard form (see the module docs): what a
/// literal compared with a JSON column is written as, so equality of the
/// two texts is equality of the two values.
pub fn jsonb_text(value: &serde_json::Value) -> String {
    let mut out = String::new();
    write_jsonb(value, &mut out);
    out
}

/// Append `value` in the standard form.
fn write_jsonb(value: &serde_json::Value, out: &mut String) {
    match value {
        serde_json::Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push_str(", ");
                }
                write_jsonb(item, out);
            }
            out.push(']');
        }
        serde_json::Value::Object(entries) => {
            let mut keys: Vec<&String> = entries.keys().collect();
            keys.sort_by(|a, b| {
                a.len()
                    .cmp(&b.len())
                    .then_with(|| a.as_bytes().cmp(b.as_bytes()))
            });
            out.push('{');
            for (index, key) in keys.into_iter().enumerate() {
                if index > 0 {
                    out.push_str(", ");
                }
                out.push_str(&serde_json::Value::String(key.clone()).to_string());
                out.push_str(": ");
                write_jsonb(&entries[key], out);
            }
            out.push('}');
        }
        serde_json::Value::Number(number) => write_number(number, out),
        scalar => out.push_str(&scalar.to_string()),
    }
}

/// Append a number in the standard form: an integer as its digits, any
/// other as the shortest decimal that reads back as the same double,
/// which is what a JavaScript client wrote and so what `jsonb` stored;
/// never an exponent, never a padded fraction, and zero without a sign.
fn write_number(number: &serde_json::Number, out: &mut String) {
    use std::fmt::Write;
    if let Some(int) = number.as_i64() {
        let _ = write!(out, "{int}");
    } else if let Some(int) = number.as_u64() {
        let _ = write!(out, "{int}");
    } else {
        match number.as_f64() {
            Some(0.0) => out.push('0'),
            Some(float) => {
                let _ = write!(out, "{float}");
            }
            None => out.push_str(&number.to_string()),
        }
    }
}

/// A `jsonb` cell's text in the standard form: the text itself unless a
/// number in it carries zeros padding its fraction (`jsonb` keeps the
/// scale a number was stored with), which are trimmed. Nearly every cell
/// has none, and is found so by a vectorised search for a `.` between
/// digits whose fraction ends in `0`: the cost of a copy, nothing parsed,
/// nothing allocated. Only a cell with such a candidate is walked with its
/// strings skipped, since the candidate may be text (`"v1.50"`) rather
/// than a number.
pub fn standard_json(text: &str) -> Cow<'_, str> {
    let bytes = text.as_bytes();
    let candidate = memchr::memchr_iter(b'.', bytes).any(|dot| padding(bytes, dot).is_some());
    if candidate {
        trimmed(text)
    } else {
        Cow::Borrowed(text)
    }
}

/// The padded fraction at the `.` at `dot`, if there is one: where the
/// number's kept text ends (before the `.` when the whole fraction is
/// zeros) and where the fraction ends. None when the `.` is not between
/// digits, the fraction does not end in `0`, or an exponent follows
/// (`jsonb` never writes one, so such text is not its output).
fn padding(bytes: &[u8], dot: usize) -> Option<(usize, usize)> {
    if dot == 0 || !bytes[dot - 1].is_ascii_digit() {
        return None;
    }
    let fraction = dot + 1;
    let digits = bytes[fraction..]
        .iter()
        .take_while(|byte| byte.is_ascii_digit())
        .count();
    let end = fraction + digits;
    if digits == 0 || bytes[end - 1] != b'0' || matches!(bytes.get(end), Some(b'e' | b'E')) {
        return None;
    }
    let kept = bytes[fraction..end]
        .iter()
        .rposition(|byte| *byte != b'0')
        .map_or(0, |last| last + 1);
    Some((if kept == 0 { dot } else { fraction + kept }, end))
}

/// `text` with every padded fraction outside a string trimmed; borrowed
/// when the candidates all turned out to be inside strings.
fn trimmed(text: &str) -> Cow<'_, str> {
    let bytes = text.as_bytes();
    let mut out: Option<String> = None;
    let mut copied = 0;
    let mut index = 0;
    while let Some(found) = memchr::memchr2(b'"', b'.', &bytes[index..]) {
        let at = index + found;
        if bytes[at] == b'"' {
            index = after_string(bytes, at + 1);
            continue;
        }
        index = at + 1;
        if let Some((keep_to, end)) = padding(bytes, at) {
            let out = out.get_or_insert_with(|| String::with_capacity(text.len()));
            out.push_str(&text[copied..keep_to]);
            copied = end;
            index = end;
        }
    }
    match out {
        None => Cow::Borrowed(text),
        Some(mut out) => {
            out.push_str(&text[copied..]);
            Cow::Owned(out)
        }
    }
}

/// The index just past the string whose opening quote ends at `index`: the
/// next `"` that no `\` escapes; the end of the text when it never closes.
fn after_string(bytes: &[u8], mut index: usize) -> usize {
    while index < bytes.len() {
        match memchr::memchr2(b'"', b'\\', &bytes[index..]) {
            Some(found) if bytes[index + found] == b'"' => return index + found + 1,
            Some(found) => index += found + 2,
            None => break,
        }
    }
    bytes.len()
}

/// A `json` cell's stored text in the standard form: parsed and written
/// the way `jsonb` would hold it (the last of a repeated key wins, as it
/// does there). Text that does not parse is kept as it is. A number with
/// more digits than a double holds is written as the double, where the
/// `::jsonb` cast of a read keeps every digit; no JavaScript client can
/// write or read such a number.
pub fn json_as_jsonb(text: &str) -> String {
    match serde_json::from_str::<serde_json::Value>(text) {
        Ok(value) => jsonb_text(&value),
        Err(_) => text.to_owned(),
    }
}

// Days from 1970-01-01 to Postgres's epoch, 2000-01-01.
const PG_EPOCH_DAYS: i64 = 10_957;
const MICROS_PER_DAY: i64 = 86_400_000_000;

// The feed's session writes dates as ISO in UTC (`replication_config`), so these are the only forms to read and write.

/// A `timestamp` or `timestamptz` as Postgres writes it under `DateStyle=ISO, TimeZone=UTC`.
pub fn timestamp(text: &str) -> Option<Timestamp> {
    match text {
        "infinity" => return Some(Timestamp::INFINITY),
        "-infinity" => return Some(Timestamp::NEG_INFINITY),
        _ => {}
    }
    let (text, bc) = era(text);
    let (date, rest) = text.split_once(' ')?;
    let zone_at = rest.find(['+', '-']).unwrap_or(rest.len());
    let (clock, zone) = rest.split_at(zone_at);
    let micros = days(date, bc)?
        .checked_mul(MICROS_PER_DAY)?
        .checked_add(time_micros(clock)?)?
        .checked_sub(offset_micros(zone)?)?;
    Some(Timestamp(micros))
}

/// A `date` as Postgres writes it under `DateStyle=ISO`.
pub fn day(text: &str) -> Option<Day> {
    match text {
        "infinity" => return Some(Day::INFINITY),
        "-infinity" => return Some(Day::NEG_INFINITY),
        _ => {}
    }
    let (text, bc) = era(text);
    i32::try_from(days(text, bc)?).ok().map(Day)
}

/// A `time` as Postgres writes it; `24:00:00` is its own value.
pub fn time(text: &str) -> Option<Time> {
    time_micros(text).map(Time)
}

/// `at` as an untyped literal both time types read alike: a `timestamptz` as this instant in UTC, a `timestamp` ignoring the offset.
pub fn timestamp_literal(at: Timestamp) -> String {
    match at {
        Timestamp::INFINITY => return "infinity".to_owned(),
        Timestamp::NEG_INFINITY => return "-infinity".to_owned(),
        _ => {}
    }
    let days = at.0.div_euclid(MICROS_PER_DAY);
    let clock = Time(at.0.rem_euclid(MICROS_PER_DAY)).text();
    let (date, bc) = date_text(days);
    format!("{date} {clock}+00{bc}")
}

/// `day` as Postgres writes it.
pub fn day_literal(day: Day) -> String {
    match day {
        Day::INFINITY => "infinity".to_owned(),
        Day::NEG_INFINITY => "-infinity".to_owned(),
        _ => {
            let (date, bc) = date_text(i64::from(day.0));
            format!("{date}{bc}")
        }
    }
}

// The text without its ` BC` suffix, and whether it had one.
fn era(text: &str) -> (&str, bool) {
    match text.strip_suffix(" BC") {
        Some(rest) => (rest, true),
        None => (text, false),
    }
}

// Days since 2000-01-01 of `YYYY-MM-DD`, the year counted back from 1 BC when `bc`.
fn days(date: &str, bc: bool) -> Option<i64> {
    let mut parts = date.splitn(3, '-');
    let year: i64 = parts.next()?.parse().ok()?;
    let month: i64 = parts.next()?.parse().ok()?;
    let day: i64 = parts.next()?.parse().ok()?;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || year < 1 {
        return None;
    }
    let year = if bc { 1 - year } else { year };
    Some(days_from_civil(year, month, day) - PG_EPOCH_DAYS)
}

// `YYYY-MM-DD` and its era suffix for a day counted from 2000-01-01.
fn date_text(days: i64) -> (String, &'static str) {
    let (year, month, day) = civil_from_days(days + PG_EPOCH_DAYS);
    let (year, bc) = if year < 1 { (1 - year, " BC") } else { (year, "") };
    (format!("{year:04}-{month:02}-{day:02}"), bc)
}

// Microseconds of `HH:MM:SS[.ffffff]`.
fn time_micros(text: &str) -> Option<i64> {
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    let mut parts = whole.splitn(3, ':');
    let hours: i64 = parts.next()?.parse().ok()?;
    let minutes: i64 = parts.next()?.parse().ok()?;
    let seconds: i64 = parts.next()?.parse().ok()?;
    if fraction.len() > 6 || !fraction.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let fraction: i64 = format!("{fraction:0<6}").parse().ok()?;
    let micros = ((hours * 60 + minutes) * 60 + seconds) * 1_000_000 + fraction;
    (0..=MICROS_PER_DAY).contains(&micros).then_some(micros)
}

// Microseconds east of UTC of `+HH`, `+HH:MM` or `+HH:MM:SS`; none is UTC.
fn offset_micros(zone: &str) -> Option<i64> {
    if zone.is_empty() {
        return Some(0);
    }
    let (sign, rest) = zone.split_at(1);
    let sign = if sign == "-" { -1 } else { 1 };
    let mut seconds = 0;
    for (index, part) in rest.split(':').enumerate() {
        let unit = [3600, 60, 1].get(index)?;
        seconds += part.parse::<i64>().ok()? * unit;
    }
    Some(sign * seconds * 1_000_000)
}

// Days since 1970-01-01 of a proleptic Gregorian date (Howard Hinnant's algorithm), year 0 being 1 BC.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

// The inverse of `days_from_civil`.
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let days = days + 719_468;
    let era = days.div_euclid(146_097);
    let day_of_era = days - era * 146_097;
    let year_of_era = (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted + 2) / 5 + 1;
    let month = if shifted < 10 { shifted + 3 } else { shifted - 9 };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

/// A JSON array text (what `to_json(column)::text` returns for an array
/// column) as a [`Value::List`] of `inner`-typed items; text that is not
/// a JSON array is kept whole as a string.
pub fn json_list(text: &str, inner: &ValueType) -> Value {
    match serde_json::from_str::<serde_json::Value>(text) {
        Ok(serde_json::Value::Array(items)) => {
            Value::List(items.iter().map(|item| json_scalar(item, inner)).collect())
        }
        _ => Value::String(text.to_owned()),
    }
}

/// One JSON scalar as the [`Value`] the item type calls for.
fn json_scalar(item: &serde_json::Value, inner: &ValueType) -> Value {
    match item {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(flag) => Value::Bool(*flag),
        serde_json::Value::Number(number) => match (number.as_i64(), inner) {
            (Some(int), ValueType::Float) => Value::Float(int as f64),
            (Some(int), _) => Value::Int(int),
            (None, _) => Value::Float(number.as_f64().unwrap_or(f64::NAN)),
        },
        serde_json::Value::String(text) => scalar_text(text, inner),
        other => Value::String(other.to_string()),
    }
}

/// A Postgres array literal (`{a,"b c",NULL}`) as a [`Value::List`] of
/// `inner`-typed items.
pub fn array_literal(text: &str, inner: &ValueType) -> Value {
    let body = text
        .trim()
        .strip_prefix('{')
        .and_then(|rest| rest.strip_suffix('}'));
    let Some(body) = body else {
        return Value::String(text.to_owned());
    };
    if body.is_empty() {
        return Value::List(Vec::new());
    }
    let mut items = Vec::new();
    let mut current = String::new();
    let mut quoted = false;
    let mut was_quoted = false;
    let mut escaped = false;
    let mut depth = 0usize;
    for character in body.chars() {
        if escaped {
            current.push(character);
            escaped = false;
        } else if quoted {
            match character {
                '\\' => escaped = true,
                '"' => quoted = false,
                other => current.push(other),
            }
        } else {
            match character {
                '"' => {
                    quoted = true;
                    was_quoted = true;
                }
                '{' => {
                    depth += 1;
                    current.push(character);
                }
                '}' => {
                    depth = depth.saturating_sub(1);
                    current.push(character);
                }
                ',' if depth == 0 => {
                    items.push(array_item(&current, was_quoted, inner));
                    current.clear();
                    was_quoted = false;
                }
                other => current.push(other),
            }
        }
    }
    items.push(array_item(&current, was_quoted, inner));
    Value::List(items)
}

/// One element of an array literal: an unquoted `NULL` is null, anything
/// else the scalar the item type calls for.
fn array_item(text: &str, was_quoted: bool, inner: &ValueType) -> Value {
    if !was_quoted && text.eq_ignore_ascii_case("NULL") {
        return Value::Null;
    }
    scalar_text(text, inner)
}

/// A scalar in text form as the [`Value`] its type calls for; text that
/// does not parse as the type stays a string.
fn scalar_text(text: &str, inner: &ValueType) -> Value {
    match inner {
        ValueType::Int => text
            .parse()
            .map(Value::Int)
            .unwrap_or_else(|_| Value::String(text.to_owned())),
        ValueType::Float => text
            .parse()
            .map(Value::Float)
            .unwrap_or_else(|_| Value::String(text.to_owned())),
        ValueType::Bool => match text {
            "t" | "true" => Value::Bool(true),
            "f" | "false" => Value::Bool(false),
            other => Value::String(other.to_owned()),
        },
        _ => Value::String(text.to_owned()),
    }
}

#[cfg(test)]
#[path = "text_tests.rs"]
mod tests;
