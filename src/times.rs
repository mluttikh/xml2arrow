//! Dates and times, as XML Schema writes them: `2026-01-31`,
//! `2026-01-31T08:00:00.5+02:00`.
//!
//! Strict on purpose. A date in another order, a time zone that was guessed or a
//! digit that was cut off would all look like good values later on.

use std::fmt;

use crate::mapping::Unit;

/// Why a text is no date or time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Problem {
    NotADate,
    NotADateTime,
    NoSuchDate,
    NoSuchTime,
    NoSuchOffset,
    /// A date column, and there is more than a date.
    MoreThanADate,
    NeedsOffset(Unit),
    HasOffset(Unit),
    /// The number of digits after the point that are not zero.
    TooPrecise {
        unit: Unit,
        digits: usize,
        utc: bool,
    },
    /// Nanoseconds in 64 bits only reach from 1677 to 2262.
    OutOfRange {
        utc: bool,
    },
}

impl fmt::Display for Problem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = |utc| if utc { "timestamp" } else { "datetime" };
        match *self {
            Self::NotADate => f.write_str("expected a date such as 2026-01-31"),
            Self::NotADateTime => {
                f.write_str("expected a date and time such as 2026-01-31T08:00:00")
            }
            Self::NoSuchDate => f.write_str("there is no such date"),
            Self::NoSuchTime => f.write_str("there is no such time"),
            Self::NoSuchOffset => f.write_str("there is no such time zone offset"),
            Self::MoreThanADate => f.write_str(
                "it has more than a date; use timestamp(s) if it has a time and a time zone, or \
                 datetime(s) if it has only a time",
            ),
            Self::NeedsOffset(unit) => write!(
                f,
                "it has no time zone; use datetime({unit}) if that is intended"
            ),
            Self::HasOffset(unit) => write!(f, "it has a time zone; use timestamp({unit})"),
            Self::TooPrecise { unit, digits, utc } => {
                write!(f, "it has more digits than {unit} can hold")?;
                let finer = [Unit::Millisecond, Unit::Microsecond, Unit::Nanosecond];
                match finer.into_iter().find(|finer| finer.digits() >= digits) {
                    Some(finer) => write!(f, "; use {}({finer})", name(utc)),
                    None => Ok(()),
                }
            }
            Self::OutOfRange { utc } => write!(
                f,
                "it lies outside 1677 to 2262, which is all that ns can hold; use {}(us)",
                name(utc)
            ),
        }
    }
}

impl Unit {
    /// Digits after the point.
    fn digits(self) -> usize {
        match self {
            Self::Second => 0,
            Self::Millisecond => 3,
            Self::Microsecond => 6,
            Self::Nanosecond => 9,
        }
    }
}

const SECONDS_IN_A_DAY: i64 = 86_400;

/// Days since 1970-01-01.
pub(crate) fn date(text: &[u8]) -> Result<i32, Problem> {
    let (days, rest) = split_date(text).ok_or(Problem::NotADate)?;
    if !rest.is_empty() {
        let is_more = matches!(rest[0], b'T' | b't' | b' ' | b'Z' | b'z' | b'+' | b'-');
        return Err(match is_more {
            true => Problem::MoreThanADate,
            false => Problem::NotADate,
        });
    }
    let days = days.ok_or(Problem::NoSuchDate)?;
    Ok(i32::try_from(days).expect("a year has four digits"))
}

/// Units since 1970-01-01T00:00:00. With `utc` that is in UTC, and the text has
/// to say how far it is from it. Without, it is on whatever clock the document
/// means, and the text may not say anything about that.
pub(crate) fn moment(text: &[u8], unit: Unit, utc: bool) -> Result<i64, Problem> {
    let (days, rest) = split_date(text).ok_or(Problem::NotADateTime)?;
    let (time, rest) = rest.split_at_checked(9).ok_or(Problem::NotADateTime)?;
    let &[b'T', h1, h2, b':', m1, m2, b':', s1, s2] = time else {
        return Err(Problem::NotADateTime);
    };
    let two = |tens, ones| number(&[tens, ones]).ok_or(Problem::NotADateTime);
    let (hour, minute, second) = (two(h1, h2)?, two(m1, m2)?, two(s1, s2)?);

    let (fraction, offset) = match rest.strip_prefix(b".") {
        None => (&[][..], rest),
        Some(rest) => {
            let digits = rest.iter().take_while(|b| b.is_ascii_digit()).count();
            if digits == 0 {
                return Err(Problem::NotADateTime);
            }
            rest.split_at(digits)
        }
    };
    let offset = seconds_from_utc(offset)?;

    let days = days.ok_or(Problem::NoSuchDate)?;
    // 24:00:00 is the end of the day, which is the start of the next.
    let is_end_of_day = (hour, minute, second) == (24, 0, 0) && fraction.iter().all(|b| *b == b'0');
    if (hour > 23 && !is_end_of_day) || minute > 59 || second > 59 {
        return Err(Problem::NoSuchTime);
    }
    let offset = match (offset, utc) {
        (Some(offset), true) => offset,
        (None, false) => 0,
        (None, true) => return Err(Problem::NeedsOffset(unit)),
        (Some(_), false) => return Err(Problem::HasOffset(unit)),
    };
    let zeros = fraction.iter().rev().take_while(|b| **b == b'0').count();
    let digits = fraction.len() - zeros;
    if digits > unit.digits() {
        return Err(Problem::TooPrecise { unit, digits, utc });
    }

    let seconds = days * SECONDS_IN_A_DAY + hour * 3600 + minute * 60 + second - offset;
    let places = unit.digits();
    let mut part = 0;
    for place in 0..places {
        part = part * 10
            + fraction
                .get(place)
                .map_or(0, |digit| i64::from(digit - b'0'));
    }
    let scale = 10_i128.pow(u32::try_from(places).expect("at most 9"));
    let value = i128::from(seconds) * scale + i128::from(part);
    i64::try_from(value).map_err(|_| Problem::OutOfRange { utc })
}

/// `Z`, `+02:00` or nothing.
fn seconds_from_utc(text: &[u8]) -> Result<Option<i64>, Problem> {
    let (sign, h1, h2, m1, m2) = match *text {
        [] => return Ok(None),
        [b'Z'] => return Ok(Some(0)),
        [b'+', h1, h2, b':', m1, m2] => (1, h1, h2, m1, m2),
        [b'-', h1, h2, b':', m1, m2] => (-1, h1, h2, m1, m2),
        _ => return Err(Problem::NotADateTime),
    };
    let hours = number(&[h1, h2]).ok_or(Problem::NotADateTime)?;
    let minutes = number(&[m1, m2]).ok_or(Problem::NotADateTime)?;
    // The limit of XML Schema. The largest in use is +14:00.
    if minutes > 59 || hours * 60 + minutes > 14 * 60 {
        return Err(Problem::NoSuchOffset);
    }
    Ok(Some(sign * (hours * 3600 + minutes * 60)))
}

/// Reads `2026-01-31` at the start: days since 1970, or `None` if that day does
/// not exist, and what follows.
fn split_date(text: &[u8]) -> Option<(Option<i64>, &[u8])> {
    let (date, rest) = text.split_at_checked(10)?;
    let &[y1, y2, y3, y4, b'-', m1, m2, b'-', d1, d2] = date else {
        return None;
    };
    let year = number(&[y1, y2, y3, y4])?;
    let (month, day) = (number(&[m1, m2])?, number(&[d1, d2])?);
    let is_leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let length = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap => 29,
        2 => 28,
        _ => 0,
    };
    if day < 1 || day > length {
        return Some((None, rest));
    }
    // Counted in years that begin in March, so that a leap day comes last.
    let (year, month) = match month {
        1 | 2 => (year - 1, month + 9),
        _ => (year, month - 3),
    };
    let day_of_year = (153 * month + 2) / 5 + day - 1;
    let leap_days = year.div_euclid(4) - year.div_euclid(100) + year.div_euclid(400);
    // From 0000-03-01 to 1970-01-01 there are 719,468 days.
    Some((Some(year * 365 + leap_days + day_of_year - 719_468), rest))
}

fn number(digits: &[u8]) -> Option<i64> {
    digits.iter().try_fold(0, |number, digit| {
        let is_digit = digit.is_ascii_digit();
        is_digit.then(|| number * 10 + i64::from(digit - b'0'))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::compute::kernels::cast_utils::string_to_timestamp_nanos;
    use rstest::rstest;

    fn read(text: &str, unit: Unit, utc: bool) -> Result<i64, String> {
        moment(text.as_bytes(), unit, utc).map_err(|problem| problem.to_string())
    }

    #[test]
    fn every_day_follows_the_one_before() {
        let mut expected = date(b"0000-01-01").unwrap();
        let mut count = 0;
        for year in 0..=9999 {
            for month in 1..=12 {
                for day in 1..=31 {
                    let text = format!("{year:04}-{month:02}-{day:02}");
                    match date(text.as_bytes()) {
                        Ok(days) => {
                            assert_eq!(days, expected, "{text}");
                            expected += 1;
                            count += 1;
                        }
                        Err(problem) => assert_eq!(problem, Problem::NoSuchDate, "{text}"),
                    }
                }
            }
        }
        // 25 times 400 years, which always have the same number of days.
        assert_eq!(count, 25 * 146_097);
        assert_eq!(date(b"1970-01-01"), Ok(0));
        assert_eq!(date(b"2000-02-29"), Ok(11_016));
        assert_eq!(date(b"1900-02-29"), Err(Problem::NoSuchDate));
    }

    #[test]
    fn moments_agree_with_arrow() {
        let mut random = 1_u32;
        let mut below = |limit: u32| {
            random = random.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (random >> 8) % limit
        };
        for _ in 0..20_000 {
            let mut text = format!(
                "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}",
                1700 + below(500),
                1 + below(12),
                1 + below(28),
                below(24),
                below(60),
                below(60)
            );
            let places = below(10) as usize;
            if places > 0 {
                let digits = format!("{:09}", below(1_000_000) * 997);
                text.push('.');
                text.push_str(&digits[..places]);
            }
            match below(3) {
                0 => text.push('Z'),
                1 => text.push_str(&format!("+{:02}:{:02}", below(14), below(60))),
                _ => text.push_str(&format!("-{:02}:{:02}", below(14), below(60))),
            }
            let expected = string_to_timestamp_nanos(&text).unwrap();
            assert_eq!(read(&text, Unit::Nanosecond, true), Ok(expected), "{text}");
        }
    }

    #[rstest]
    #[case("1970-01-01T00:00:01Z", Unit::Second, 1)]
    #[case("1970-01-01T00:00:01.5Z", Unit::Millisecond, 1_500)]
    #[case("1970-01-01T00:00:01.000001Z", Unit::Microsecond, 1_000_001)]
    #[case("1970-01-01T02:00:00+02:00", Unit::Second, 0)]
    #[case("1969-12-31T23:59:59.999Z", Unit::Millisecond, -1)]
    #[case("1969-12-31T14:00:00-10:00", Unit::Second, 0)]
    #[case("1970-01-01T24:00:00Z", Unit::Second, 86_400)]
    // Zeros say nothing, however many there are.
    #[case("1970-01-01T00:00:01.5000000000000Z", Unit::Millisecond, 1_500)]
    #[case("1970-01-01T00:00:01.000Z", Unit::Second, 1)]
    #[case("0000-01-01T00:00:00Z", Unit::Microsecond, -62_167_219_200_000_000)]
    #[case("9999-12-31T23:59:59Z", Unit::Second, 253_402_300_799)]
    fn a_timestamp_is_read(#[case] text: &str, #[case] unit: Unit, #[case] expected: i64) {
        assert_eq!(read(text, unit, true), Ok(expected));
        if let Some(local) = text.strip_suffix('Z') {
            assert_eq!(read(local, unit, false), Ok(expected));
        }
    }

    #[rstest]
    #[case("2026-01-31", "expected a date and time such as 2026-01-31T08:00:00")]
    #[case("2026-01-31 08:00:00Z", "expected a date and time")]
    #[case("2026-01-31T08:00Z", "expected a date and time")]
    #[case("2026-01-31T8:00:00Z", "expected a date and time")]
    #[case("2026-01-31T08:00:00.Z", "expected a date and time")]
    #[case("2026-01-31T08:00:00z", "expected a date and time")]
    #[case("2026-01-31T08:00:00+0200", "expected a date and time")]
    #[case("2026-01-31T08:00:00Z ", "expected a date and time")]
    #[case("31-01-2026T08:00:00Z", "expected a date and time")]
    #[case("+026-01-31T08:00:00Z", "expected a date and time")]
    #[case("2026-02-29T08:00:00Z", "there is no such date")]
    #[case("2026-01-31T24:00:01Z", "there is no such time")]
    #[case("2026-01-31T24:00:00.1Z", "there is no such time")]
    #[case("2026-01-31T08:60:00Z", "there is no such time")]
    #[case("2026-06-30T23:59:60Z", "there is no such time")]
    #[case("2026-01-31T08:00:00+14:01", "there is no such time zone offset")]
    #[case("2026-01-31T08:00:00+02:60", "there is no such time zone offset")]
    #[case(
        "2026-01-31T08:00:00",
        "it has no time zone; use datetime(ms) if that is intended"
    )]
    #[case(
        "2026-01-31T08:00:00.1234567Z",
        "it has more digits than ms can hold; use timestamp(ns)"
    )]
    #[case(
        "2026-01-31T08:00:00.12345Z",
        "it has more digits than ms can hold; use timestamp(us)"
    )]
    #[case(
        "2026-01-31T08:00:00.1234567891Z",
        "it has more digits than ms can hold"
    )]
    fn anything_else_is_refused(#[case] text: &str, #[case] expected: &str) {
        let problem = read(text, Unit::Millisecond, true).unwrap_err();
        assert!(problem.starts_with(expected), "{problem}");
        // Nothing to suggest means no suggestion.
        assert_eq!(problem.contains("; use"), expected.contains("; use"));
    }

    #[test]
    fn the_other_refusals_name_the_type_to_use() {
        assert_eq!(
            read("2026-01-31T08:00:00Z", Unit::Second, false).unwrap_err(),
            "it has a time zone; use timestamp(s)"
        );
        assert_eq!(
            read("2263-01-01T00:00:00", Unit::Nanosecond, false).unwrap_err(),
            "it lies outside 1677 to 2262, which is all that ns can hold; use datetime(us)"
        );
        for more in ["T08:00:00", " 08:00", "Z", "+02:00"] {
            let text = format!("2026-01-31{more}");
            assert_eq!(date(text.as_bytes()), Err(Problem::MoreThanADate));
        }
        for bad in ["", "2026-1-31", "20260131", "2026/01/31", "2026-01-311"] {
            assert_eq!(date(bad.as_bytes()), Err(Problem::NotADate), "{bad}");
        }
    }
}
