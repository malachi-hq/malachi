//! Numbers, sizes and times as every interface of Malachi writes them, in every locale, so that a figure reads the
//! same on a screen, in a screenshot and in a log.

use jiff::Timestamp;
use jiff::civil::DateTime;
use jiff::tz::{TimeZone, TimeZoneDatabase};

use crate::api::Total;
use crate::wire::Int;

/// `8,433`.
#[must_use]
pub fn int(value: Int) -> String {
    let digits = value.unsigned_abs().to_string();
    let mut grouped = String::with_capacity(digits.len() + digits.len() / 3 + 1);
    if value < 0 {
        grouped.push('-');
    }
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            grouped.push(',');
        }
        grouped.push(digit);
    }
    grouped
}

/// `10,000+` when there may be more than was counted.
#[must_use]
pub fn total(total: &Total) -> String {
    let more = if total.is_lower_bound() { "+" } else { "" };
    format!("{}{more}", int(total.count))
}

impl Total {
    /// Whether some source did not answer, so there may be more.
    #[must_use]
    pub fn is_lower_bound(&self) -> bool {
        // a relation this client does not know is no promise either
        self.relation != crate::api::TotalRelation::Eq
    }
}

/// `4.21`, `12.5`, `1,240`: three significant digits at most, and no more than say something.
#[must_use]
pub fn short(value: f64) -> String {
    let whole_digits = if value.abs() < 1.0 { 0.0 } else { value.abs().log10().floor() + 1.0 };
    if whole_digits >= 3.0 {
        let unit = 10_f64.powf(whole_digits - 3.0);
        return int(whole((value / unit).round() * unit));
    }
    // below one, the zeros after the point are not significant
    let leading = if value == 0.0 || value.abs() >= 1.0 { 0.0 } else { -value.abs().log10().floor() - 1.0 };
    let decimals = usize::try_from(whole(3.0 - whole_digits + leading)).unwrap_or(0);
    let text = format!("{value:.decimals$}");
    let text = if text.contains('.') { text.trim_end_matches('0').trim_end_matches('.') } else { &text };
    // what rounds to nothing has no sign
    if text == "-0" { "0".to_owned() } else { text.to_owned() }
}

#[allow(clippy::cast_possible_truncation, reason = "the cast saturates, and a float this long is no figure")]
fn whole(value: f64) -> Int {
    value.round() as Int
}

/// A number the node counts in, as a float.
#[allow(clippy::cast_precision_loss, reason = "three digits of it are shown")]
#[must_use]
pub fn float(value: Int) -> f64 {
    value as f64
}

/// `75.1 GB`, in powers of a thousand.
#[must_use]
pub fn bytes(value: Int) -> String {
    let mut amount = float(value);
    let mut units = ["B", "KB", "MB", "GB", "TB", "PB", "EB"].into_iter();
    let mut unit = units.next().unwrap_or_default();
    while amount >= 999.5 {
        let Some(larger) = units.next() else { break };
        amount /= 1000.0;
        unit = larger;
    }
    format!("{} {unit}", if unit == "B" { int(value) } else { short(amount) })
}

/// `4.21 ms`, `1.4 s`, `3 min`, `2 h`, `5 d`: one unit, the largest that says something.
#[must_use]
pub fn duration(ms: f64) -> String {
    let whole_units = |length: f64| int(whole((ms / length).floor()));
    match ms {
        _ if ms < 1000.0 => format!("{} ms", short(ms)),
        _ if ms < 60_000.0 => format!("{} s", short(ms / 1000.0)),
        _ if ms < 3_600_000.0 => format!("{} min", whole_units(60_000.0)),
        _ if ms < 86_400_000.0 => format!("{} h", whole_units(3_600_000.0)),
        _ => format!("{} d", whole_units(86_400_000.0)),
    }
}

/// Where the times shown are: universal time, unless the operator names another place. What the machine is set to says
/// nothing about who reads it, and is never asked.
#[derive(Clone, Debug, PartialEq)]
pub struct Zone(TimeZone);

impl Default for Zone {
    fn default() -> Self {
        Self(TimeZone::UTC)
    }
}

impl Zone {
    /// The zone called `name`, as in `America/Sao_Paulo`. The names and their rules come with the program, so they are
    /// the same on every host.
    #[must_use]
    pub fn named(name: &str) -> Option<Self> {
        if name.eq_ignore_ascii_case("utc") {
            return Some(Self::default());
        }
        TimeZoneDatabase::bundled().get(name).ok().map(Self)
    }

    /// Its name.
    #[must_use]
    pub fn name(&self) -> &str {
        self.0.iana_name().unwrap_or("UTC")
    }
}

/// An RFC 3339 time to the second. What is not a time is left as it is.
#[must_use]
pub fn time(written: &str, zone: &Zone) -> String {
    written.parse::<Timestamp>().map_or_else(|_| written.to_owned(), |at| at_second(at, &zone.0))
}

/// The same, from the milliseconds since 1970 a producer wrote; nothing when no calendar reaches that far.
#[must_use]
pub fn time_ms(ms: Int, zone: &Zone) -> Option<String> {
    let at = Timestamp::from_millisecond(i64::try_from(ms).ok()?).ok()?;
    Some(at_second(at, &zone.0))
}

/// A moment as a person writes one, `2026-12-28 12:00` or with the seconds, as RFC 3339. One with an offset of its own
/// keeps it. Nothing when it is not a moment.
#[must_use]
pub fn moment(written: &str, zone: &Zone) -> Option<String> {
    let written = written.trim();
    let at = written.parse::<Timestamp>().ok().or_else(|| {
        let local: DateTime = written.parse().ok()?;
        zone.0.to_timestamp(local).ok()
    })?;
    Some(at_second(at, &TimeZone::UTC))
}

fn at_second(at: Timestamp, zone: &TimeZone) -> String {
    if *zone == TimeZone::UTC {
        return at.strftime("%Y-%m-%dT%H:%M:%SZ").to_string();
    }
    at.to_zoned_datetime(zone.clone()).strftime("%Y-%m-%dT%H:%M:%S%:z").to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::TotalRelation;

    #[test]
    fn whole_numbers_are_grouped() {
        for (value, shown) in [(0, "0"), (999, "999"), (1000, "1,000"), (-1_234_567, "-1,234,567")] {
            assert_eq!(int(value), shown);
        }
        assert_eq!(int(i128::from(u64::MAX)), "18,446,744,073,709,551,615");
        assert_eq!(total(&Total { count: 10_000, relation: TotalRelation::Gte }), "10,000+");
        assert_eq!(total(&Total { count: 1, relation: TotalRelation::Eq }), "1");
    }

    #[test]
    fn three_digits_are_enough() {
        for (value, shown) in [
            (0.0, "0"),
            (4.2149, "4.21"),
            (12.55, "12.6"),
            (1.0, "1"),
            (100.0, "100"),
            (999.4, "999"),
            (1240.0, "1,240"),
            (12_480.0, "12,500"),
            (0.012_34, "0.0123"),
            (0.5, "0.5"),
            (-0.000, "0"),
            (-2.5, "-2.5"),
        ] {
            assert_eq!(short(value), shown, "{value}");
        }
    }

    #[test]
    fn sizes_and_lengths_of_time_take_the_unit_that_says_most() {
        for (value, shown) in [
            (0, "0 B"),
            (999, "999 B"),
            (1000, "1 KB"),
            (999_499, "999 KB"),
            (999_500, "1 MB"),
            (75_100_000_000, "75.1 GB"),
            (2_000_000_000_000_000_000_000, "2,000 EB"),
        ] {
            assert_eq!(bytes(value), shown);
        }
        for (value, shown) in
            [(4.21, "4.21 ms"), (1400.0, "1.4 s"), (180_000.0, "3 min"), (7_199_999.0, "1 h"), (432_000_000.0, "5 d")]
        {
            assert_eq!(duration(value), shown);
        }
    }

    #[test]
    fn times_are_to_the_second_where_the_reader_wants_them() {
        let (utc, sao_paulo) = (Zone::default(), Zone::named("America/Sao_Paulo").unwrap());
        assert_eq!(time("2026-12-28T12:00:00.123Z", &utc), "2026-12-28T12:00:00Z");
        assert_eq!(time("yesterday", &utc), "yesterday");
        assert_eq!(time("2026-12-28T01:00:00Z", &sao_paulo), "2026-12-27T22:00:00-03:00");
        assert_eq!(time_ms(1_798_459_200_000, &utc).as_deref(), Some("2026-12-28T12:00:00Z"));
        assert_eq!(time_ms(i128::from(u64::MAX), &utc), None);
    }

    #[test]
    fn a_zone_is_one_of_the_database_and_never_the_machine_s() {
        assert_eq!(Zone::named("utc"), Some(Zone::default()));
        assert_eq!(Zone::default().name(), "UTC");
        assert_eq!(Zone::named("America/Sao_Paulo").unwrap().name(), "America/Sao_Paulo");
        // an hour ahead in the summer, by the rules of the place and not by one offset
        let new_york = Zone::named("America/New_York").unwrap();
        assert_eq!(time("2026-07-01T12:00:00Z", &new_york), "2026-07-01T08:00:00-04:00");
        assert_eq!(time("2026-12-28T12:00:00Z", &new_york), "2026-12-28T07:00:00-05:00");
        for wrong in ["", "local", "Sao_Paulo", "-03", "/etc/localtime", "../UTC"] {
            assert_eq!(Zone::named(wrong), None, "{wrong}");
        }
    }

    #[test]
    fn a_moment_is_read_as_a_person_writes_it() {
        for (written, read) in [
            (" 2026-12-28 12:00:01 ", Some("2026-12-28T12:00:01Z")),
            ("2026-12-28T12:00", Some("2026-12-28T12:00:00Z")),
            ("2026-12-28", Some("2026-12-28T00:00:00Z")),
            ("2026-12-28T12:00:00-03:00", Some("2026-12-28T15:00:00Z")),
            ("2026-13-28 12:00", None),
            ("yesterday", None),
            ("", None),
        ] {
            assert_eq!(moment(written, &Zone::default()).as_deref(), read, "{written}");
        }
        let sao_paulo = Zone::named("America/Sao_Paulo").unwrap();
        assert_eq!(moment("2026-12-28 12:00", &sao_paulo).as_deref(), Some("2026-12-28T15:00:00Z"));
        assert_eq!(moment("2026-12-28T12:00:00Z", &sao_paulo).as_deref(), Some("2026-12-28T12:00:00Z"));
    }
}
