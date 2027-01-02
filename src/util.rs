use chrono::{ NaiveDateTime, SecondsFormat };
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::Serializer;


/**
* The pool sets the session time zone to UTC, so DATETIME values are UTC. Serialize them as RFC 3339 with "Z", the same
* as server.
*/
pub fn ser_utc<S: Serializer>(value: &NaiveDateTime, serializer: S) -> Result<S::Ok, S::Error>
{
	serializer.serialize_str(&value.and_utc().to_rfc3339_opts(SecondsFormat::Secs, true))
}

/**
* Whole volumes (every stock) stay JSON integers; fractions of a coin are decimals
*/
pub fn ser_volume<S: Serializer>(value: &Decimal, serializer: S) -> Result<S::Ok, S::Error>
{
	match value.to_i64().filter(|whole| Decimal::from(*whole) == *value)
	{
		Some(whole) => serializer.serialize_i64(whole),
		None => serializer.serialize_f64(value.to_f64().unwrap_or_default()),
	}
}

/**
* Normalize a ticker to the SEC format stored in security_exchange_ticker: uppercase, share-class separator "-"
* (Massive sends "BRK.B", SEC stores "BRK-B"). Only A-Z, 0-9 and "-" are kept, max 10 characters.
*/
pub fn normalize_ticker(input: &str) -> String
{
	input.trim().to_uppercase().chars().map(|c| if c == '.' || c == '/' { '-' } else { c }).filter(
		|c| c.is_ascii_alphanumeric() || *c == '-'
	).take(10).collect()
}


#[cfg(test)]
mod tests
{
	use super::*;


	#[test]
	fn volumes()
	{
		let json = |value: &str| -> String
		{
			let mut out: Vec<u8> = Vec::new();

			ser_volume(&value.parse().unwrap(), &mut serde_json::Serializer::new(&mut out)).unwrap();

			String::from_utf8(out).unwrap()
		};

		assert_eq!(json("1000.00000000"), "1000");
		assert_eq!(json("0.35000000"), "0.35");
	}

	#[test]
	fn tickers()
	{
		assert_eq!(normalize_ticker("brk.b"), "BRK-B");
		assert_eq!(normalize_ticker(" AAPL "), "AAPL");
		assert_eq!(normalize_ticker("A%B_C"), "ABC");
		assert_eq!(normalize_ticker("ABCDEFGHIJKLMNOP"), "ABCDEFGHIJ");
	}
}
