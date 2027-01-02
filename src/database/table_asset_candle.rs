use chrono::NaiveDateTime;
use rust_decimal::Decimal;
use serde::Serialize;
use sqlx::MySqlPool;


/// Supported candle timeframes, in minutes
pub const TIMEFRAMES: [u16; 6] = [1, 3, 5, 15, 60, 1440];

/// Asset ids per set-based statement; keeps IN lists and the rows each statement touches bounded
const ASSET_CHUNK: usize = 500;

/// Candles per INSERT. 11 placeholders per row, so 1000 rows stays far below MySQL's 65,535 placeholder limit.
const INSERT_CHUNK: usize = 1000;

/// One row of VALUES for insert_batch, in the column order of its INSERT
const CANDLE_ROW: &str = "(?, ?, ?, ?, ?, ?, ?, FROM_UNIXTIME(?), FROM_UNIXTIME(?), ?, ?)";


#[derive(Debug, Clone)]
pub struct NewCandle
{
	pub asset_id: i32,
	pub open: Decimal,
	pub close: Decimal,
	pub high: Decimal,
	pub low: Decimal,
	pub volume: Decimal,
	pub unix_ms_start: i64,
	pub unix_ms_end: i64,
}


/**
* "?, ?, ?" with `count` placeholders, for an IN (...) list
*/
fn placeholders(count: usize) -> String
{
	vec!["?"; count].join(", ")
}


/**
* Upsert many candles in one statement (re-delivered candles overwrite instead of failing)
*/
pub async fn insert_batch(db: &MySqlPool, timeframe: u16, candles: &[NewCandle]) -> Result<u64, sqlx::Error>
{
	let mut affected: u64 = 0;

	for chunk in candles.chunks(INSERT_CHUNK)
	{
		let rows: String = vec![CANDLE_ROW; chunk.len()].join(", ");

		let sql: String = format!(
			r#"
				INSERT INTO asset_candle (
					asset_id,
					timeframe,
					open,
					close,
					high,
					low,
					volume,
					start,
					end,
					unix_ms_start,
					unix_ms_end
				)
				VALUES {rows}
				ON DUPLICATE KEY UPDATE
					open = VALUES(open),
					close = VALUES(close),
					high = VALUES(high),
					low = VALUES(low),
					volume = VALUES(volume),
					end = VALUES(end),
					unix_ms_end = VALUES(unix_ms_end)
			"#
		);

		let mut query = sqlx::query(&sql);

		for candle in chunk
		{
			query = query.bind(candle.asset_id).bind(timeframe).bind(candle.open).bind(candle.close).bind(
				candle.high
			).bind(
				candle.low
			).bind(
				candle.volume
			).bind(
				candle.unix_ms_start / 1000
			).bind(
				candle.unix_ms_end / 1000
			).bind(
				candle.unix_ms_start
			).bind(
				candle.unix_ms_end
			);
		}

		affected += query.execute(db).await?.rows_affected();
	}

	Ok(affected)
}

/**
* Asset ids that have candles in a timeframe (loose index scan on the (asset_id, timeframe, ...) key)
*/
pub async fn distinct_asset_ids(db: &MySqlPool, timeframe: u16) -> Result<Vec<i32>, sqlx::Error>
{
	let rows: Vec<(i32,)> = sqlx::query_as("SELECT DISTINCT asset_id FROM asset_candle WHERE timeframe = ?").bind(
		timeframe
	).fetch_all(
		db
	).await?;

	Ok(rows.into_iter().map(|(asset_id,)| asset_id).collect())
}

/**
* Build `target` candles for the window [start_ms, end_ms] from `source` candles, set-based, for the given assets.
*
* @dev A source candle belongs to the window when unix_ms_start >= start and unix_ms_end <= end. Minute candles end at
* exactly the window end (Massive "e" = s + 60000), so "<=" is required to include the last one.
* @returns rows affected
*/
pub async fn aggregate(
	db: &MySqlPool,
	asset_ids: &[i32],
	source: u16,
	target: u16,
	start_ms: i64,
	end_ms: i64,
) -> Result<u64, sqlx::Error>
{
	let mut affected: u64 = 0;

	for chunk in asset_ids.chunks(ASSET_CHUNK)
	{
		// open = first candle's open, close = last candle's close, high/low/volume over the whole window
		let sql: String = format!(
			r#"
				INSERT INTO asset_candle (
					asset_id,
					timeframe,
					open,
					close,
					high,
					low,
					volume,
					start,
					end,
					unix_ms_start,
					unix_ms_end
				)
				SELECT
					w.asset_id,
					?,
					w.open,
					w.close,
					w.high,
					w.low,
					w.volume,
					FROM_UNIXTIME(?),
					FROM_UNIXTIME(?),
					?,
					?
				FROM (
					SELECT DISTINCT
						asset_id,
						FIRST_VALUE(open) OVER (PARTITION BY asset_id ORDER BY unix_ms_start ASC) AS open,
						FIRST_VALUE(close) OVER (PARTITION BY asset_id ORDER BY unix_ms_start DESC) AS close,
						MAX(high) OVER (PARTITION BY asset_id) AS high,
						MIN(low) OVER (PARTITION BY asset_id) AS low,
						SUM(volume) OVER (PARTITION BY asset_id) AS volume
					FROM asset_candle
					WHERE timeframe = ?
					AND unix_ms_start >= ?
					AND unix_ms_end <= ?
					AND asset_id IN ({asset_ids})
				) w
				ON DUPLICATE KEY UPDATE
					open = VALUES(open),
					close = VALUES(close),
					high = VALUES(high),
					low = VALUES(low),
					volume = VALUES(volume)
			"#,
			asset_ids = placeholders(chunk.len()),
		);

		// The new candle's timeframe and window, then the WHERE's source timeframe and window, then the asset ids
		let mut query = sqlx::query(&sql).bind(target).bind(start_ms / 1000).bind(end_ms / 1000).bind(start_ms).bind(
			end_ms
		).bind(
			source
		).bind(
			start_ms
		).bind(
			end_ms
		);

		for asset_id in chunk
		{
			query = query.bind(*asset_id);
		}

		affected += query.execute(db).await?.rows_affected();
	}

	Ok(affected)
}

/**
* Keep only the newest `keep` candles per asset in a timeframe
* @returns rows deleted
*/
pub async fn prune(db: &MySqlPool, asset_ids: &[i32], timeframe: u16, keep: u32) -> Result<u64, sqlx::Error>
{
	let mut deleted: u64 = 0;

	for chunk in asset_ids.chunks(ASSET_CHUNK)
	{
		// cutoff = start of each asset's `keep`-th newest candle; everything older goes
		let sql: String = format!(
			r#"
				DELETE ac FROM asset_candle ac
				JOIN (
					SELECT asset_id, unix_ms_start AS cutoff
					FROM (
						SELECT
							asset_id,
							unix_ms_start,
							ROW_NUMBER() OVER (PARTITION BY asset_id ORDER BY unix_ms_start DESC) AS rn
						FROM asset_candle
						WHERE timeframe = ?
						AND asset_id IN ({asset_ids})
					) ranked
					WHERE rn = ?
				) c ON ac.asset_id = c.asset_id
				WHERE ac.timeframe = ?
				AND ac.unix_ms_start < c.cutoff
			"#,
			asset_ids = placeholders(chunk.len()),
		);

		let mut query = sqlx::query(&sql).bind(timeframe);

		for asset_id in chunk
		{
			query = query.bind(*asset_id);
		}

		query = query.bind(keep).bind(timeframe);

		deleted += query.execute(db).await?.rows_affected();
	}

	Ok(deleted)
}


/**
* A stored candle, as the candle API returns it
*/
#[derive(Debug, sqlx::FromRow, Serialize)]
pub struct Candle
{
	pub open: Decimal,
	pub close: Decimal,
	pub high: Decimal,
	pub low: Decimal,
	#[serde(serialize_with = "crate::util::ser_volume")]
	pub volume: Decimal,
	#[serde(serialize_with = "crate::util::ser_utc")]
	pub start: NaiveDateTime,
	#[serde(serialize_with = "crate::util::ser_utc")]
	pub end: NaiveDateTime,
	pub unix_ms_start: i64,
	pub unix_ms_end: i64,
}


/**
* An asset's latest 1m close, and the close it is compared against for each timeframe
*/
#[derive(Debug, sqlx::FromRow)]
pub struct PriceRow
{
	pub asset_id: i32,
	pub price: Decimal,
	pub at: NaiveDateTime,
	pub close_1: Option<Decimal>,
	pub close_3: Option<Decimal>,
	pub close_5: Option<Decimal>,
	pub close_15: Option<Decimal>,
	pub close_60: Option<Decimal>,
	pub close_1440: Option<Decimal>,
}


/**
* The latest price of each asset with the closes to compare it against. Assets without 1m candles are left out.
*
* @dev close_N is the last 1m close at least N minutes before the latest one. close_1440 is the last daily close from a
* day that ended before the latest candle, so across a weekend it is still the previous trading day.
*/
pub async fn select_prices(db: &MySqlPool, asset_ids: &[i32]) -> Result<Vec<PriceRow>, sqlx::Error>
{
	if asset_ids.is_empty()
	{
		return Ok(Vec::new());
	}

	let sql: String = format!(
		r#"
			SELECT
				latest.asset_id,
				latest.close AS price,
				latest.end AS at,
				(
					SELECT c.close FROM asset_candle c
					WHERE c.asset_id = latest.asset_id AND c.timeframe = 1 AND c.unix_ms_start <= latest.unix_ms_start - 60000
					ORDER BY c.unix_ms_start DESC LIMIT 1
				) AS close_1,
				(
					SELECT c.close FROM asset_candle c
					WHERE c.asset_id = latest.asset_id AND c.timeframe = 1 AND c.unix_ms_start <= latest.unix_ms_start - 180000
					ORDER BY c.unix_ms_start DESC LIMIT 1
				) AS close_3,
				(
					SELECT c.close FROM asset_candle c
					WHERE c.asset_id = latest.asset_id AND c.timeframe = 1 AND c.unix_ms_start <= latest.unix_ms_start - 300000
					ORDER BY c.unix_ms_start DESC LIMIT 1
				) AS close_5,
				(
					SELECT c.close FROM asset_candle c
					WHERE c.asset_id = latest.asset_id AND c.timeframe = 1 AND c.unix_ms_start <= latest.unix_ms_start - 900000
					ORDER BY c.unix_ms_start DESC LIMIT 1
				) AS close_15,
				(
					SELECT c.close FROM asset_candle c
					WHERE c.asset_id = latest.asset_id AND c.timeframe = 1 AND c.unix_ms_start <= latest.unix_ms_start - 3600000
					ORDER BY c.unix_ms_start DESC LIMIT 1
				) AS close_60,
				(
					SELECT c.close FROM asset_candle c
					WHERE c.asset_id = latest.asset_id AND c.timeframe = 1440 AND c.unix_ms_end <= latest.unix_ms_start
					ORDER BY c.unix_ms_start DESC LIMIT 1
				) AS close_1440
			FROM asset_candle latest
			WHERE latest.timeframe = 1
			AND latest.asset_id IN ({asset_ids})
			AND latest.unix_ms_start = (
				SELECT MAX(c.unix_ms_start) FROM asset_candle c WHERE c.asset_id = latest.asset_id AND c.timeframe = 1
			)
		"#,
		asset_ids = placeholders(asset_ids.len()),
	);

	let mut query = sqlx::query_as::<_, PriceRow>(&sql);

	for asset_id in asset_ids
	{
		query = query.bind(*asset_id);
	}

	query.fetch_all(db).await
}


/**
* Most recent `limit` candles, oldest first (chart order)
*/
pub async fn select_recent(
	db: &MySqlPool,
	asset_id: i32,
	timeframe: u16,
	limit: u32,
) -> Result<Vec<Candle>, sqlx::Error>
{
	sqlx::query_as::<_, Candle>(
		r#"
			SELECT * FROM (
				SELECT open, close, high, low, volume, start, end, unix_ms_start, unix_ms_end
				FROM asset_candle
				WHERE asset_id = ? AND timeframe = ?
				ORDER BY unix_ms_start DESC
				LIMIT ?
			) recent
			ORDER BY unix_ms_start ASC
		"#
	).bind(
		asset_id
	).bind(
		timeframe
	).bind(
		limit
	).fetch_all(
		db
	).await
}
