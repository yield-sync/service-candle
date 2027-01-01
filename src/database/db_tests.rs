/*
* Database-backed tests. They need a yield_sync_v1 database set up by service-asset, service-security and this service,
* loaded with tests/seed.sql:
*
*	TEST_DATABASE_URL=mysql://root:password@127.0.0.1:3306/yield_sync_v1 cargo test -- --ignored --test-threads=1
*
* They modify data, so reload the seed before each run.
*/
use std::str::FromStr;

use rust_decimal::Decimal;
use sqlx::mysql::{ MySqlConnectOptions, MySqlPoolOptions };
use sqlx::MySqlPool;

use crate::database_schema;
use crate::database::table_asset_candle::{ self, NewCandle };
use crate::database::table_security_exchange_ticker;


async fn pool() -> MySqlPool
{
	let url: String = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is required for ignored tests");

	let options = MySqlConnectOptions::from_str(&url).unwrap().timezone(Some("+00:00".to_string()));

	let db: MySqlPool = MySqlPoolOptions::new().max_connections(2).connect_with(options).await.unwrap();

	database_schema::prepare(&db).await.unwrap();

	db
}

fn d(value: &str) -> Decimal
{
	Decimal::from_str(value).unwrap()
}

fn minute(asset_id: i32, start_ms: i64, open: &str, close: &str, high: &str, low: &str, volume: i64) -> NewCandle
{
	NewCandle
	{
		asset_id,
		open: d(open),
		close: d(close),
		high: d(high),
		low: d(low),
		volume: Decimal::from(volume),
		unix_ms_start: start_ms,
		unix_ms_end: start_ms + 60_000,
	}
}


#[tokio::test]
#[ignore]
async fn prepare_drops_the_retired_candle_views()
{
	let db: MySqlPool = pool().await;

	sqlx::query("CREATE OR REPLACE VIEW v_candle_1m AS SELECT 1 AS id").execute(&db).await.unwrap();

	database_schema::prepare(&db).await.unwrap();

	let (count,): (i64,) = sqlx::query_as(
		r#"
			SELECT COUNT(*)
			FROM information_schema.views
			WHERE table_schema = DATABASE() AND table_name LIKE 'v\_candle\_%'
		"#
	).fetch_one(
		&db
	).await.unwrap();

	assert_eq!(count, 0);
}

#[tokio::test]
#[ignore]
async fn candles_aggregate_upsert_and_prune()
{
	let db: MySqlPool = pool().await;

	// Seed has three AAPL minute candles 16:00-16:03 UTC; add BRK (asset 2) and re-deliver one AAPL candle
	let base: i64 = 1_764_000_000_000;
	let batch = vec![
		minute(2, base, "700000", "700010", "700020", "699990", 5),
		minute(2, base + 60_000, "700010", "700005", "700030", "700000", 7),
		minute(1, base + 120_000, "202.0", "200.5", "202.1", "200.2", 900),
	];

	table_asset_candle::insert_batch(&db, 1, &batch).await.unwrap();

	let aapl_1m = table_asset_candle::select_recent(&db, 1, 1, 100).await.unwrap();

	assert_eq!(aapl_1m.len(), 3, "re-delivered candle must upsert, not duplicate");

	// 3m window 16:00-16:03 for both assets in one statement
	let ids: Vec<i32> = table_asset_candle::distinct_asset_ids(&db, 1).await.unwrap();

	table_asset_candle::aggregate(&db, &ids, 1, 3, base, base + 180_000).await.unwrap();

	let aapl_3m = table_asset_candle::select_recent(&db, 1, 3, 10).await.unwrap();

	assert_eq!(aapl_3m.len(), 1);
	assert_eq!(aapl_3m[0].open, d("200.1"));
	assert_eq!(aapl_3m[0].close, d("200.5"), "last minute (unix_ms_end == window end) must be included");
	assert_eq!(aapl_3m[0].high, d("202.4"));
	assert_eq!(aapl_3m[0].low, d("199.9"));
	assert_eq!(aapl_3m[0].volume, d("3400"));
	assert_eq!(aapl_3m[0].unix_ms_end, base + 180_000);

	let brk_3m = table_asset_candle::select_recent(&db, 2, 3, 10).await.unwrap();

	assert_eq!((brk_3m[0].open, brk_3m[0].close, brk_3m[0].volume), (d("700000"), d("700005"), d("12")));

	// Re-running the same window is idempotent
	table_asset_candle::aggregate(&db, &ids, 1, 3, base, base + 180_000).await.unwrap();

	assert_eq!(table_asset_candle::select_recent(&db, 1, 3, 10).await.unwrap().len(), 1);

	// Prune keeps the newest N per asset and leaves other timeframes alone
	let deleted: u64 = table_asset_candle::prune(&db, &ids, 1, 2).await.unwrap();

	assert_eq!(deleted, 1);

	let kept: Vec<i64> = table_asset_candle::select_recent(&db, 1, 1, 100).await.unwrap().iter().map(
		|c| c.unix_ms_start
	).collect();

	assert_eq!(kept, vec![base + 60_000, base + 120_000]);
	assert_eq!(table_asset_candle::select_recent(&db, 2, 1, 100).await.unwrap().len(), 2, "asset with exactly N kept");
	assert_eq!(table_asset_candle::select_recent(&db, 1, 3, 10).await.unwrap().len(), 1);
}

#[tokio::test]
#[ignore]
async fn tickers_come_with_their_cik()
{
	let db: MySqlPool = pool().await;

	let rows = table_security_exchange_ticker::ticker_ciks(&db).await.unwrap();

	let pairs: Vec<(String, String)> = rows.into_iter().map(|r| (r.ticker, r.security_cik)).collect();

	assert_eq!(
		pairs,
		vec![
			("AAPL".to_string(), "320193".to_string()),
			("BRK-A".to_string(), "1067983".to_string()),
			("BRK-B".to_string(), "1067983".to_string()),
		],
		"tickerless securities have no rows",
	);
}

#[tokio::test]
#[ignore]
async fn fractions_of_a_coin_and_tiny_prices_survive()
{
	let db: MySqlPool = pool().await;

	let base: i64 = 1_800_000_000_000;

	let mut first: NewCandle = minute(
		3,
		base,
		"0.000012345678",
		"0.000012345678",
		"0.000012345678",
		"0.000012345678",
		0,
	);
	let mut second: NewCandle = minute(
		3,
		base + 60_000,
		"0.000012345679",
		"0.000012345679",
		"0.000012345679",
		"0.000012345679",
		0,
	);

	first.volume = d("0.35");
	second.volume = d("0.00000001");

	table_asset_candle::insert_batch(&db, 1, &[first, second]).await.unwrap();
	table_asset_candle::aggregate(&db, &[3], 1, 3, base, base + 180_000).await.unwrap();

	let candle = table_asset_candle::select_recent(&db, 3, 3, 1).await.unwrap().remove(0);

	sqlx::query("DELETE FROM asset_candle WHERE asset_id = 3").execute(&db).await.unwrap();

	assert_eq!(candle.volume, d("0.35000001"));
	assert_eq!((candle.open, candle.close), (d("0.000012345678"), d("0.000012345679")));
}
