use std::collections::HashMap;
use std::time::Duration as StdDuration;

use chrono::{ DateTime, Duration, TimeZone, Utc };
use chrono_tz::America::New_York;
use futures_util::{ SinkExt, StreamExt };
use rust_decimal::Decimal;
use serde_json::{ json, Value };
use tokio::task::JoinHandle;
use tokio::time::{ sleep, Instant };
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

use crate::database::table_asset_candle::{ self, NewCandle, TIMEFRAMES };
use crate::database::table_security_exchange_ticker;
use crate::service_asset;
use crate::state::AppState;
use crate::util::normalize_ticker;
use crate::{ log_debug, log_error, log_info, log_warn };


/// Delayed feed lag
const DELAY: StdDuration = StdDuration::from_secs(15 * 60);

/// Derivatives are built this many seconds past each minute so the last minute candle has arrived
const SETTLE_SECONDS: u32 = 20;

const PRUNE_INTERVAL: StdDuration = StdDuration::from_secs(30 * 60);

const TICKER_MAP_RELOAD: StdDuration = StdDuration::from_secs(10 * 60);

const RECONNECT_BASE: StdDuration = StdDuration::from_secs(2);

const RECONNECT_MAX: StdDuration = StdDuration::from_secs(5 * 60);


/// Source timeframe each derivative is built from, in build order
const DERIVATIVES: [(u16, u16); 5] = [(3, 1), (5, 1), (15, 5), (60, 15), (1440, 60)];


/**
* Start the stock minute-candle websocket. Without a Massive key it doesn't start.
*
* @dev Each task loops forever, so a finished handle means it panicked.
*/
pub fn spawn(state: &AppState) -> Vec<JoinHandle<()>>
{
	let key: String = match &state.config.api_massive_key
	{
		Some(key) => key.clone(),
		None =>
		{
			log_warn!("[CandleGenerator] No API__MASSIVE__KEY: no new candles, only serving stored ones");

			return Vec::new();
		}
	};

	let feed: &str = if state.config.candle_generator_realtime { "real-time" } else { "delayed" };

	log_info!("🟢 [CandleGenerator] Running ({} feed)", feed);

	vec![tokio::spawn(run_websocket(state.clone(), key))]
}

/**
* Start the derivative builder and the pruner, which work on the minute candles of every source
*/
pub fn spawn_maintenance(state: &AppState) -> Vec<JoinHandle<()>>
{
	vec![tokio::spawn(run_derivatives(state.clone())), tokio::spawn(run_pruner(state.clone()))]
}


// ---------- minute candles (websocket) ----------

/**
* Ticker -> asset_id, reloaded periodically: tickers and their CIKs come from security_exchange_ticker, asset ids from
* service-asset.
*
* @dev This is the gate for storing candles: only securities already in the dataset (added by service-security) are
* stored. Tickers not in the map are dropped; nothing is created for them.
*/
struct TickerMap
{
	map: HashMap<String, i32>,
	loaded_at: Option<Instant>,
}


impl TickerMap
{
	async fn resolve(&mut self, state: &AppState, ticker: &str) -> Option<i32>
	{
		let stale: bool = self.loaded_at.map(|t| t.elapsed() >= TICKER_MAP_RELOAD).unwrap_or(true);

		if stale
		{
			let tickers = table_security_exchange_ticker::ticker_ciks(&state.db).await.map_err(|e| e.to_string());
			let asset_ids = service_asset::security_asset_ids(&state.config).await;

			match (tickers, asset_ids)
			{
				(Ok(tickers), Ok(asset_ids)) =>
				{
					let mut map: HashMap<String, i32> = HashMap::with_capacity(tickers.len());

					for row in tickers
					{
						// A CIK service-asset doesn't know yet has no asset: skip it until the next reload
						if let Some(asset_id) = asset_ids.get(&row.security_cik)
						{
							// Same ticker on two exchanges: keep the first
							map.entry(normalize_ticker(&row.ticker)).or_insert(*asset_id);
						}
					}

					log_debug!("[CandleGenerator] Loaded {} tickers", map.len());

					self.map = map;
				}
				(Err(error), _) | (_, Err(error)) => log_error!("[CandleGenerator] Failed to load tickers: {}", error),
			}

			// Even on failure, wait for the next reload window instead of retrying per message
			self.loaded_at = Some(Instant::now());
		}

		self.map.get(&normalize_ticker(ticker)).copied()
	}
}


fn decimal(value: &Value) -> Option<Decimal>
{
	value.as_f64().filter(|f| f.is_finite()).and_then(Decimal::from_f64_retain).map(|d| d.round_dp(12))
}

/**
* Parse one websocket frame into minute candles for known tickers
*/
async fn parse_frame(state: &AppState, tickers: &mut TickerMap, events: &[Value]) -> Vec<NewCandle>
{
	let mut candles: Vec<NewCandle> = Vec::new();

	for event in events
	{
		if event.get("ev").and_then(Value::as_str) != Some("AM")
		{
			continue;
		}

		let symbol: &str = match event.get("sym").and_then(Value::as_str)
		{
			Some(symbol) => symbol,
			None => continue,
		};

		if state.config.is_black_listed(symbol)
		{
			continue;
		}

		let asset_id: i32 = match tickers.resolve(state, symbol).await
		{
			Some(asset_id) => asset_id,
			None => continue,
		};

		let candle: Option<NewCandle> = (
			||
			{
				Some(
					NewCandle
					{
						asset_id,
						open: decimal(event.get("o")?)?,
						close: decimal(event.get("c")?)?,
						high: decimal(event.get("h")?)?,
						low: decimal(event.get("l")?)?,
						volume: Decimal::from(event.get("v")?.as_f64()?.round() as i64),
						unix_ms_start: event.get("s")?.as_i64()?,
						unix_ms_end: event.get("e")?.as_i64()?,
					}
				)
			}
		)();

		if let Some(candle) = candle
		{
			candles.push(candle);
		}
	}

	candles
}

async fn connect_once(state: &AppState, key: &str, tickers: &mut TickerMap) -> Result<(), String>
{
	let host: &str = if state.config.candle_generator_realtime
	{
		"wss://socket.massive.com"
	}
	else
	{
		"wss://delayed.massive.com"
	};

	log_info!("⏳ [CandleGenerator] Connecting to {}/stocks..", host);

	let (mut socket, _) = connect_async(format!("{}/stocks", host)).await.map_err(|e| e.to_string())?;

	let auth: String = json!({ "action": "auth", "params": key }).to_string();

	socket.send(Message::Text(auth)).await.map_err(|e| e.to_string())?;

	let mut subscribed: bool = false;

	while let Some(message) = socket.next().await
	{
		let text: String = match message.map_err(|e| e.to_string())?
		{
			Message::Text(text) => text,
			Message::Ping(payload) =>
			{
				socket.send(Message::Pong(payload)).await.map_err(|e| e.to_string())?;

				continue;
			}
			Message::Close(frame) => return Err(format!("closed by server: {:?}", frame)),
			_ => continue,
		};

		let events: Vec<Value> = match serde_json::from_str::<Value>(&text)
		{
			Ok(Value::Array(events)) => events,
			Ok(other) => vec![other],
			Err(error) =>
			{
				log_warn!("[CandleGenerator] Unparseable message: {}", error);

				continue;
			}
		};

		for event in &events
		{
			if event.get("ev").and_then(Value::as_str) == Some("status")
			{
				match event.get("status").and_then(Value::as_str)
				{
					Some("auth_success") =>
					{
						log_info!("✅ [CandleGenerator] Authenticated; subscribing to AM.*");

						socket.send(
							Message::Text(json!({ "action": "subscribe", "params": "AM.*" }).to_string())
						).await.map_err(
							|e| e.to_string()
						)?;
					}
					Some("auth_failed") => return Err(format!("authentication failed: {}", event)),
					_ => log_debug!("[CandleGenerator] Status: {}", event),
				}
			}
		}

		let candles: Vec<NewCandle> = parse_frame(state, tickers, &events).await;

		if candles.is_empty()
		{
			continue;
		}

		if !subscribed
		{
			subscribed = true;

			log_info!("✅ [CandleGenerator] Receiving minute candles");
		}

		if let Err(error) = table_asset_candle::insert_batch(&state.db, 1, &candles).await
		{
			log_error!("[CandleGenerator] Failed to store {} minute candles: {}", candles.len(), error);
		}
	}

	Err("stream ended".to_string())
}

async fn run_websocket(state: AppState, key: String)
{
	let mut tickers = TickerMap { map: HashMap::new(), loaded_at: None };
	let mut attempt: u32 = 0;

	loop
	{
		let started: Instant = Instant::now();

		if let Err(error) = connect_once(&state, &key, &mut tickers).await
		{
			log_error!("🔴 [CandleGenerator] Websocket: {}", error);
		}

		// A connection that stayed up for a while resets the backoff
		attempt = if started.elapsed() > StdDuration::from_secs(60) { 1 } else { attempt.saturating_add(1) };

		let delay: StdDuration = RECONNECT_BASE.saturating_mul(2u32.saturating_pow(attempt.min(16))).min(RECONNECT_MAX);

		log_info!("⏳ [CandleGenerator] Reconnecting in {:.1}s (attempt {})", delay.as_secs_f64(), attempt);

		sleep(delay).await;
	}
}


// ---------- derivative candles ----------

/**
* The most recent closed window [start, end] (unix ms) of a timeframe at `now`.
*
* Minute timeframes are aligned to the epoch (New York offsets are whole hours, so this matches NY clock
* boundaries). The daily window runs from New York midnight to the next New York midnight (23-25 h around DST).
*/
pub fn closed_window(timeframe: u16, now: DateTime<Utc>) -> (i64, i64)
{
	if timeframe == 1440
	{
		let today = now.with_timezone(&New_York).date_naive();

		let midnight = |date: chrono::NaiveDate| -> i64
		{
			New_York.from_local_datetime(&date.and_hms_opt(0, 0, 0).unwrap()).earliest().map(
				|d| d.timestamp_millis()
			).unwrap_or(
				0
			)
		};

		let end: i64 = midnight(today);
		let start: i64 = midnight(today - Duration::days(1));

		return (start, end);
	}

	let length: i64 = i64::from(timeframe) * 60_000;
	let end: i64 = now.timestamp_millis().div_euclid(length) * length;

	(end - length, end)
}

async fn run_derivatives(state: AppState)
{
	let stock_delay: Duration = if state.config.candle_generator_realtime
	{
		Duration::zero()
	}
	else
	{
		Duration::from_std(DELAY).unwrap_or_default()
	};

	// Keyed by (timeframe, is crypto): the two are built for different windows
	let mut last_built: HashMap<(u16, bool), i64> = HashMap::new();

	loop
	{
		// Sleep until SETTLE_SECONDS past the next minute
		let now: DateTime<Utc> = Utc::now();
		let seconds_into_minute: u32 = now.timestamp().rem_euclid(60) as u32;
		let wait: u32 = if seconds_into_minute < SETTLE_SECONDS
		{
			SETTLE_SECONDS - seconds_into_minute
		}
		else
		{
			60 - seconds_into_minute + SETTLE_SECONDS
		};

		sleep(StdDuration::from_secs(u64::from(wait))).await;

		let asset_ids: Vec<i32> = match table_asset_candle::distinct_asset_ids(&state.db, 1).await
		{
			Ok(ids) => ids,
			Err(error) =>
			{
				log_error!("[CandleGenerator] Failed to list assets: {}", error);

				continue;
			}
		};

		let (crypto, stocks): (Vec<i32>, Vec<i32>) =
		{
			let crypto_asset_ids = state.crypto_asset_ids.read().unwrap();

			asset_ids.into_iter().partition(|id| crypto_asset_ids.contains(id))
		};

		// Crypto is real-time even when the stock feed is delayed
		build_derivatives(&state, &stocks, false, Utc::now() - stock_delay, &mut last_built).await;
		build_derivatives(&state, &crypto, true, Utc::now(), &mut last_built).await;
	}
}

async fn build_derivatives(
	state: &AppState,
	asset_ids: &[i32],
	is_crypto: bool,
	market_now: DateTime<Utc>,
	last_built: &mut HashMap<(u16, bool), i64>,
)
{
	if asset_ids.is_empty()
	{
		return;
	}

	// In order, so each timeframe's source window (e.g. the 5m candles for a 15m candle) is built first
	for (target, source) in DERIVATIVES
	{
		let (start, end) = closed_window(target, market_now);

		if last_built.get(&(target, is_crypto)) == Some(&end)
		{
			continue;
		}

		match table_asset_candle::aggregate(&state.db, asset_ids, source, target, start, end).await
		{
			Ok(rows) =>
			{
				log_debug!("[CandleGenerator] {}m window {}-{}: {} rows", target, start, end, rows);

				last_built.insert((target, is_crypto), end);
			}
			Err(error) => log_error!("[CandleGenerator] Failed to build {}m candles: {}", target, error),
		}
	}
}


// ---------- pruning ----------

async fn run_pruner(state: AppState)
{
	let keep: u32 = state.config.maximum_candles_per_interval;

	loop
	{
		sleep(PRUNE_INTERVAL).await;

		for timeframe in TIMEFRAMES
		{
			let result = async
			{
				let asset_ids: Vec<i32> = table_asset_candle::distinct_asset_ids(&state.db, timeframe).await?;

				table_asset_candle::prune(&state.db, &asset_ids, timeframe, keep).await
			}.await;

			match result
			{
				Ok(deleted) => log_debug!("[CandleGenerator] Pruned {} {}m candles", deleted, timeframe),
				Err(error) => log_error!("[CandleGenerator] Failed to prune {}m candles: {}", timeframe, error),
			}
		}
	}
}


#[cfg(test)]
mod tests
{
	use super::*;


	fn at(s: &str) -> DateTime<Utc>
	{
		DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
	}

	#[test]
	fn minute_windows_align()
	{
		let (start, end) = closed_window(15, at("2025-11-24T15:07:30Z"));

		assert_eq!(end, at("2025-11-24T15:00:00Z").timestamp_millis());
		assert_eq!(end - start, 15 * 60_000);

		let (start, end) = closed_window(3, at("2025-11-24T15:03:00Z"));

		assert_eq!(start, at("2025-11-24T15:00:00Z").timestamp_millis());
		assert_eq!(end, at("2025-11-24T15:03:00Z").timestamp_millis());
	}

	#[test]
	fn daily_window_is_previous_new_york_day()
	{
		// 01:00 New York on Nov 25 (EST, UTC-5)
		let (start, end) = closed_window(1440, at("2025-11-25T06:00:00Z"));

		assert_eq!(start, at("2025-11-24T05:00:00Z").timestamp_millis());
		assert_eq!(end, at("2025-11-25T05:00:00Z").timestamp_millis());

		// Day DST starts (Mar 9 2025) is 23 hours long
		let (start, end) = closed_window(1440, at("2025-03-10T12:00:00Z"));

		assert_eq!(end - start, 23 * 3_600_000);
	}

	/**
	* Needs the seeded test database (see database/db_tests.rs). A stand-in for service-asset answers
	* GET /asset/security with the given CIK -> asset id pairs.
	*/
	async fn state_with_fake_service_asset(security_assets: Value) -> AppState
	{
		use axum::routing::get;
		use axum::Json;
		use axum::Router;
		use sqlx::mysql::{ MySqlConnectOptions, MySqlPoolOptions };
		use std::str::FromStr;
		use tokio::net::TcpListener;

		let app = Router::new().route("/asset/security", get(move || async move { Json(security_assets) }));

		let listener: TcpListener = TcpListener::bind("127.0.0.1:0").await.unwrap();
		let url: String = format!("http://{}", listener.local_addr().unwrap());

		tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

		let database_url: String = std::env::var("TEST_DATABASE_URL").expect("TEST_DATABASE_URL is required");

		let db = MySqlPoolOptions::new().max_connections(2).connect_with(
			MySqlConnectOptions::from_str(&database_url).unwrap()
		).await.unwrap();

		AppState::new(
			db,
			crate::config::Config {
				database_url,
				api_massive_key: None,
				candle_generator_realtime: false,
				maximum_candles_per_interval: 600,
				black_listed_symbols: vec![],
				service_asset_url: url,
				service_asset_key: "test-key".to_string(),
				service_key: String::new(),
				port: 0,
				crypto: None,
			},
		)
	}

	#[tokio::test]
	#[ignore]
	async fn tickers_resolve_through_service_asset()
	{
		// Berkshire (1067983) isn't in service-asset yet: its tickers must not resolve
		let state: AppState = state_with_fake_service_asset(
			json!([{ "cik": "320193", "asset_id": 1 }, { "cik": "999", "asset_id": 3 }])
		).await;

		let mut tickers = TickerMap { map: HashMap::new(), loaded_at: None };

		assert_eq!(tickers.resolve(&state, "AAPL").await, Some(1));
		assert_eq!(tickers.resolve(&state, "aapl").await, Some(1));
		assert_eq!(tickers.resolve(&state, "BRK.B").await, None);
		assert_eq!(tickers.resolve(&state, "NOPE").await, None);

		let state: AppState = state_with_fake_service_asset(
			json!([{ "cik": "320193", "asset_id": 1 }, { "cik": "1067983", "asset_id": 2 }])
		).await;

		let mut tickers = TickerMap { map: HashMap::new(), loaded_at: None };

		assert_eq!(tickers.resolve(&state, "BRK.B").await, Some(2));
		assert_eq!(tickers.resolve(&state, "BRK-A").await, Some(2));
	}
}
