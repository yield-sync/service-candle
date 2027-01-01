use std::collections::{ HashMap, HashSet };
use std::time::Duration as StdDuration;

use chrono::{ DateTime, Utc };
use futures_util::{ SinkExt, StreamExt };
use rust_decimal::Decimal;
use serde_json::{ json, Value };
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio::time::{ interval, sleep, timeout, Instant };
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{ connect_async, MaybeTlsStream, WebSocketStream };

use crate::config::CryptoConfig;
use crate::database::table_asset_candle::{ self, NewCandle };
use crate::service_cryptocurrency::{ self, ExchangePair };
use crate::state::AppState;
use crate::{ log_error, log_info, log_warn };


type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

const MINUTE_MS: i64 = 60_000;

/// A finished minute is stored this long after it ends, so trades still in flight are counted
const FLUSH_DELAY_MS: i64 = 5_000;

const PAIRS_RELOAD: StdDuration = StdDuration::from_secs(10 * 60);

const RECONNECT_DELAY: StdDuration = StdDuration::from_secs(10);

/// Coinbase sends a heartbeat every second per product, so this much silence means the feed is down
const COINBASE_SILENCE: StdDuration = StdDuration::from_secs(10);

/// Binance pings every few minutes even when nothing trades
const BINANCE_SILENCE: StdDuration = StdDuration::from_secs(10 * 60);

/// Streams per Binance SUBSCRIBE message; Binance takes at most 1024 per connection
const BINANCE_CHUNK: usize = 200;


/**
* Whether the Coinbase feed is up, which decides if Binance.US has to fill in
*/
#[derive(Clone, Copy, Debug, Default)]
pub struct CoinbaseHealth
{
	/// None while disconnected
	pub connected_since_ms: Option<i64>,
	pub last_message_ms: i64,
}


impl CoinbaseHealth
{
	/// True when Coinbase has been connected and talking for the whole minute starting at `start_ms`
	fn covers(&self, start_ms: i64, now_ms: i64) -> bool
	{
		let silence: i64 = COINBASE_SILENCE.as_millis() as i64;

		self.connected_since_ms.is_some_and(|since| since <= start_ms) && now_ms - self.last_message_ms <= silence
	}
}


/**
* Start the Coinbase feed (first choice) and the Binance.US feed (backup)
*/
pub fn spawn(state: &AppState, config: &CryptoConfig) -> Vec<JoinHandle<()>>
{
	log_info!("🟢 [CryptoGenerator] Running (Coinbase, with Binance.US as backup)");

	vec![
		tokio::spawn(run_coinbase(state.clone(), config.clone())),
		tokio::spawn(run_binance(state.clone(), config.clone())),
	]
}


/**
* Reads the pairs and remembers which assets are crypto, so their derivative candles aren't built late like delayed
* stocks
*/
async fn load_pairs(state: &AppState, config: &CryptoConfig) -> Result<Vec<ExchangePair>, String>
{
	let pairs: Vec<ExchangePair> = service_cryptocurrency::exchange_pairs(
		&config.service_url,
		&config.service_key,
	).await?;

	state.crypto_asset_ids.write().unwrap().extend(pairs.iter().map(|pair| pair.asset_id));

	Ok(pairs)
}

/// Coinbase product -> asset id
fn coinbase_markets(pairs: &[ExchangePair]) -> HashMap<String, i32>
{
	pairs.iter().filter_map(|pair| Some((pair.coinbase_product.clone()?, pair.asset_id))).collect()
}

/// Binance symbol -> (asset id, whether Coinbase lists it too)
fn binance_markets(pairs: &[ExchangePair]) -> HashMap<String, (i32, bool)>
{
	pairs.iter().filter_map(
		|pair| Some((pair.binance_symbol.clone()?, (pair.asset_id, pair.coinbase_product.is_some())))
	).collect()
}

fn decimal(value: &Value) -> Option<Decimal>
{
	value.as_str()?.parse::<Decimal>().ok().map(|d| d.round_dp(12))
}


// ---------- Coinbase (trades -> minute candles) ----------

/**
* Builds 1m candles from Coinbase trades
*/
#[derive(Default)]
struct MinuteBars
{
	bars: HashMap<(i32, i64), NewCandle>,
}


impl MinuteBars
{
	fn add(&mut self, asset_id: i32, time_ms: i64, price: Decimal, size: Decimal)
	{
		let start: i64 = time_ms.div_euclid(MINUTE_MS) * MINUTE_MS;

		let bar: &mut NewCandle = self.bars.entry((asset_id, start)).or_insert(
			NewCandle
			{
				asset_id,
				open: price,
				close: price,
				high: price,
				low: price,
				volume: Decimal::ZERO,
				unix_ms_start: start,
				unix_ms_end: start + MINUTE_MS,
			}
		);

		bar.close = price;
		bar.high = bar.high.max(price);
		bar.low = bar.low.min(price);
		bar.volume += size;
	}

	/**
	* For when the connection ends: every minute that is over, without waiting for late trades since none will come
	*/
	fn take_ended(&mut self, now_ms: i64, connected_since_ms: i64) -> Vec<NewCandle>
	{
		self.take_finished(now_ms + FLUSH_DELAY_MS, connected_since_ms)
	}

	/**
	* Removes the finished minutes. A minute that began before the connection did is missing trades: it is dropped.
	*/
	fn take_finished(&mut self, now_ms: i64, connected_since_ms: i64) -> Vec<NewCandle>
	{
		let finished: Vec<(i32, i64)> = self.bars.keys().copied().filter(
			|(_, start)| start + MINUTE_MS + FLUSH_DELAY_MS <= now_ms
		).collect();

		finished.iter().filter_map(|key| self.bars.remove(key)).filter(
			|bar| bar.unix_ms_start >= connected_since_ms
		).collect()
	}
}


/**
* Adds a "match" message to the bars. "last_match" (the trade before we subscribed) is ignored.
*/
fn read_coinbase_match(event: &Value, markets: &HashMap<String, i32>, bars: &mut MinuteBars) -> Option<()>
{
	if event.get("type")?.as_str()? != "match"
	{
		return None;
	}

	let asset_id: i32 = *markets.get(event.get("product_id")?.as_str()?)?;
	let time: DateTime<chrono::FixedOffset> = DateTime::parse_from_rfc3339(event.get("time")?.as_str()?).ok()?;

	bars.add(asset_id, time.timestamp_millis(), decimal(event.get("price")?)?, decimal(event.get("size")?)?);

	Some(())
}

/**
* The products Coinbase has online. Subscribing to one it doesn't know rejects the whole subscription, so a stale
* listing is filtered out first.
*/
async fn online_products(rest_url: &str) -> Result<HashSet<String>, String>
{
	let products: Vec<Value> = reqwest::Client::new().get(format!("{}/products", rest_url)).header(
		"user-agent",
		"yield-sync-service-candle",
	).send().await.map_err(
		|e| e.to_string()
	)?.error_for_status().map_err(
		|e| e.to_string()
	)?.json().await.map_err(
		|e| e.to_string()
	)?;

	Ok(
		products.iter().filter(
			|product| product.get("status").and_then(Value::as_str) == Some("online")
		).filter_map(
			|product| product.get("id")?.as_str().map(str::to_string)
		).collect()
	)
}

async fn store(state: &AppState, candles: &[NewCandle])
{
	if candles.is_empty()
	{
		return;
	}

	if let Err(error) = table_asset_candle::insert_batch(&state.db, 1, candles).await
	{
		log_error!("[CryptoGenerator] Failed to store {} minute candles: {}", candles.len(), error);
	}
}

/**
* One connection. Returns Ok when the pairs changed and it should resubscribe.
*/
async fn connect_coinbase(state: &AppState, config: &CryptoConfig) -> Result<(), String>
{
	let pairs: Vec<ExchangePair> = load_pairs(state, config).await?;
	let online: HashSet<String> = online_products(&config.coinbase_rest_url).await?;

	let mut markets: HashMap<String, i32> = coinbase_markets(&pairs);

	markets.retain(|product, _| online.contains(product));

	if markets.is_empty()
	{
		sleep(PAIRS_RELOAD).await;

		return Ok(());
	}

	let (mut socket, _) = connect_async(&config.coinbase_url).await.map_err(|e| e.to_string())?;

	let products: Vec<&String> = markets.keys().collect();
	let subscribe: Value = json!({
		"type": "subscribe",
		"product_ids": products,
		"channels": ["matches", "heartbeat"],
	});

	socket.send(Message::Text(subscribe.to_string())).await.map_err(|e| e.to_string())?;

	log_info!("✅ [CryptoGenerator] Coinbase: subscribed to {} markets", markets.len());

	let connected_since: i64 = Utc::now().timestamp_millis();
	let mut bars: MinuteBars = MinuteBars::default();

	let result: Result<(), String> = read_coinbase(
		state,
		config,
		&mut socket,
		&markets,
		&mut bars,
		connected_since,
	).await;

	// Binance.US skipped these minutes while Coinbase was up, so they are stored now or never
	store(state, &bars.take_ended(Utc::now().timestamp_millis(), connected_since)).await;

	state.coinbase_health.write().unwrap().connected_since_ms = None;

	result
}

async fn read_coinbase(
	state: &AppState,
	config: &CryptoConfig,
	socket: &mut Socket,
	markets: &HashMap<String, i32>,
	bars: &mut MinuteBars,
	connected_since: i64,
) -> Result<(), String>
{
	let mut flush = interval(StdDuration::from_secs(1));
	let mut loaded_at: Instant = Instant::now();
	let mut last_message: Instant = Instant::now();

	loop
	{
		tokio::select!
		{
			message = socket.next() =>
			{
				let text: String = match message.ok_or("stream ended")?.map_err(|e| e.to_string())?
				{
					Message::Text(text) => text,
					Message::Close(frame) => return Err(format!("closed by server: {:?}", frame)),
					_ => continue,
				};

				let event: Value = serde_json::from_str(&text).map_err(|e| e.to_string())?;

				if event.get("type").and_then(Value::as_str) == Some("error")
				{
					return Err(format!("Coinbase error: {}", event));
				}

				last_message = Instant::now();

				let now: i64 = Utc::now().timestamp_millis();

				*state.coinbase_health.write().unwrap() = CoinbaseHealth
				{
					connected_since_ms: Some(connected_since),
					last_message_ms: now,
				};

				read_coinbase_match(&event, markets, bars);
			}
			_ = flush.tick() =>
			{
				if last_message.elapsed() >= COINBASE_SILENCE
				{
					return Err("no messages from Coinbase".to_string());
				}

				store(state, &bars.take_finished(Utc::now().timestamp_millis(), connected_since)).await;

				if loaded_at.elapsed() >= PAIRS_RELOAD
				{
					loaded_at = Instant::now();

					match load_pairs(state, config).await
					{
						Ok(pairs) =>
						{
							let listed: HashMap<String, i32> = coinbase_markets(&pairs);
							let online: HashSet<String> = online_products(&config.coinbase_rest_url).await?;

							let changed: bool = listed.iter().any(
								|(product, id)| online.contains(product) && markets.get(product) != Some(id)
							) || markets.keys().any(
								|product| !listed.contains_key(product)
							);

							if changed
							{
								return Ok(());
							}
						}
						Err(error) => log_warn!("[CryptoGenerator] {}", error),
					}
				}
			}
		}
	}
}

async fn run_coinbase(state: AppState, config: CryptoConfig)
{
	loop
	{
		if let Err(error) = connect_coinbase(&state, &config).await
		{
			log_error!("🔴 [CryptoGenerator] Coinbase: {}", error);

			sleep(RECONNECT_DELAY).await;
		}
	}
}


// ---------- Binance.US (backup) ----------

/**
* The candle in a closed 1m kline message, unless Coinbase covered that minute for the same asset
*/
fn read_binance_kline(
	event: &Value,
	markets: &HashMap<String, (i32, bool)>,
	coinbase: CoinbaseHealth,
	now_ms: i64,
) -> Option<NewCandle>
{
	let kline: &Value = event.get("data")?.get("k")?;

	// Klines are pushed while the minute is still open; only the final one is stored
	if !kline.get("x")?.as_bool()?
	{
		return None;
	}

	let (asset_id, on_coinbase) = *markets.get(kline.get("s")?.as_str()?)?;
	let start: i64 = kline.get("t")?.as_i64()?;
	let volume: Decimal = decimal(kline.get("v")?)?;

	// A minute with no trades is not a candle (stocks don't get one either)
	if volume.is_zero() || (on_coinbase && coinbase.covers(start, now_ms))
	{
		return None;
	}

	Some(
		NewCandle
		{
			asset_id,
			open: decimal(kline.get("o")?)?,
			close: decimal(kline.get("c")?)?,
			high: decimal(kline.get("h")?)?,
			low: decimal(kline.get("l")?)?,
			volume,
			unix_ms_start: start,
			unix_ms_end: start + MINUTE_MS,
		}
	)
}

/**
* One connection. Returns Ok when the pairs changed and it should resubscribe.
*/
async fn connect_binance(state: &AppState, config: &CryptoConfig) -> Result<(), String>
{
	let markets: HashMap<String, (i32, bool)> = binance_markets(&load_pairs(state, config).await?);

	if markets.is_empty()
	{
		sleep(PAIRS_RELOAD).await;

		return Ok(());
	}

	let (mut socket, _) = connect_async(format!("{}/stream", config.binance_url)).await.map_err(|e| e.to_string())?;

	let streams: Vec<String> = markets.keys().map(|symbol| format!("{}@kline_1m", symbol.to_lowercase())).collect();

	for (index, chunk) in streams.chunks(BINANCE_CHUNK).enumerate()
	{
		let subscribe: Value = json!({ "method": "SUBSCRIBE", "params": chunk, "id": index + 1 });

		socket.send(Message::Text(subscribe.to_string())).await.map_err(|e| e.to_string())?;

		// Binance disconnects clients that send more than 5 messages a second
		sleep(StdDuration::from_millis(300)).await;
	}

	log_info!("✅ [CryptoGenerator] Binance.US: subscribed to {} markets", markets.len());

	let mut loaded_at: Instant = Instant::now();

	loop
	{
		let message = timeout(BINANCE_SILENCE, socket.next()).await.map_err(|_| "no messages from Binance.US")?;

		let text: String = match message.ok_or("stream ended")?.map_err(|e| e.to_string())?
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

		let event: Value = serde_json::from_str(&text).map_err(|e| e.to_string())?;
		let coinbase: CoinbaseHealth = *state.coinbase_health.read().unwrap();

		if let Some(candle) = read_binance_kline(&event, &markets, coinbase, Utc::now().timestamp_millis())
		{
			store(state, &[candle]).await;
		}

		if loaded_at.elapsed() >= PAIRS_RELOAD
		{
			loaded_at = Instant::now();

			match load_pairs(state, config).await
			{
				Ok(pairs) =>
				{
					if binance_markets(&pairs) != markets
					{
						return Ok(());
					}
				}
				Err(error) => log_warn!("[CryptoGenerator] {}", error),
			}
		}
	}
}

async fn run_binance(state: AppState, config: CryptoConfig)
{
	loop
	{
		if let Err(error) = connect_binance(&state, &config).await
		{
			log_error!("🔴 [CryptoGenerator] Binance.US: {}", error);

			sleep(RECONNECT_DELAY).await;
		}
	}
}


#[cfg(test)]
mod tests
{
	use super::*;


	fn number(value: &str) -> Decimal
	{
		value.parse().unwrap()
	}

	fn trade(kind: &str, time: &str, price: &str, size: &str) -> Value
	{
		json!({ "type": kind, "product_id": "BTC-USD", "time": time, "price": price, "size": size })
	}

	fn kline(closed: bool) -> Value
	{
		json!({
			"data": {
				"k": {
					"s": "BTCUSDT", "t": 1_800_000_000_000i64, "x": closed,
					"o": "100", "c": "101", "h": "102", "l": "99", "v": "0.35",
				}
			}
		})
	}

	#[test]
	fn trades_build_minute_candles()
	{
		let markets: HashMap<String, i32> = HashMap::from([("BTC-USD".to_string(), 7)]);
		let mut bars: MinuteBars = MinuteBars::default();

		for event in [
			trade("last_match", "2027-01-15T08:00:00Z", "1", "1"),
			trade("match", "2027-01-15T08:00:01Z", "100", "0.1"),
			trade("match", "2027-01-15T08:00:20Z", "105", "0.2"),
			trade("match", "2027-01-15T08:00:59.999Z", "95", "0.05"),
			trade("match", "2027-01-15T08:01:00Z", "96", "1"),
		]
		{
			read_coinbase_match(&event, &markets, &mut bars);
		}

		let start: i64 = 1_800_000_000_000;
		let finished: Vec<NewCandle> = bars.take_finished(start + MINUTE_MS + FLUSH_DELAY_MS, start);

		assert_eq!(finished.len(), 1);
		assert_eq!(finished[0].unix_ms_start, start);
		assert_eq!(finished[0].open, number("100"));
		assert_eq!(finished[0].high, number("105"));
		assert_eq!(finished[0].low, number("95"));
		assert_eq!(finished[0].close, number("95"));
		assert_eq!(finished[0].volume, number("0.35"), "fractions of a coin are kept");
	}

	#[test]
	fn a_minute_joined_halfway_is_dropped()
	{
		let mut bars: MinuteBars = MinuteBars::default();

		bars.add(7, 1_800_000_030_000, number("100"), number("1"));

		assert!(bars.take_finished(1_800_000_070_000, 1_800_000_030_000).is_empty());
		assert!(bars.bars.is_empty());
	}

	#[test]
	fn a_disconnect_keeps_the_minute_that_just_ended()
	{
		let start: i64 = 1_800_000_000_000;
		let mut bars: MinuteBars = MinuteBars::default();

		bars.add(7, start + 1_000, number("100"), number("1"));
		bars.add(7, start + MINUTE_MS + 1_000, number("101"), number("1"));

		// 2 seconds after the first minute ended: too early for a normal flush
		let ended: Vec<NewCandle> = bars.take_ended(start + MINUTE_MS + 2_000, start);

		assert_eq!(ended.len(), 1);
		assert_eq!(ended[0].unix_ms_start, start);
	}

	#[test]
	fn binance_only_fills_what_coinbase_does_not()
	{
		let start: i64 = 1_800_000_000_000;
		let now: i64 = start + MINUTE_MS + 500;

		let listed_on_both: HashMap<String, (i32, bool)> = HashMap::from([("BTCUSDT".to_string(), (7, true))]);
		let binance_only: HashMap<String, (i32, bool)> = HashMap::from([("BTCUSDT".to_string(), (7, false))]);

		let up: CoinbaseHealth = CoinbaseHealth { connected_since_ms: Some(start - 1), last_message_ms: now };
		let down: CoinbaseHealth = CoinbaseHealth::default();
		let silent: CoinbaseHealth = CoinbaseHealth { last_message_ms: now - 11_000, ..up };
		let just_back: CoinbaseHealth = CoinbaseHealth { connected_since_ms: Some(start + 1), ..up };

		assert!(read_binance_kline(&kline(true), &listed_on_both, up, now).is_none());

		for health in [down, silent, just_back]
		{
			assert!(read_binance_kline(&kline(true), &listed_on_both, health, now).is_some());
		}

		assert_eq!(read_binance_kline(&kline(true), &binance_only, up, now).unwrap().volume, number("0.35"));
		assert!(read_binance_kline(&kline(false), &binance_only, up, now).is_none(), "the minute is still open");
	}
}
