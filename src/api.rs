use axum::extract::{ Path, Query, State };
use axum::http::{ HeaderMap, StatusCode };
use axum::routing::get;
use axum::{ Json, Router };
use serde::{ Deserialize, Serialize };

use crate::database::table_asset_candle::{ self, Candle, TIMEFRAMES };
use crate::log_error;
use crate::state::AppState;


#[derive(Deserialize)]
struct CandleQuery
{
	timeframe: Option<u16>,
	limit: Option<u32>,
}

#[derive(Serialize)]
struct CandleResponse
{
	asset_id: i32,
	timeframe: u16,
	candles: Vec<Candle>,
}


fn authorize(state: &AppState, headers: &HeaderMap) -> Result<(), (StatusCode, String)>
{
	let expected_authorization: String = format!("Bearer {}", state.config.service_key);

	let authorization: Option<&str> = headers.get("authorization").and_then(|v| v.to_str().ok());

	if authorization != Some(expected_authorization.as_str())
	{
		return Err((StatusCode::UNAUTHORIZED, "Missing or wrong service key".to_string()));
	}

	Ok(())
}

/**
* GET /candles/:asset_id?timeframe=1&limit=600
*
* The newest `limit` candles of one asset and timeframe, oldest first (chart order). timeframe defaults to 1 and must be
* one of TIMEFRAMES. limit defaults to, and is capped at, APP__CANDLESTICKS__MAXIMUM_CANDLES_PER_INTERVAL.
*/
async fn get_candles(
	State(state): State<AppState>,
	headers: HeaderMap,
	Path(asset_id): Path<i32>,
	Query(query): Query<CandleQuery>,
) -> Result<Json<CandleResponse>, (StatusCode, String)>
{
	authorize(&state, &headers)?;

	let timeframe: u16 = query.timeframe.unwrap_or(1);

	if !TIMEFRAMES.contains(&timeframe)
	{
		return Err((StatusCode::BAD_REQUEST, format!("timeframe must be one of {:?}", TIMEFRAMES)));
	}

	let maximum: u32 = state.config.maximum_candles_per_interval;
	let limit: u32 = query.limit.unwrap_or(maximum).clamp(1, maximum);

	let candles: Vec<Candle> = table_asset_candle::select_recent(&state.db, asset_id, timeframe, limit).await.map_err(
		|error|
		{
			log_error!("Failed to read candles: {}", error);

			(StatusCode::INTERNAL_SERVER_ERROR, "Failed to read candles".to_string())
		}
	)?;

	Ok(Json(CandleResponse { asset_id, timeframe, candles }))
}

/**
* `/health` is open; `/candles/:asset_id` needs the service key
*/
pub fn app(state: AppState) -> Router
{
	Router::new().route("/health", get(|| async { "ok" })).route(
		"/candles/:asset_id",
		get(get_candles),
	).with_state(
		state
	)
}


#[cfg(test)]
mod tests
{
	use std::sync::Arc;

	use axum::body::Body;
	use axum::http::Request;
	use sqlx::mysql::MySqlPoolOptions;
	use sqlx::MySqlPool;
	use tower::ServiceExt;

	use super::*;
	use crate::config::Config;


	fn test_config() -> Config
	{
		Config
		{
			database_url: String::new(),
			api_massive_key: None,
			candle_generator_realtime: false,
			maximum_candles_per_interval: 600,
			black_listed_symbols: Vec::new(),
			service_asset_url: String::new(),
			service_asset_key: String::new(),
			service_key: "candle-key".to_string(),
			port: 0,
		}
	}

	async fn get(db: MySqlPool, uri: &str, authorization: Option<&str>) -> (StatusCode, String)
	{
		let state: AppState = AppState { db, config: Arc::new(test_config()) };

		let mut request = Request::builder().uri(uri);

		if let Some(authorization) = authorization
		{
			request = request.header("authorization", authorization);
		}

		let response = app(state).oneshot(request.body(Body::empty()).unwrap()).await.unwrap();

		let status: StatusCode = response.status();

		let bytes = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();

		(status, String::from_utf8(bytes.to_vec()).unwrap())
	}

	fn lazy_db() -> MySqlPool
	{
		MySqlPoolOptions::new().connect_lazy("mysql://nobody@127.0.0.1:1/none").unwrap()
	}

	#[tokio::test]
	async fn candles_need_the_service_key_and_health_does_not()
	{
		assert_eq!(get(lazy_db(), "/candles/1", None).await.0, StatusCode::UNAUTHORIZED);
		assert_eq!(get(lazy_db(), "/candles/1", Some("Bearer wrong")).await.0, StatusCode::UNAUTHORIZED);
		assert_eq!(get(lazy_db(), "/health", None).await.0, StatusCode::OK);
	}

	#[tokio::test]
	async fn rejects_an_unknown_timeframe()
	{
		let (status, body) = get(lazy_db(), "/candles/1?timeframe=7", Some("Bearer candle-key")).await;

		assert_eq!(status, StatusCode::BAD_REQUEST);
		assert!(body.contains("timeframe must be one of"), "{}", body);
	}

	/**
	* Needs TEST_DATABASE_URL and tests/seed.sql loaded (asset 1 has three 1m candles)
	*/
	#[tokio::test]
	#[ignore]
	async fn returns_the_newest_candles_oldest_first()
	{
		let db: MySqlPool = MySqlPool::connect(&std::env::var("TEST_DATABASE_URL").unwrap()).await.unwrap();

		let (status, body) = get(db.clone(), "/candles/1?timeframe=1&limit=2", Some("Bearer candle-key")).await;

		assert_eq!(status, StatusCode::OK, "{}", body);

		let response: serde_json::Value = serde_json::from_str(&body).unwrap();

		assert_eq!(response["asset_id"], 1);
		assert_eq!(response["timeframe"], 1);

		let candles: &Vec<serde_json::Value> = response["candles"].as_array().unwrap();

		assert_eq!(candles.len(), 2, "limit keeps the newest 2");
		assert!(candles[0]["unix_ms_start"].as_i64() < candles[1]["unix_ms_start"].as_i64(), "oldest first");
		assert!(candles[0]["open"].is_number(), "prices are numbers, like server's");
		assert!(candles[0]["start"].as_str().unwrap().ends_with('Z'), "times are UTC");

		let (status, body) = get(db, "/candles/1?timeframe=5", Some("Bearer candle-key")).await;

		assert_eq!(status, StatusCode::OK);
		assert_eq!(serde_json::from_str::<serde_json::Value>(&body).unwrap()["candles"], serde_json::json!([]));
	}
}
