use std::collections::HashSet;
use std::sync::{ Arc, RwLock };

use sqlx::MySqlPool;

use crate::config::Config;
use crate::handler::handler_crypto_generator::CoinbaseHealth;


/**
* Shared by the websocket, derivative builder and pruner tasks. Every field is cheap to clone.
*/
#[derive(Clone)]
pub struct AppState
{
	pub db: MySqlPool,
	pub config: Arc<Config>,

	/// Assets whose candles come from the crypto exchanges
	pub crypto_asset_ids: Arc<RwLock<HashSet<i32>>>,

	pub coinbase_health: Arc<RwLock<CoinbaseHealth>>,
}


impl AppState
{
	pub fn new(db: MySqlPool, config: Config) -> Self
	{
		Self
		{
			db,
			config: Arc::new(config),
			crypto_asset_ids: Default::default(),
			coinbase_health: Default::default(),
		}
	}
}
