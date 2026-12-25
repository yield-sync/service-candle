use std::sync::Arc;

use sqlx::MySqlPool;

use crate::config::Config;


/**
* Shared by the websocket, derivative builder and pruner tasks. Every field is cheap to clone.
*/
#[derive(Clone)]
pub struct AppState
{
	pub db: MySqlPool,
	pub config: Arc<Config>,
}


impl AppState
{
	pub fn new(db: MySqlPool, config: Config) -> Self
	{
		Self { db, config: Arc::new(config) }
	}
}
