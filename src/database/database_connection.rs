use std::str::FromStr;
use std::time::Duration;

use sqlx::mysql::{ MySqlConnectOptions, MySqlPoolOptions };
use sqlx::MySqlPool;

use crate::config::Config;
use crate::database_schema;
use crate::log_info;


pub struct DatabaseConnection
{
	pool: MySqlPool,
}


impl DatabaseConnection
{
	pub async fn new(config: &Config) -> Result<Self, Box<dyn std::error::Error>>
	{
		// Session time zone UTC: DATETIME values are read and written as UTC, and FROM_UNIXTIME() is UTC
		let options: MySqlConnectOptions = MySqlConnectOptions::from_str(&config.database_url)?.timezone(
			Some("+00:00".to_string())
		);

		log_info!("Connecting to {}", config.database_url_redacted());

		database_schema::create_database(&options).await?;

		// One connection each for the websocket inserts, the derivative builder and the pruner, plus headroom
		let pool: MySqlPool = MySqlPoolOptions::new().max_connections(5).acquire_timeout(
			Duration::from_secs(10)
		).connect_with(
			options
		).await?;

		log_info!("🟢 Connected to MySQL");

		database_schema::prepare(&pool).await?;

		Ok(Self { pool })
	}

	pub fn pool(&self) -> &MySqlPool
	{
		&self.pool
	}
}
