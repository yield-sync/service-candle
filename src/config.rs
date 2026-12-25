use std::env;


/**
* Runtime configuration, read once from the environment at startup.
*
* Variable names match the API server so both services can share the same database and candle settings.
*/
#[derive(Debug, Clone)]
pub struct Config
{
	pub database_url: String,

	/// GET /candles reads from this database instead, if set. Never written to.
	pub database_read_url: Option<String>,

	/// None -> no live feed: stored candles are still served
	pub api_massive_key: Option<String>,

	/// true -> wss://socket.massive.com, otherwise the 15-minute delayed feed
	pub candle_generator_realtime: bool,

	/// Newest candles kept per asset per timeframe
	pub maximum_candles_per_interval: u32,

	pub black_listed_symbols: Vec<String>,

	/// e.g. http://service-asset.railway.internal:8080
	pub service_asset_url: String,

	/// Sent as `Authorization: Bearer <key>`; must match service-asset's APP__SERVICE_KEY
	pub service_asset_key: String,

	/// Other services send this as `Authorization: Bearer <key>` to read candles
	pub service_key: String,

	/// Port of the candle API
	pub port: u16,
}


fn var(name: &str) -> Option<String>
{
	env::var(name).ok().map(|v| v.trim().to_string()).filter(|v| !v.is_empty())
}

fn var_bool(name: &str) -> bool
{
	var(name).map(|v| v.eq_ignore_ascii_case("true") || v == "1").unwrap_or(false)
}

fn var_parse<T: std::str::FromStr>(name: &str, default: T) -> T
{
	var(name).and_then(|v| v.parse::<T>().ok()).unwrap_or(default)
}


/**
* Append the database name to a URL that has no database path
*/
fn with_database_name(url: String, name: &str) -> String
{
	let scheme_end: usize = url.find("://").map(|i| i + 3).unwrap_or(0);

	let has_database_path: bool = url[scheme_end..].split_once('/').map(
		|(_, path)| !path.split('?').next().unwrap_or("").is_empty()
	).unwrap_or(false);

	if has_database_path
	{
		return url;
	}

	let (base, query) = match url.split_once('?')
	{
		Some((base, query)) => (base.trim_end_matches('/').to_string(), format!("?{}", query)),
		None => (url.trim_end_matches('/').to_string(), String::new()),
	};

	format!("{}/{}{}", base, name, query)
}

/**
* Build the MySQL URL from APP__DATABASE__URL or the APP__DATABASE__HOST/USER/PASSWORD/PORT parts.
*
* A URL without a database path works too; in that case APP__DATABASE__NAME (default
* yield_sync_v1) is appended.
*/
fn database_url() -> Result<String, String>
{
	let name: String = var("APP__DATABASE__NAME").unwrap_or_else(|| "yield_sync_v1".to_string());

	if let Some(url) = var("APP__DATABASE__URL")
	{
		return Ok(with_database_name(url, &name));
	}

	let host: String = var("APP__DATABASE__HOST").ok_or("Missing APP__DATABASE__URL or APP__DATABASE__HOST")?;
	let user: String = var("APP__DATABASE__USER").ok_or("Missing APP__DATABASE__USER")?;
	let password: String = var("APP__DATABASE__PASSWORD").ok_or("Missing APP__DATABASE__PASSWORD")?;
	let port: String = var("APP__DATABASE__PORT").unwrap_or_else(|| "3306".to_string());

	Ok(format!("mysql://{}:{}@{}:{}/{}", user, password, host, port, name))
}


impl Config
{
	pub fn from_env() -> Result<Self, String>
	{
		Ok(
			Self
			{
				database_url: database_url()?,

				database_read_url: var("APP__DATABASE__READ_URL").map(
					|url| with_database_name(
						url,
						&var("APP__DATABASE__NAME").unwrap_or_else(|| "yield_sync_v1".to_string()),
					)
				),

				api_massive_key: var("API__MASSIVE__KEY"),

				candle_generator_realtime: var_bool("CANDLE_GENERATOR_REALTIME"),

				maximum_candles_per_interval: var_parse("APP__CANDLESTICKS__MAXIMUM_CANDLES_PER_INTERVAL", 600).max(1),

				black_listed_symbols: var("BLACK_LISTED_SYMBOLS").map(
					|v| v.split(',').map(|s| s.trim().to_uppercase()).filter(|s| !s.is_empty()).collect()
				).unwrap_or_default(),

				service_asset_url: var("APP__SERVICE_ASSET__URL").map(
					|url| url.trim_end_matches('/').to_string()
				).ok_or(
					"Missing APP__SERVICE_ASSET__URL"
				)?,

				service_asset_key: var("APP__SERVICE_ASSET__KEY").ok_or("Missing APP__SERVICE_ASSET__KEY")?,

				service_key: var("APP__SERVICE_KEY").ok_or("Missing APP__SERVICE_KEY")?,

				port: var_parse("PORT", 8080),
			}
		)
	}

	pub fn is_black_listed(&self, symbol: &str) -> bool
	{
		let symbol: String = symbol.to_uppercase();

		self.black_listed_symbols.contains(&symbol)
	}

	/// The database URL with the password masked, for logs
	pub fn database_url_redacted(&self) -> String
	{
		match self.database_url.split_once('@')
		{
			Some((_, host)) => format!("mysql://***@{}", host),
			None => "mysql://***".to_string(),
		}
	}
}


#[cfg(test)]
mod tests
{
	use super::*;


	#[test]
	fn database_url_appends_name_when_missing()
	{
		env::set_var("APP__DATABASE__URL", "mysql://root:pw@localhost:3306");
		env::remove_var("APP__DATABASE__NAME");

		assert_eq!(database_url().unwrap(), "mysql://root:pw@localhost:3306/yield_sync_v1");

		env::set_var("APP__DATABASE__URL", "mysql://root:pw@localhost:3306/other");

		assert_eq!(database_url().unwrap(), "mysql://root:pw@localhost:3306/other");

		env::set_var("APP__DATABASE__URL", "mysql://root:pw@localhost:3306/?ssl-mode=REQUIRED");

		assert_eq!(database_url().unwrap(), "mysql://root:pw@localhost:3306/yield_sync_v1?ssl-mode=REQUIRED");

		env::remove_var("APP__DATABASE__URL");
	}

	#[test]
	fn massive_key_is_optional()
	{
		// The database parts, not the URL, which the test above changes
		env::set_var("APP__DATABASE__HOST", "localhost");
		env::set_var("APP__DATABASE__USER", "root");
		env::set_var("APP__DATABASE__PASSWORD", "pw");
		env::set_var("APP__SERVICE_ASSET__URL", "http://localhost:8081");
		env::set_var("APP__SERVICE_ASSET__KEY", "asset-key");
		env::set_var("APP__SERVICE_KEY", "candle-key");
		env::remove_var("API__MASSIVE__KEY");

		assert_eq!(Config::from_env().unwrap().api_massive_key, None);

		env::set_var("API__MASSIVE__KEY", "  ");

		assert_eq!(Config::from_env().unwrap().api_massive_key, None);
	}
}
