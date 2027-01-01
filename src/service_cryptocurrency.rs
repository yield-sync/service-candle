use serde::Deserialize;


/**
* A stored cryptocurrency's asset id and its market on each exchange
*/
#[derive(Clone, Debug, Deserialize, PartialEq)]
pub struct ExchangePair
{
	pub asset_id: i32,
	/// e.g. "BTC-USD"
	pub coinbase_product: Option<String>,
	/// e.g. "BTCUSDT"
	pub binance_symbol: Option<String>,
}


/**
* The markets of every stored cryptocurrency, from service-cryptocurrency (which owns the cryptocurrency table)
*/
pub async fn exchange_pairs(url: &str, key: &str) -> Result<Vec<ExchangePair>, String>
{
	let response = reqwest::Client::new().get(format!("{}/exchange-pairs", url)).bearer_auth(key).send().await.map_err(
		|e| format!("service-cryptocurrency request failed: {}", e)
	)?;

	let status = response.status();

	if !status.is_success()
	{
		return Err(format!("service-cryptocurrency returned {}", status));
	}

	response.json().await.map_err(|e| format!("service-cryptocurrency sent bad JSON: {}", e))
}
