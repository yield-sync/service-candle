// Tabs inside /** */ comments are the house style (see service-security)
#![allow(clippy::tabs_in_doc_comments)]

mod api;
mod config;
mod database;
mod database_schema;
mod handler;
mod logger;
mod service_asset;
mod state;
mod util;

use std::error::Error;
use std::str::FromStr;
use std::time::Duration;

use dotenvy::dotenv;
use futures_util::future::select_all;
use sqlx::mysql::{ MySqlConnectOptions, MySqlPoolOptions };
use sqlx::Executor;
use tokio::net::TcpListener;
use tokio::signal::unix::{ signal, SignalKind };

use crate::config::Config;
use crate::database::database_connection::DatabaseConnection;
use crate::handler::handler_candle_generator;
use crate::state::AppState;

type AppResult<T> = Result<T, Box<dyn Error>>;


async fn shutdown_signal()
{
	let mut sigterm = match signal(SignalKind::terminate())
	{
		Ok(sigterm) => sigterm,
		Err(error) =>
		{
			log_error!("Could not listen for SIGTERM: {}", error);

			let _ = tokio::signal::ctrl_c().await;

			return;
		}
	};

	tokio::select!
	{
		_ = tokio::signal::ctrl_c() => log_info!("Received Ctrl+C, shutting down"),
		_ = sigterm.recv() => log_info!("Received SIGTERM, shutting down"),
	}
}


#[tokio::main]
async fn main() -> AppResult<()>
{
	dotenv().ok();

	let _ = rustls::crypto::ring::default_provider().install_default();

	let config: Config = Config::from_env()?;

	let db_connection: DatabaseConnection = DatabaseConnection::new(&config).await?;

	// [::] so Railway's private network (IPv6) can reach it; 0.0.0.0 on machines without IPv6
	let listener: TcpListener = match TcpListener::bind(format!("[::]:{}", config.port)).await
	{
		Ok(listener) => listener,
		Err(_) => TcpListener::bind(format!("0.0.0.0:{}", config.port)).await?,
	};

	log_info!("🟢 Candle API listening on port {}", config.port);

	let mut state: AppState = AppState::new(db_connection.pool().clone(), config);

	// No migrations here, and the session is read only: this may be another environment's database
	if let Some(url) = &state.config.database_read_url
	{
		let options: MySqlConnectOptions = MySqlConnectOptions::from_str(url)?.timezone(Some("+00:00".to_string()));

		state.read_db = Some(
			MySqlPoolOptions::new().max_connections(5).acquire_timeout(Duration::from_secs(10)).after_connect(
				|connection, _|
				{
					Box::pin(
						async move
						{
							connection.execute("SET SESSION TRANSACTION READ ONLY").await?;

							Ok(())
						}
					)
				}
			).connect_with(
				options
			).await?
		);

		log_info!("🟢 Candle API reads from APP__DATABASE__READ_URL");
	}

	let mut tasks = handler_candle_generator::spawn(&state);

	let api_state: AppState = state.clone();

	tasks.push(
		tokio::spawn(
			async move
			{
				if let Err(error) = axum::serve(listener, api::app(api_state)).await
				{
					log_error!("🔴 Candle API stopped: {}", error);
				}
			}
		)
	);

	// The tasks loop forever. If one stops it panicked (or the API stopped): exit non-zero so the platform restarts it.
	let result: AppResult<()> = tokio::select!
	{
		_ = shutdown_signal() => Ok(()),
		(stopped, index, _) = select_all(tasks) =>
		{
			log_error!("🔴 [CandleGenerator] Task {} stopped: {:?}", index, stopped);

			Err("a candle generator task stopped unexpectedly".into())
		}
	};

	db_connection.pool().close().await;

	result
}
