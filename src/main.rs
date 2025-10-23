// main.rs - Точка входа в сервер
// Инициализация логгера, конфигурации и запуск сервера

mod network;
mod world;
mod core;
mod utils;

use core::{MinecraftServer, ServerConfig};
use utils::logger::init_logger;

#[tokio::main]
async fn main() -> std::io::Result<()> {
    // Инициализируем систему логирования
    init_logger(true, false)?; // console_output=true, detailed_logging=false
    
    let config = ServerConfig {
        address: "127.0.0.1".to_string(),
        port: 25565,
        max_players: 20,
        motd: "Minecraft Server in Rust".to_string(),
        online_mode: false,
        log_tps: 20, // Логировать 20 раз в секунду
    };

    let server = MinecraftServer::new(config);
    server.start().await?;

    Ok(())
}