// main.rs - Главный файл Minecraft сервера
// Запускает TCP сервер и обрабатывает подключения клиентов

use tokio::net::{TcpListener, TcpStream};
use std::io::Result;

mod network;
mod chunk;

use network::connection::ClientConnection;

/// Главная функция сервера
#[tokio::main]
async fn main() -> Result<()> {
 
    println!("=== Minecraft Rust Server 1.12.2 (Protocol 340) ===");
    println!("Starting server...");

    // Создаем TCP listener на localhost:25565
    let listener = TcpListener::bind("127.0.0.1:25565").await?;
    println!("Server listening on 127.0.0.1:25565");
    println!("Waiting for client connections...");

    // Счетчик подключений для генерации entity ID
    let mut connection_count = 0;

    // Основной цикл сервера
    loop {
        // Ожидаем подключение клиента
        match listener.accept().await {
            Ok((stream, addr)) => {
                connection_count += 1;
                println!("\n=== NEW CONNECTION #{} ===", connection_count);
                println!("Client connected from: {}", addr);

                // Запускаем обработку клиента в отдельной задаче
                let entity_id = connection_count;
                tokio::spawn(async move {
                    if let Err(e) = handle_client(stream, entity_id).await {
                        println!("Error handling client {}: {}", entity_id, e);
                    }
                    println!("Client {} disconnected", entity_id);
                });

                // В минимальной реализации обслуживаем только одного клиента
                // После первого подключения продолжаем слушать, но можно ограничить
                println!("Client #{} spawned, continuing to accept connections...", connection_count);
            }
            Err(e) => {
                println!("Error accepting connection: {}", e);
            }
        }
    }
}

/// Обрабатывает подключение одного клиента
async fn handle_client(stream: TcpStream, entity_id: i32) -> Result<()> {
    println!("Starting client handler for entity ID: {}", entity_id);

    // Создаем соединение с клиентом
    let mut connection = ClientConnection::new(stream);
    
    println!("Client connection initialized, starting packet processing...");

    // Запускаем обработку пакетов
    match connection.handle().await {
        Ok(_) => {
            println!("Client {} completed successfully", entity_id);
        }
        Err(e) => {
            println!("Client {} error: {}", entity_id, e);
            return Err(e);
        }
    }

    Ok(())
}

// ============================================================================
// РАСШИРЕНИЕ ФУНКЦИОНАЛЬНОСТИ
// ============================================================================

/*
Для расширения функциональности main.rs:

1. Конфигурация сервера:
   - Загрузка настроек из файла конфигурации
   - Настройка порта, максимального количества игроков
   - Настройки производительности

2. Управление подключениями:
   - Ограничение количества одновременных подключений
   - Пул соединений
   - Graceful shutdown

3. Логирование:
   - Интеграция с системой логирования (log crate)
   - Ротация логов
   - Разные уровни логирования

4. Мониторинг:
   - Метрики производительности
   - Статистика подключений
   - Health checks

Пример расширенного main.rs:

```rust
use tokio::net::{TcpListener, TcpStream};
use tokio::signal;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::collections::HashMap;
use tokio::sync::RwLock;

#[derive(Clone)]
pub struct ServerConfig {
    pub address: String,
    pub port: u16,
    pub max_players: u32,
    pub motd: String,
    pub online_mode: bool,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            address: "127.0.0.1".to_string(),
            port: 25565,
            max_players: 20,
            motd: "Minecraft Rust Server".to_string(),
            online_mode: false,
        }
    }
}

pub struct Server {
    config: ServerConfig,
    connection_count: AtomicU32,
    active_connections: Arc<RwLock<HashMap<u32, String>>>,
}

impl Server {
    pub fn new(config: ServerConfig) -> Self {
        Self {
            config,
            connection_count: AtomicU32::new(0),
            active_connections: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn start(&self) -> Result<()> {
        let bind_addr = format!("{}:{}", self.config.address, self.config.port);
        let listener = TcpListener::bind(&bind_addr).await?;
        
        println!("=== Minecraft Rust Server ===");
        println!("Listening on: {}", bind_addr);
        println!("Max players: {}", self.config.max_players);
        println!("MOTD: {}", self.config.motd);

        // Graceful shutdown handler
        let shutdown_signal = signal::ctrl_c();
        tokio::pin!(shutdown_signal);

        loop {
            tokio::select! {
                // Новое подключение
                result = listener.accept() => {
                    match result {
                        Ok((stream, addr)) => {
                            let current_connections = self.active_connections.read().await.len() as u32;
                            
                            if current_connections >= self.config.max_players {
                                println!("Connection from {} rejected: server full", addr);
                                drop(stream);
                                continue;
                            }

                            let connection_id = self.connection_count.fetch_add(1, Ordering::SeqCst) + 1;
                            println!("New connection #{} from {}", connection_id, addr);

                            let active_connections = Arc::clone(&self.active_connections);
                            tokio::spawn(async move {
                                // Добавляем в список активных соединений
                                active_connections.write().await.insert(connection_id, addr.to_string());

                                // Обрабатываем клиента
                                if let Err(e) = handle_client(stream, connection_id).await {
                                    println!("Client {} error: {}", connection_id, e);
                                }

                                // Удаляем из списка активных соединений
                                active_connections.write().await.remove(&connection_id);
                                println!("Client {} disconnected", connection_id);
                            });
                        }
                        Err(e) => {
                            println!("Error accepting connection: {}", e);
                        }
                    }
                }
                
                // Graceful shutdown
                _ = &mut shutdown_signal => {
                    println!("\nReceived shutdown signal, stopping server...");
                    break;
                }
            }
        }

        println!("Server stopped");
        Ok(())
    }

    pub async fn get_server_status(&self) -> ServerStatus {
        let active_connections = self.active_connections.read().await;
        ServerStatus {
            online_players: active_connections.len() as u32,
            max_players: self.config.max_players,
            motd: self.config.motd.clone(),
            version: "1.12.2".to_string(),
            protocol: 340,
        }
    }
}

#[derive(Debug)]
pub struct ServerStatus {
    pub online_players: u32,
    pub max_players: u32,
    pub motd: String,
    pub version: String,
    pub protocol: i32,
}

#[tokio::main]
async fn main() -> Result<()> {
    // Загружаем конфигурацию (в реальном сервере из файла)
    let config = ServerConfig::default();
    
    // Создаем и запускаем сервер
    let server = Server::new(config);
    server.start().await
}
```

5. Плагины и модули:
   - Система загрузки плагинов
   - API для расширений
   - Хуки событий

6. Безопасность:
   - Rate limiting
   - IP фильтрация
   - DDoS защита

7. Производительность:
   - Асинхронная обработка
   - Пулы потоков
   - Оптимизация памяти

8. Интеграция:
   - Web API для управления
   - Интеграция с базами данных
   - Метрики и мониторинг
*/