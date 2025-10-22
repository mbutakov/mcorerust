// status.rs - Обработка состояния Status
// Состояние для ping/pong запросов и получения информации о сервере

use crate::network::packet::{serverbound, clientbound};
use std::io::Result;

/// Обработчик состояния Status
/// В этом состоянии клиент может запросить информацию о сервере или выполнить ping
pub struct StatusHandler;

impl StatusHandler {
    /// Обрабатывает Status Request пакет
    /// Возвращает Status Response с информацией о сервере
    pub fn handle_status_request() -> Result<clientbound::StatusResponse> {
        println!("Processing Status Request - generating server info");

        // Создаем JSON ответ с информацией о сервере вручную
        let json_string = r#"{"version":{"name":"1.12.2","protocol":340},"players":{"max":20,"online":0,"sample":[]},"description":{"text":"Minecraft Rust Server 1.12.2"},"favicon":""}"#.to_string();
        println!("Sending Status Response: {}", json_string);

        Ok(clientbound::StatusResponse {
            json_response: json_string,
        })
    }

    /// Обрабатывает Status Ping пакет
    /// Возвращает Status Pong с тем же payload
    pub fn handle_status_ping(ping: &serverbound::StatusPing) -> Result<clientbound::StatusPong> {
        println!("Processing Status Ping with payload: {}", ping.payload);

        Ok(clientbound::StatusPong {
            payload: ping.payload,
        })
    }

    /// Создает базовую информацию о сервере
    pub fn create_server_info() -> String {
        r#"{"version":{"name":"1.12.2","protocol":340},"players":{"max":20,"online":0,"sample":[]},"description":{"text":"Minecraft Rust Server 1.12.2"}}"#.to_string()
    }

    /// Создает расширенную информацию о сервере с дополнительными полями
    pub fn create_extended_server_info(online_players: i32, max_players: i32, motd: &str) -> String {
        format!(
            r#"{{"version":{{"name":"1.12.2","protocol":340}},"players":{{"max":{},"online":{},"sample":[]}},"description":{{"text":"{}"}},"favicon":""}}"#,
            max_players, online_players, motd
        )
    }
}

// ============================================================================
// РАСШИРЕНИЕ ФУНКЦИОНАЛЬНОСТИ
// ============================================================================

/*
Для расширения функциональности status.rs:

1. Динамическая информация о сервере:
   - Отслеживание количества онлайн игроков
   - Показ списка игроков в sample
   - Обновление MOTD (Message of the Day)

2. Favicon поддержка:
   - Загрузка и кодирование favicon в base64
   - Кеширование favicon для производительности

3. Расширенная статистика:
   - Время работы сервера (uptime)
   - Версия сервера и дополнительные моды
   - Информация о производительности

4. Кастомизация ответов:
   - Разные ответы для разных версий клиентов
   - Локализация сообщений
   - Тематические MOTD

Пример расширенного обработчика:

```rust
pub struct ExtendedStatusHandler {
    online_players: i32,
    max_players: i32,
    motd: String,
    favicon: Option<String>,
    start_time: std::time::Instant,
}

impl ExtendedStatusHandler {
    pub fn new(max_players: i32, motd: String) -> Self {
        Self {
            online_players: 0,
            max_players,
            motd,
            favicon: None,
            start_time: std::time::Instant::now(),
        }
    }

    pub fn handle_status_request(&self) -> Result<clientbound::StatusResponse> {
        let uptime = self.start_time.elapsed().as_secs();
        
        let server_info = serde_json::json!({
            "version": {
                "name": "1.12.2",
                "protocol": 340
            },
            "players": {
                "max": self.max_players,
                "online": self.online_players,
                "sample": []
            },
            "description": {
                "text": format!("{} (Uptime: {}s)", self.motd, uptime)
            },
            "favicon": self.favicon.as_deref().unwrap_or("")
        });

        Ok(clientbound::StatusResponse {
            json_response: server_info.to_string(),
        })
    }

    pub fn set_online_players(&mut self, count: i32) {
        self.online_players = count;
    }

    pub fn set_favicon(&mut self, favicon_base64: String) {
        self.favicon = Some(format!("data:image/png;base64,{}", favicon_base64));
    }
}
```

5. Безопасность и производительность:
   - Rate limiting для status запросов
   - Кеширование ответов
   - Валидация входящих данных

6. Мониторинг:
   - Логирование всех status запросов
   - Сбор метрик о частоте пингов
   - Анализ источников запросов
*/