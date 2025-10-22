// mod.rs - Главный модуль сетевой подсистемы
// Объединяет все компоненты сетевого протокола Minecraft

/// Модуль для работы с VarInt и другими типами данных протокола
pub mod varint;

/// Модуль с определениями пакетов и их сериализацией/десериализацией
pub mod packet;

/// Модуль для управления TCP соединениями и состояниями протокола
pub mod connection;

/// MD5 хеширование для offline UUID
pub mod md5;

/// Модули для обработки различных состояний протокола
pub mod states {
    /// Обработка состояния Handshake
    pub mod handshake;
    
    /// Обработка состояния Status (ping/pong)
    pub mod status;
    
    /// Обработка состояния Login (аутентификация)
    pub mod login;
    
    /// Обработка состояния Play (основная игровая логика)
    pub mod play;
}

// Реэкспорт основных типов для удобства использования
pub use packet::{ConnectionState, Packet};
pub use connection::ClientConnection;

// Реэкспорт функций VarInt для внешнего использования
pub use varint::{
    read_varint, write_varint,
    read_string, write_string,
    read_uuid, write_uuid,
    read_i32, write_i32,
    read_i64, write_i64,
    read_f32, write_f32,
    read_f64, write_f64,
    read_bool, write_bool,
    read_u8, write_u8,
};

// ============================================================================
// ПУБЛИЧНЫЙ API МОДУЛЯ
// ============================================================================

/// Версия протокола Minecraft, которую поддерживает сервер
pub const PROTOCOL_VERSION: i32 = 340;

/// Версия игры Minecraft
pub const GAME_VERSION: &str = "1.12.2";

/// Максимальная длина пакета в байтах
pub const MAX_PACKET_SIZE: usize = 2097151; // 2^21 - 1

/// Максимальная длина строки в пакете
pub const MAX_STRING_LENGTH: usize = 32767;

/// Проверяет, поддерживается ли версия протокола
pub fn is_protocol_supported(protocol_version: i32) -> bool {
    protocol_version == PROTOCOL_VERSION
}

/// Возвращает информацию о поддерживаемой версии
pub fn get_version_info() -> (i32, &'static str) {
    (PROTOCOL_VERSION, GAME_VERSION)
}

// ============================================================================
// РАСШИРЕНИЕ ФУНКЦИОНАЛЬНОСТИ
// ============================================================================

/*
Для расширения функциональности network/mod.rs:

1. Версионность протокола:
   - Поддержка множественных версий протокола
   - Автоматическое определение версии клиента
   - Совместимость между версиями

2. Конфигурация сети:
   - Настройки таймаутов
   - Размеры буферов
   - Параметры сжатия

3. Метрики и мониторинг:
   - Счетчики пакетов
   - Статистика производительности
   - Мониторинг соединений

4. Безопасность:
   - Валидация пакетов
   - Rate limiting
   - Защита от атак

Пример расширенного mod.rs:

```rust
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

/// Конфигурация сетевой подсистемы
#[derive(Debug, Clone)]
pub struct NetworkConfig {
    /// Максимальный размер пакета
    pub max_packet_size: usize,
    /// Таймаут чтения пакета (в миллисекундах)
    pub read_timeout_ms: u64,
    /// Таймаут записи пакета (в миллисекундах)
    pub write_timeout_ms: u64,
    /// Включить сжатие пакетов
    pub compression_enabled: bool,
    /// Порог сжатия (пакеты больше этого размера будут сжиматься)
    pub compression_threshold: usize,
}

impl Default for NetworkConfig {
    fn default() -> Self {
        Self {
            max_packet_size: MAX_PACKET_SIZE,
            read_timeout_ms: 30000,  // 30 секунд
            write_timeout_ms: 30000, // 30 секунд
            compression_enabled: false,
            compression_threshold: 256,
        }
    }
}

/// Менеджер сетевых соединений
pub struct NetworkManager {
    config: NetworkConfig,
    connections: Arc<RwLock<HashMap<u32, Arc<ClientConnection>>>>,
    metrics: Arc<RwLock<NetworkMetrics>>,
}

/// Метрики сетевой подсистемы
#[derive(Debug, Default)]
pub struct NetworkMetrics {
    /// Общее количество полученных пакетов
    pub packets_received: u64,
    /// Общее количество отправленных пакетов
    pub packets_sent: u64,
    /// Количество ошибок при обработке пакетов
    pub packet_errors: u64,
    /// Общее количество байт получено
    pub bytes_received: u64,
    /// Общее количество байт отправлено
    pub bytes_sent: u64,
    /// Активные соединения
    pub active_connections: u32,
}

impl NetworkManager {
    pub fn new(config: NetworkConfig) -> Self {
        Self {
            config,
            connections: Arc::new(RwLock::new(HashMap::new())),
            metrics: Arc::new(RwLock::new(NetworkMetrics::default())),
        }
    }

    pub async fn add_connection(&self, id: u32, connection: Arc<ClientConnection>) {
        self.connections.write().await.insert(id, connection);
        self.metrics.write().await.active_connections += 1;
    }

    pub async fn remove_connection(&self, id: u32) {
        if self.connections.write().await.remove(&id).is_some() {
            self.metrics.write().await.active_connections -= 1;
        }
    }

    pub async fn get_metrics(&self) -> NetworkMetrics {
        self.metrics.read().await.clone()
    }

    pub async fn broadcast_packet<P: Packet>(&self, packet: &P) -> Result<(), std::io::Error> {
        let connections = self.connections.read().await;
        for connection in connections.values() {
            // В реальной реализации здесь была бы отправка пакета
            // connection.send_packet(packet).await?;
        }
        Ok(())
    }
}

/// Поддерживаемые версии протокола
pub const SUPPORTED_PROTOCOLS: &[(i32, &str)] = &[
    (340, "1.12.2"),
    // Можно добавить другие версии
    // (393, "1.13"),
    // (477, "1.14"),
];

/// Проверяет, поддерживается ли версия протокола
pub fn is_protocol_supported_extended(protocol_version: i32) -> Option<&'static str> {
    SUPPORTED_PROTOCOLS
        .iter()
        .find(|(version, _)| *version == protocol_version)
        .map(|(_, game_version)| *game_version)
}

/// Получает список всех поддерживаемых версий
pub fn get_supported_versions() -> Vec<(i32, &'static str)> {
    SUPPORTED_PROTOCOLS.to_vec()
}
```

5. Плагины и расширения:
   - API для регистрации новых пакетов
   - Хуки на события сети
   - Middleware для обработки пакетов

6. Производительность:
   - Пулы объектов для пакетов
   - Асинхронная обработка
   - Оптимизация сериализации

7. Отладка и логирование:
   - Детальное логирование пакетов
   - Дамп сетевого трафика
   - Инструменты для анализа

8. Тестирование:
   - Моки для тестирования
   - Генераторы тестовых данных
   - Интеграционные тесты
*/