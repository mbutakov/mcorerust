// play.rs - Обработка состояния Play
// Основное игровое состояние, где происходит вся игровая логика

use crate::network::packet::{serverbound, clientbound};
use crate::{log_gameplay, utils::LogLevel};
use std::io::Result;

/// Обработчик состояния Play
/// В этом состоянии происходит основная игровая логика
pub struct PlayHandler {
    /// ID сущности игрока
    pub entity_id: i32,
    /// Имя игрока
    pub username: String,
    /// UUID игрока
    pub uuid: String,
    /// Последний keep alive ID
    pub last_keep_alive_id: i64, // Изменено на i64 для Long
}

impl PlayHandler {
    /// Создает новый обработчик Play состояния
    pub fn new(entity_id: i32, username: String, uuid: String) -> Self {
        log_gameplay!(LogLevel::Info, "Создание обработчика Play для игрока: {} (Entity ID: {})", username, entity_id);
        
        Self {
            entity_id,
            username,
            uuid,
            last_keep_alive_id: 0i64, // Изменено на i64
        }
    }

    /// Обрабатывает Keep Alive пакет от клиента
    /// Возвращает Keep Alive ответ с тем же ID
    pub fn handle_keep_alive(&mut self, keep_alive: &serverbound::KeepAlive) -> Result<clientbound::KeepAlive> {
        log_gameplay!(LogLevel::Debug, "Обработка Keep Alive от {}: ID {}", self.username, keep_alive.keep_alive_id);

        // Проверяем, что это ответ на наш последний keep alive
        if keep_alive.keep_alive_id != self.last_keep_alive_id {
            log_gameplay!(LogLevel::Warn, "Несоответствие Keep Alive ID для {}. Ожидался: {}, Получен: {}", 
                self.username, self.last_keep_alive_id, keep_alive.keep_alive_id);
        }

        // Генерируем новый keep alive ID
        self.last_keep_alive_id = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64; // Изменено на i64

        log_gameplay!(LogLevel::Debug, "Сгенерирован новый Keep Alive ID для {}: {}", self.username, self.last_keep_alive_id);

        Ok(clientbound::KeepAlive {
            keep_alive_id: self.last_keep_alive_id,
        })
    }

    /// Обрабатывает неизвестные пакеты в Play состоянии
    pub fn handle_unknown_packet(&self, packet_id: i32) -> Result<()> {
        log_gameplay!(LogLevel::Warn, "Получен неизвестный пакет в состоянии Play от {}: ID 0x{:02X}", 
            self.username, packet_id);
        
        // В минимальной реализации просто игнорируем неизвестные пакеты
        // В полной реализации здесь была бы обработка всех игровых пакетов
        Ok(())
    }

    /// Создает начальные пакеты для входа игрока в мир
    pub fn create_initial_packets(&self) -> Vec<Box<dyn crate::network::packet::Packet>> {
        log_gameplay!(LogLevel::Info, "Создание начальных пакетов для входа игрока {} в мир", self.username);
        
        let mut packets: Vec<Box<dyn crate::network::packet::Packet>> = Vec::new();
        
        // [Clientbound] Join Game - информация о мире и игроке
        let join_game = clientbound::JoinGame {
            entity_id: self.entity_id,
            gamemode: 1,      // Survival mode
            dimension: 0,     // Overworld
            difficulty: 0,    // Peaceful
            max_players: 20,  // Максимальное количество игроков
            level_type: "default".to_string(), // Тип мира
            reduced_debug_info: false, // Полная отладочная информация
        };
        
        packets.push(Box::new(join_game) as Box<dyn crate::network::packet::Packet>);
        log_gameplay!(LogLevel::Debug, "Добавлен пакет Join Game для игрока {}", self.username);
        
        // [Clientbound] Player Position and Look - начальная позиция игрока
        let position = clientbound::PlayerPositionAndLook {
            x: 0.0,
            y: 64.0,  // Стандартная высота спавна
            z: 0.0,
            yaw: 0.0,
            pitch: 0.0,
            flags: 0,     // Абсолютные координаты
            teleport_id: 1, // ID телепортации
        };
        
        packets.push(Box::new(position) as Box<dyn crate::network::packet::Packet>);
        log_gameplay!(LogLevel::Debug, "Добавлен пакет Player Position and Look для игрока {}", self.username);
        
        log_gameplay!(LogLevel::Info, "Создано {} начальных пакетов для игрока {}", packets.len(), self.username);
        packets
    }

    /// Генерирует Keep Alive пакет для отправки клиенту
    pub fn generate_keep_alive(&mut self) -> clientbound::KeepAlive {
        self.last_keep_alive_id = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64; // Изменено на i64

        println!("Generating Keep Alive for {}: ID {}", self.username, self.last_keep_alive_id);

        clientbound::KeepAlive {
            keep_alive_id: self.last_keep_alive_id,
        }
    }

    /// Проверяет, нужно ли отправить Keep Alive
    pub fn should_send_keep_alive(&self, last_keep_alive_time: std::time::Instant) -> bool {
        // Отправляем keep alive каждые 20 секунд
        last_keep_alive_time.elapsed().as_secs() >= 20
    }

    /// Получает информацию об игроке
    pub fn get_player_info(&self) -> PlayerInfo {
        PlayerInfo {
            entity_id: self.entity_id,
            username: self.username.clone(),
            uuid: self.uuid.clone(),
        }
    }
}

/// Информация об игроке
#[derive(Debug, Clone)]
pub struct PlayerInfo {
    pub entity_id: i32,
    pub username: String,
    pub uuid: String,
}

/// Позиция игрока в мире
#[derive(Debug, Clone)]
pub struct PlayerPosition {
    pub x: f64,
    pub y: f64,
    pub z: f64,
    pub yaw: f32,
    pub pitch: f32,
    pub on_ground: bool,
}

impl Default for PlayerPosition {
    fn default() -> Self {
        Self {
            x: 0.0,
            y: 64.0,
            z: 0.0,
            yaw: 0.0,
            pitch: 0.0,
            on_ground: true,
        }
    }
}

// ============================================================================
// РАСШИРЕНИЕ ФУНКЦИОНАЛЬНОСТИ
// ============================================================================

/*
Для расширения функциональности play.rs:

1. Обработка движения игрока:
   - Player Position пакеты
   - Player Position and Look пакеты
   - Player Look пакеты
   - Валидация движения и анти-чит

2. Чат система:
   - Chat Message пакеты
   - Команды сервера
   - Фильтрация сообщений

3. Инвентарь и предметы:
   - Window Click пакеты
   - Creative Inventory Action
   - Held Item Change

4. Взаимодействие с миром:
   - Player Digging пакеты
   - Player Block Placement
   - Use Entity пакеты

5. Мир и чанки:
   - Отправка чанков клиенту
   - Обновления блоков
   - Освещение

Пример расширенного обработчика:

```rust
use std::collections::HashMap;

pub struct ExtendedPlayHandler {
    pub entity_id: i32,
    pub username: String,
    pub uuid: String,
    pub position: PlayerPosition,
    pub last_keep_alive_id: i64,
    pub last_keep_alive_time: std::time::Instant,
    pub loaded_chunks: HashSet<(i32, i32)>,
    pub inventory: PlayerInventory,
}

impl ExtendedPlayHandler {
    pub fn handle_player_position(&mut self, position: &serverbound::PlayerPosition) -> Result<()> {
        // Валидируем движение
        let distance = ((position.x - self.position.x).powi(2) + 
                       (position.y - self.position.y).powi(2) + 
                       (position.z - self.position.z).powi(2)).sqrt();
        
        if distance > 10.0 {
            println!("Warning: Player {} moved too far: {}", self.username, distance);
            // В реальном сервере здесь была бы проверка на читы
        }

        // Обновляем позицию
        self.position.x = position.x;
        self.position.y = position.y;
        self.position.z = position.z;
        self.position.on_ground = position.on_ground;

        println!("Player {} moved to ({:.2}, {:.2}, {:.2})", 
            self.username, position.x, position.y, position.z);

        Ok(())
    }

    pub fn handle_chat_message(&self, message: &serverbound::ChatMessage) -> Result<Option<clientbound::ChatMessage>> {
        println!("Chat from {}: {}", self.username, message.message);

        // Проверяем на команды
        if message.message.starts_with('/') {
            return self.handle_command(&message.message[1..]);
        }

        // Обычное сообщение чата
        let chat_response = clientbound::ChatMessage {
            json_data: format!("{{\"text\":\"<{}> {}\"}}", self.username, message.message),
            position: 0, // Chat
        };

        Ok(Some(chat_response))
    }

    fn handle_command(&self, command: &str) -> Result<Option<clientbound::ChatMessage>> {
        let parts: Vec<&str> = command.split_whitespace().collect();
        
        match parts.get(0) {
            Some(&"help") => {
                let help_message = clientbound::ChatMessage {
                    json_data: "{\"text\":\"Available commands: /help, /time, /gamemode\"}".to_string(),
                    position: 0,
                };
                Ok(Some(help_message))
            }
            Some(&"time") => {
                let time_message = clientbound::ChatMessage {
                    json_data: "{\"text\":\"Current time: Day\"}".to_string(),
                    position: 0,
                };
                Ok(Some(time_message))
            }
            _ => {
                let error_message = clientbound::ChatMessage {
                    json_data: "{\"text\":\"Unknown command\",\"color\":\"red\"}".to_string(),
                    position: 0,
                };
                Ok(Some(error_message))
            }
        }
    }

    pub fn get_nearby_chunks(&self) -> Vec<(i32, i32)> {
        let chunk_x = (self.position.x / 16.0) as i32;
        let chunk_z = (self.position.z / 16.0) as i32;
        let render_distance = 8;

        let mut chunks = Vec::new();
        for x in (chunk_x - render_distance)..(chunk_x + render_distance) {
            for z in (chunk_z - render_distance)..(chunk_z + render_distance) {
                chunks.push((x, z));
            }
        }
        chunks
    }
}

#[derive(Debug, Clone)]
pub struct PlayerInventory {
    pub slots: [Option<ItemStack>; 36], // Основной инвентарь
    pub hotbar_slot: u8,
}

#[derive(Debug, Clone)]
pub struct ItemStack {
    pub item_id: i32,
    pub count: u8,
    pub damage: i16,
    pub nbt: Option<String>,
}
```

6. События и хуки:
   - Система событий для плагинов
   - Хуки на действия игрока
   - Интеграция с другими системами

7. Производительность:
   - Оптимизация обработки пакетов
   - Кеширование часто используемых данных
   - Асинхронная обработка тяжелых операций

8. Безопасность:
   - Валидация всех входящих данных
   - Анти-чит системы
   - Rate limiting для действий игрока
*/