// login.rs - Обработка состояния Login
// Состояние для аутентификации игрока и входа в игру

use crate::network::packet::{serverbound, clientbound};
use std::io::Result;

/// Обработчик состояния Login
/// В этом состоянии происходит аутентификация игрока и переход в игровое состояние
pub struct LoginHandler;

impl LoginHandler {
    /// Обрабатывает пакет Login Start
    pub fn handle_login_start(&self, login_start: &serverbound::LoginStart) -> std::result::Result<(clientbound::LoginSuccess, clientbound::JoinGame, clientbound::PlayerPositionAndLook), Box<dyn std::error::Error>> {
        // Валидация имени пользователя
        Self::validate_username(&login_start.username)?;
        
        // Генерируем offline UUID
        let uuid_string = Self::generate_offline_uuid(&login_start.username);
        println!("Generated offline UUID: {} for user: {}", uuid_string, login_start.username);
        
        // Парсим UUID в байты
        let uuid_bytes = Self::parse_uuid_string(&uuid_string);
        let login_success = clientbound::LoginSuccess {
            uuid: uuid_bytes,
            username: login_start.username.clone(),
        };
        
        println!("Sending Login Success for user: {}", login_start.username);
        
        // Создаем пакеты для входа в игру
        let join_game = Self::create_join_game(1);
        let player_position = Self::create_player_position_and_look();
        
        Ok((login_success, join_game, player_position))
    }

    /// Валидирует имя пользователя согласно правилам Minecraft
    pub fn validate_username(username: &str) -> Result<()> {
        // Проверяем длину имени
        if username.len() < 3 || username.len() > 16 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Username length must be between 3 and 16 characters, got: {}", username.len())
            ));
        }

        // Проверяем допустимые символы (только буквы, цифры и подчеркивания)
        if !username.chars().all(|c| c.is_alphanumeric() || c == '_') {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "Username contains invalid characters. Only letters, numbers and underscores are allowed"
            ));
        }

        // Проверяем, что имя не начинается с цифры
        if username.chars().next().unwrap_or('_').is_ascii_digit() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "Username cannot start with a digit"
            ));
        }

        println!("Username validation passed for: {}", username);
        Ok(())
    }

    /// Генерирует offline UUID на основе имени пользователя
    /// Использует MD5 хеширование для совместимости с Minecraft
    fn generate_offline_uuid(username: &str) -> String {
        crate::network::md5::generate_offline_uuid(username)
    }
    
    /// Парсит UUID строку в массив байтов
    fn parse_uuid_string(uuid_str: &str) -> [u8; 16] {
        let clean = uuid_str.replace("-", "");
        let mut bytes = [0u8; 16];
        
        for i in 0..16 {
            let hex_str = &clean[i*2..i*2+2];
            bytes[i] = u8::from_str_radix(hex_str, 16).unwrap_or(0);
        }
        
        bytes
    }

    /// Создает Join Game пакет для входа игрока в мир
    pub fn create_join_game(entity_id: i32) -> clientbound::JoinGame {
        println!("Creating Join Game packet for entity ID: {}", entity_id);

        clientbound::JoinGame {
            entity_id,
            gamemode: 0,        // Survival mode
            dimension: 0,       // Overworld
            difficulty: 0,      // Peaceful
            max_players: 20,    // Максимум игроков
            level_type: "default".to_string(), // Тип мира
            reduced_debug_info: false, // Полная отладочная информация
        }
    }

    /// Создает Player Position and Look пакет для размещения игрока в мире
    pub fn create_player_position_and_look() -> clientbound::PlayerPositionAndLook {
        println!("Creating Player Position and Look packet - spawning at (0, 64, 0)");

        clientbound::PlayerPositionAndLook {
            x: 0.0,           // X координата
            y: 64.0,          // Y координата (над землей)
            z: 0.0,           // Z координата
            yaw: 0.0,         // Поворот по горизонтали
            pitch: 0.0,       // Поворот по вертикали
            flags: 0,         // Флаги (все абсолютные координаты)
            teleport_id: 1,   // ID телепортации
        }
    }

    /// Проверяет, не занято ли имя пользователя (заглушка для будущего расширения)
    pub fn is_username_available(username: &str) -> bool {
        // В реальном сервере здесь была бы проверка базы данных
        // Пока что считаем, что все имена доступны
        println!("Checking username availability for: {} (always available in offline mode)", username);
        true
    }
}

// ============================================================================
// РАСШИРЕНИЕ ФУНКЦИОНАЛЬНОСТИ
// ============================================================================

/*
Для расширения функциональности login.rs:

1. Настоящая аутентификация:
   - Интеграция с Mojang API для online режима
   - Проверка подлинности токенов
   - Кеширование результатов аутентификации

2. База данных игроков:
   - Сохранение информации об игроках
   - История входов в систему
   - Бан-лист и белый список

3. Улучшенная генерация UUID:
   - Реализация настоящего MD5 хеширования
   - Поддержка разных алгоритмов генерации UUID
   - Совместимость с другими серверами

4. Безопасность:
   - Rate limiting для попыток входа
   - Защита от брутфорса
   - Логирование подозрительной активности

Пример расширенного обработчика с базой данных:

```rust
use std::collections::HashMap;

pub struct ExtendedLoginHandler {
    player_database: HashMap<String, PlayerInfo>,
    banned_players: HashSet<String>,
    whitelist: Option<HashSet<String>>,
}

#[derive(Clone)]
pub struct PlayerInfo {
    pub uuid: String,
    pub last_login: std::time::SystemTime,
    pub login_count: u32,
}

impl ExtendedLoginHandler {
    pub fn new() -> Self {
        Self {
            player_database: HashMap::new(),
            banned_players: HashSet::new(),
            whitelist: None,
        }
    }

    pub fn handle_login_start_extended(&mut self, login_start: &serverbound::LoginStart) -> Result<(clientbound::LoginSuccess, String)> {
        // Проверяем бан
        if self.banned_players.contains(&login_start.name) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "Player is banned"
            ));
        }

        // Проверяем белый список
        if let Some(ref whitelist) = self.whitelist {
            if !whitelist.contains(&login_start.name) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "Player not in whitelist"
                ));
            }
        }

        // Валидируем имя
        Self::validate_username(&login_start.name)?;

        // Получаем или создаем информацию об игроке
        let uuid = if let Some(player_info) = self.player_database.get_mut(&login_start.name) {
            player_info.last_login = std::time::SystemTime::now();
            player_info.login_count += 1;
            player_info.uuid.clone()
        } else {
            let uuid = Self::generate_offline_uuid(&login_start.name);
            self.player_database.insert(login_start.name.clone(), PlayerInfo {
                uuid: uuid.clone(),
                last_login: std::time::SystemTime::now(),
                login_count: 1,
            });
            uuid
        };

        let login_success = clientbound::LoginSuccess {
            uuid: uuid.clone(),
            username: login_start.name.clone(),
        };

        Ok((login_success, uuid))
    }

    pub fn ban_player(&mut self, username: &str) {
        self.banned_players.insert(username.to_string());
    }

    pub fn unban_player(&mut self, username: &str) {
        self.banned_players.remove(username);
    }

    pub fn set_whitelist(&mut self, whitelist: Option<HashSet<String>>) {
        self.whitelist = whitelist;
    }
}
```

5. Настройки спавна:
   - Кастомные координаты спавна
   - Разные миры для разных игроков
   - Сохранение последней позиции игрока

6. Интеграция с плагинами:
   - События входа в систему
   - Хуки для модификации процесса входа
   - API для других модулей
*/