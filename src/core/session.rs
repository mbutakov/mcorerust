// core/session.rs - Управление сессиями игроков
// Содержит SessionManager для отслеживания подключенных игроков

use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH, Instant};
use tokio::sync::RwLock;
use uuid::Uuid;

use crate::network::connection::ClientConnection;
use crate::{log_core, utils::LogLevel};

/// Позиция игрока в мире
#[derive(Debug, Clone, Copy)]
pub struct Position {
    pub x: f64,
    pub y: f64,
    pub z: f64,
}

impl Position {
    pub fn new(x: f64, y: f64, z: f64) -> Self {
        Self { x, y, z }
    }
}

impl Default for Position {
    fn default() -> Self {
        Self::new(0.0, 64.0, 0.0)
    }
}

/// Сессия игрока
#[derive(Debug)]
pub struct PlayerSession {
    pub uuid: Uuid,
    pub username: String,
    pub position: Position,
    pub connected_at: u64,
    pub last_activity: u64,
    pub entity_id: i32,
}

impl PlayerSession {
    pub fn new(
        uuid: Uuid,
        username: String,
        position: Position,
        entity_id: i32,
    ) -> Self {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        Self {
            uuid,
            username,
            position,
            connected_at: now,
            last_activity: now,
            entity_id,
        }
    }

    /// Обновляет время последней активности
    pub fn update_activity(&mut self) {
        self.last_activity = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
    }

    /// Обновляет позицию игрока
    pub fn update_position(&mut self, position: Position) {
        self.position = position;
        self.update_activity();
    }
}

impl Clone for PlayerSession {
    fn clone(&self) -> Self {
        Self {
            uuid: self.uuid,
            username: self.username.clone(),
            position: self.position,
            connected_at: self.connected_at,
            last_activity: self.last_activity,
            entity_id: self.entity_id,
        }
    }
}

/// Менеджер сессий игроков
#[derive(Debug)]
pub struct SessionManager {
    sessions: RwLock<HashMap<Uuid, PlayerSession>>,
    username_to_uuid: RwLock<HashMap<String, Uuid>>,
}

impl SessionManager {
    pub fn new() -> Self {
        log_core!(LogLevel::Info, "Инициализация SessionManager in file session.rs");
        Self {
            sessions: RwLock::new(HashMap::new()),
            username_to_uuid: RwLock::new(HashMap::new()),
        }
    }

    

    /// Добавляет новую сессию игрока или обновляет существующую
 pub async fn add_session(
    &self,
    uuid: Uuid,
    username: String,
) -> Result<(), String> {
    {
        // === Область действия локов ограничена блоком ===
        let mut sessions = self.sessions.write().await;
        let mut username_map = self.username_to_uuid.write().await;

        if let Some(existing_session) = sessions.get_mut(&uuid) {
            if existing_session.username != username {
                username_map.remove(&existing_session.username);
                existing_session.username = username.clone();
                username_map.insert(username.clone(), uuid);
            }
            existing_session.update_activity();
            log_core!(LogLevel::Info, "Обновлена сессия для игрока {} (UUID: {})", username, uuid);
        } else {
            let entity_id = sessions.len() as i32 + 1;
            let session = PlayerSession::new(uuid, username.clone(), Position::default(), entity_id);
            sessions.insert(uuid, session);
            username_map.insert(username.clone(), uuid);
            log_core!(LogLevel::Info, "Создана новая сессия для игрока {} (UUID: {})", username, uuid);
        }
    } // <- локи отпускаются ЗДЕСЬ

    // теперь можно безопасно вызвать лог без блокировки
    self.log_session_count().await;
    Ok(())
}

    /// Удаляет сессию игрока
    pub async fn remove_session(&self, uuid: &Uuid) -> Option<PlayerSession> {
        let mut sessions = self.sessions.write().await;
        let mut username_map = self.username_to_uuid.write().await;

        if let Some(session) = sessions.remove(uuid) {
            username_map.remove(&session.username);
            log_core!(LogLevel::Info, "Удалена сессия игрока: {} ({})", session.username, uuid);
            self.log_session_count().await;

            // Отправляем событие отключения игрока
        

            Some(session)
        } else {
            log_core!(LogLevel::Info, "Попытка удалить несуществующую сессию: {}", uuid);
            None
        }
    }

    /// Получает сессию игрока по UUID
    pub async fn get_session(&self, uuid: &Uuid) -> Option<PlayerSession> {
        let sessions = self.sessions.read().await;
        sessions.get(uuid).cloned()
    }

    /// Получает сессию игрока по имени пользователя
    pub async fn get_session_by_username(&self, username: &str) -> Option<PlayerSession> {
        let username_map = self.username_to_uuid.read().await;
        if let Some(uuid) = username_map.get(username) {
            self.get_session(uuid).await
        } else {
            None
        }
    }

    /// Получает количество активных игроков
    pub async fn get_player_count(&self) -> usize {
        let sessions = self.sessions.read().await;
        let count = sessions.len();
        log_core!(LogLevel::Debug, "Текущее количество активных сессий: {}", count);
        count
    }

    /// Получает список всех активных сессий
    pub async fn get_all_sessions(&self) -> Vec<PlayerSession> {
        let sessions = self.sessions.read().await;
        sessions.values().cloned().collect()
    }

    /// Проверяет, подключен ли игрок
    pub async fn is_player_online(&self, uuid: &Uuid) -> bool {
        let sessions = self.sessions.read().await;
        sessions.contains_key(uuid)
    }

    /// Получает позицию игрока
    pub async fn get_player_position(&self, uuid: &Uuid) -> Option<Position> {
        let sessions = self.sessions.read().await;
        sessions.get(uuid).map(|session| session.position)
    }

    /// Обновляет позицию игрока
    pub async fn update_player_position(&self, uuid: &Uuid, position: Position) -> bool {
        let mut sessions = self.sessions.write().await;
        if let Some(session) = sessions.get_mut(uuid) {
            session.update_position(position);
            log_core!(LogLevel::Debug, "Обновлена позиция игрока {}: {:?}", session.username, position);
            true
        } else {
            log_core!(LogLevel::Warn, "Попытка обновить позицию несуществующего игрока: {}", uuid);
            false
        }
    }

    /// Очищает неактивные сессии (старше указанного времени в секундах)
    pub async fn cleanup_inactive_sessions(&self, max_inactive_seconds: u64) {
        let current_time = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();

        let mut sessions = self.sessions.write().await;
        let mut username_map = self.username_to_uuid.write().await;
        let mut to_remove = Vec::new();

        for (uuid, session) in sessions.iter() {
            if current_time - session.last_activity > max_inactive_seconds {
                to_remove.push(*uuid);
            }
        }

        for uuid in to_remove {
            if let Some(session) = sessions.remove(&uuid) {
                username_map.remove(&session.username);
                log_core!(LogLevel::Info, "Удалена неактивная сессия: {} ({})", session.username, uuid);
            }
        }

        if !sessions.is_empty() {
            self.log_session_count().await;
        }
    }

    /// Логирует текущее количество сессий
    async fn log_session_count(&self) {
        let sessions = self.sessions.read().await;
        let count = sessions.len();
        log_core!(LogLevel::Debug, "Активных сессий: {}", count);
    }
}

impl Default for SessionManager {
    fn default() -> Self {
        Self::new()
    }
}