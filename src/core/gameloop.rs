// core/gameloop.rs

use std::sync::Arc;
use tokio::sync::broadcast;
use tokio::time::{interval, Duration};
use crate::core::events::{EventBus, Event};
use crate::core::session::SessionManager;
use crate::network::packet::clientbound;
use crate::{log_core, utils::LogLevel};

/// Константы для GameLoop
const GAMELOOP_TPS: u64 = 150;
const GAMELOOP_TICK_DURATION: Duration = Duration::from_millis(1000 / GAMELOOP_TPS); // ~6.66ms

pub struct GameLoop {
    event_bus: Arc<EventBus>,
    receiver: broadcast::Receiver<Event>,
    session_manager: Arc<SessionManager>,
    // Канал для отправки сообщений чата всем клиентам
    chat_sender: broadcast::Sender<ChatBroadcast>,
}

/// Структура для рассылки сообщений чата
#[derive(Debug, Clone)]
pub struct ChatBroadcast {
    pub username: String,
    pub message: String,
    pub json_data: String,
}

impl GameLoop {
    pub fn new(event_bus: Arc<EventBus>, session_manager: Arc<SessionManager>) -> (Self, broadcast::Receiver<ChatBroadcast>) {
        let receiver = event_bus.subscribe();
        let (chat_sender, chat_receiver) = broadcast::channel(100);
        
        log_core!(LogLevel::Info, "GameLoop создан и подписан на EventBus");
        
        let gameloop = Self {
            event_bus,
            receiver,
            session_manager,
            chat_sender,
        };
        
        (gameloop, chat_receiver)
    }

    /// Возвращает клон chat_sender для создания новых подписчиков
    pub fn get_chat_sender(&self) -> broadcast::Sender<ChatBroadcast> {
        self.chat_sender.clone()
    }

    pub async fn run(&mut self) {
        log_core!(LogLevel::Info, "Запуск GameLoop с частотой {} TPS...", GAMELOOP_TPS);
        
        // Создаем интервал для тиков GameLoop
        let mut tick_interval = interval(GAMELOOP_TICK_DURATION);
        let mut tick_counter = 0u64;
        
        loop {
            // Ждем следующий тик строго по интервалу
            tick_interval.tick().await;
            tick_counter += 1;
            
            // Обрабатываем все накопленные события внутри тика
            self.process_all_events().await;
            
            // Выполняем логику тика
            self.handle_tick(tick_counter).await;
        }
    }
    
    /// Обрабатывает все накопленные события из EventBus без блокировки
    async fn process_all_events(&mut self) {
        let mut events_processed = 0;
        
        // Обрабатываем все доступные события через try_recv()
        loop {
            match self.receiver.try_recv() {
                Ok(event) => {
                    self.handle_event(event).await;
                    events_processed += 1;
                }
                Err(broadcast::error::TryRecvError::Empty) => {
                    // Нет больше событий - это нормально
                    break;
                }
                Err(broadcast::error::TryRecvError::Closed) => {
                    log_core!(LogLevel::Warn, "EventBus закрыт, завершение GameLoop");
                    // Можно установить флаг для завершения основного цикла
                    break;
                }
                Err(broadcast::error::TryRecvError::Lagged(skipped)) => {
                    log_core!(LogLevel::Warn, "GameLoop отстал на {} событий, продолжаем обработку", skipped);
                    // Продолжаем обработку оставшихся событий
                    continue;
                }
            }
        }
        
        // Логируем если обработали много событий за один тик
        if events_processed > 10 {
            log_core!(LogLevel::Debug, "Обработано {} событий за один тик", events_processed);
        }
    }
    
    /// Обрабатывает тик GameLoop
    async fn handle_tick(&self, tick: u64) {
        // Логируем каждый 150-й тик (раз в секунду)
        if tick % GAMELOOP_TPS == 0 {
            log_core!(LogLevel::Debug, "GameLoop тик #{} ({}с работы)", tick, tick / GAMELOOP_TPS);
        }
        
        // Здесь можно добавить регулярные задачи GameLoop:
        // - Обновление состояния мира
        // - Проверка таймаутов
        // - Периодические задачи
        // - Сборка мусора
    }

    async fn handle_event(&self, event: Event) {
        match event {
            Event::PlayerMove { uuid, x, y, z, yaw, pitch } => {
                self.handle_player_move(uuid, x, y, z, yaw, pitch).await;
            }
            Event::PlayerJoin { uuid, username } => {
                log_core!(LogLevel::Info, "Игрок {} ({:?}) присоединился к игре", username, uuid);
                
                // Отправляем сообщение в чат о входе игрока
                let join_message = format!("§e{} присоединился к игре", username);
                let chat_broadcast = ChatBroadcast {
                    username: "Сервер".to_string(),
                    message: join_message.clone(),
                    json_data: format!(r#"{{"text":"{}","color":"yellow"}}"#, join_message),
                };
                
                if let Err(e) = self.chat_sender.send(chat_broadcast) {
                    log_core!(LogLevel::Warn, "Не удалось отправить сообщение о входе игрока: {}", e);
                }
            }
            Event::PlayerLeave { uuid, username } => {
                log_core!(LogLevel::Info, "Игрок {} ({:?}) покинул игру", username, uuid);
            }
            Event::KeepAlive { uuid, keep_alive_id } => {
                log_core!(LogLevel::Debug, "KeepAlive от игрока {:?}: ID {}", uuid, keep_alive_id);
            }
            Event::PlayerChat { uuid, username, message } => {
                self.handle_player_chat(uuid, username, message).await;
            }
        }
    }

    async fn handle_player_move(&self, uuid: [u8; 16], x: f64, y: f64, z: f64, yaw: f32, pitch: f32) {
        log_core!(LogLevel::Debug, 
            "Обработка движения игрока {:?}: позиция ({:.2}, {:.2}, {:.2}), поворот ({:.1}°, {:.1}°)", 
            uuid, x, y, z, yaw, pitch
        );

        // Здесь будет минимальная логика обработки движения
        // Пока что просто логируем событие
        
        // В будущем здесь можно добавить:
        // - Валидацию движения
        // - Обновление позиции игрока в мире
        // - Отправку обновлений другим игрокам
        // - Проверку коллизий
        // - Обработку чанков
    }

    async fn handle_player_chat(&self, uuid: [u8; 16], username: String, message: String) {
        log_core!(LogLevel::Info, "Обработка чата от {} ({:?}): {}", username, uuid, message);
        
        // Создаем JSON для сообщения чата в формате Minecraft
        let json_data = format!(
            r#"{{"text":"<{}> {}","color":"white"}}"#,
            username, message
        );
        
        // Создаем структуру для рассылки
        let chat_broadcast = ChatBroadcast {
            username: username.clone(),
            message: message.clone(),
            json_data,
        };
        
        // Отправляем сообщение всем подключенным клиентам через broadcast канал
        match self.chat_sender.send(chat_broadcast) {
            Ok(receiver_count) => {
                log_core!(LogLevel::Info, "Сообщение чата от {} отправлено {} клиентам", username, receiver_count);
            }
            Err(_) => {
                log_core!(LogLevel::Warn, "Не удалось отправить сообщение чата - нет активных получателей");
            }
        }
    }
}