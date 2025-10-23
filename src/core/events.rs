// core/events.rs

use tokio::sync::broadcast;
use std::sync::atomic::{AtomicU64, Ordering};
use crate::{log_core, utils::LogLevel};

#[derive(Clone, Debug)]
pub enum Event {
    PlayerJoin { uuid: [u8;16], username: String },
    PlayerMove { uuid: [u8;16], x: f64, y: f64, z: f64, yaw: f32, pitch: f32 },
    KeepAlive { uuid: [u8;16], keep_alive_id: i64 },
    PlayerLeave { uuid: [u8;16], username: String },
    PlayerChat { uuid: [u8;16], username: String, message: String },
}

#[derive(Clone, Debug)]
pub struct EventBus {
    sender: broadcast::Sender<Event>,
    event_counter: std::sync::Arc<AtomicU64>,
    queue_size: std::sync::Arc<AtomicU64>,
}

impl EventBus {
    pub fn new(buffer: usize) -> Self {
        let (sender, _) = broadcast::channel(buffer);
        log_core!(LogLevel::Info, "EventBus инициализирован с буфером размером: {}", buffer);
        
        Self { 
            sender,
            event_counter: std::sync::Arc::new(AtomicU64::new(0)),
            queue_size: std::sync::Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Event> {
        let receiver = self.sender.subscribe();
        let current_subscribers = self.sender.receiver_count();
        log_core!(LogLevel::Debug, "Новый подписчик на EventBus. Всего подписчиков: {}", current_subscribers);
        receiver
    }

    pub fn publish(&self, event: Event) {
        let event_id = self.event_counter.fetch_add(1, Ordering::SeqCst);
        let current_queue_size = self.queue_size.fetch_add(1, Ordering::SeqCst) + 1;
        
        log_core!(LogLevel::Debug, "Публикация события #{}: {:?}", event_id, event);
        log_core!(LogLevel::Trace, "Размер очереди событий: {}", current_queue_size);
        
        match self.sender.send(event.clone()) {
            Ok(subscriber_count) => {
                log_core!(LogLevel::Debug, "Событие #{} отправлено {} подписчикам", event_id, subscriber_count);
                self.queue_size.fetch_sub(1, Ordering::SeqCst);
            }
            Err(_) => {
                log_core!(LogLevel::Warn, "Не удалось отправить событие #{}: нет активных подписчиков", event_id);
                self.queue_size.fetch_sub(1, Ordering::SeqCst);
            }
        }
    }

    pub fn get_stats(&self) -> EventBusStats {
        EventBusStats {
            total_events: self.event_counter.load(Ordering::SeqCst),
            current_queue_size: self.queue_size.load(Ordering::SeqCst),
            active_subscribers: self.sender.receiver_count(),
        }
    }

    pub fn log_stats(&self) {
        let stats = self.get_stats();
        log_core!(LogLevel::Info, 
            "EventBus статистика - Всего событий: {}, Размер очереди: {}, Активных подписчиков: {}", 
            stats.total_events, stats.current_queue_size, stats.active_subscribers
        );
    }
}

#[derive(Debug, Clone)]
pub struct EventBusStats {
    pub total_events: u64,
    pub current_queue_size: u64,
    pub active_subscribers: usize,
}
