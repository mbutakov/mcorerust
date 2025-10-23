// core/server.rs - Основная логика сервера
// Содержит структуру сервера, цикл обработки подключений и управление состоянием

use tokio::net::{TcpListener, TcpStream};
use std::io::Result;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::Arc;

use crate::network::connection::ClientConnection;
use crate::core::tick::{TickSystem, TickManager};
use crate::core::session::SessionManager;
use crate::core::events::EventBus;
use crate::core::gameloop::GameLoop;
use crate::world::WorldManager;
use crate::{log_core, utils::LogLevel};

/// Конфигурация сервера
#[derive(Clone, Debug)]
pub struct ServerConfig {
    pub address: String,
    pub port: u16,
    pub max_players: u32,
    pub motd: String,
    pub online_mode: bool,
    /// Частота логирования TPS (например, 20 = логировать каждый 20-й тик)
    pub log_tps: u32,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            address: "127.0.0.1".to_string(),
            port: 25565,
            max_players: 20,
            motd: "Minecraft Rust Server 1.12.2".to_string(),
            online_mode: false,
            log_tps: 20, // Логировать каждый 20-й тик (примерно раз в секунду при 150 TPS)
        }
    }
}

/// Основная структура сервера
pub struct MinecraftServer {
    config: ServerConfig,
    connection_count: AtomicI32,
    tick_system: Arc<TickSystem>,
    tick_manager: Arc<std::sync::Mutex<TickManager>>,
    world_manager: Arc<std::sync::Mutex<WorldManager>>,
    session_manager: Arc<SessionManager>,
    event_bus: Arc<EventBus>,
    chat_sender: Option<tokio::sync::broadcast::Sender<crate::core::gameloop::ChatBroadcast>>,
}

impl MinecraftServer {
    /// Создает новый экземпляр сервера с заданной конфигурацией
    pub fn new(config: ServerConfig) -> Self {
        let tick_system = Arc::new(TickSystem::new());
        let tick_manager = Arc::new(std::sync::Mutex::new(TickManager::new()));
        let world_manager = Arc::new(std::sync::Mutex::new(WorldManager::new()));
        let session_manager = SessionManager::new();
        
        // Создаем EventBus с буфером на 1000 событий
        let event_bus = Arc::new(EventBus::new(1000));
        
        // Устанавливаем EventManager для SessionManager
        let session_manager = Arc::new(session_manager);
        
        // Регистрируем менеджеры в тик-системе
        {
            let mut manager = tick_manager.lock().unwrap();
            manager.add_tickable(Box::new(WorldManager::new()));
        }
          let addr = Arc::as_ptr(&session_manager) as usize;
                        log_core!(LogLevel::Info, "[TEST] Arc SessionManager addr: {:#x}", addr);
        log_core!(LogLevel::Info, "Создан новый экземпляр сервера с тик-системой, менеджерами, SessionManage");
        
        Self {
            config,
            connection_count: AtomicI32::new(0),
            tick_system,
            tick_manager,
            world_manager,
            session_manager,
            event_bus,
            chat_sender: None,
        }
    }

    /// Создает сервер с конфигурацией по умолчанию
    pub fn with_default_config() -> Self {
        Self::new(ServerConfig::default())
    }

    /// Запускает сервер и начинает прослушивание подключений
    pub async fn start(&self) -> Result<()> {
        let address = format!("{}:{}", self.config.address, self.config.port);
        let listener = TcpListener::bind(&address).await?;
        
        log_core!(LogLevel::Info, "Сервер запущен на {}", address);
        log_core!(LogLevel::Info, "Максимум игроков: {}", self.config.max_players);
        log_core!(LogLevel::Info, "MOTD: {}", self.config.motd);
        log_core!(LogLevel::Info, "Онлайн режим: {}", self.config.online_mode);
        
        // Запускаем тик-систему с конфигурируемым логированием
        let tick_system = Arc::clone(&self.tick_system);
        let tick_manager = Arc::clone(&self.tick_manager);
        let _event_bus = Arc::clone(&self.event_bus);
        let log_tps = self.config.log_tps;
        tokio::spawn(async move {
            tick_system.start_tick_loop_with_config(tick_manager, log_tps).await;
        });
        
        // Создаем GameLoop с EventBus и SessionManager
        let (mut game_loop, chat_receiver) = GameLoop::new(Arc::clone(&self.event_bus), Arc::clone(&self.session_manager));
        
        // Получаем chat_sender из GameLoop
        let chat_sender = game_loop.get_chat_sender();
        
        // Запускаем GameLoop в отдельной задаче
        tokio::spawn(async move {
            game_loop.run().await;
        });
        
        // Запускаем задачу для периодического логирования статистики EventBus
        let event_bus_stats: Arc<EventBus> = Arc::clone(&self.event_bus);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(10));
            loop {
                interval.tick().await;
                event_bus_stats.log_stats();
            }
        });
        
        log_core!(LogLevel::Info, "Тик-система запущена с 150 TPS");
        log_core!(LogLevel::Info, "GameLoop запущен для обработки событий");
        log_core!(LogLevel::Info, "EventBus статистика будет логироваться каждые 10 секунд");
        
        self.run(listener, chat_sender).await
    }

    /// Основной цикл обработки подключений
    async fn run(&self, listener: TcpListener, chat_sender: tokio::sync::broadcast::Sender<crate::core::gameloop::ChatBroadcast>) -> Result<()> {
        loop {
            // Ожидаем подключение клиента
            match listener.accept().await {
                Ok((stream, addr)) => {
                    let connection_id = self.connection_count.fetch_add(1, Ordering::SeqCst);
                    log_core!(LogLevel::Info, "Новое подключение от {}, ID: {}", addr, connection_id);

                    // Клонируем SessionManager и EventBus для передачи в задачу
                    let session_manager = Arc::clone(&self.session_manager);
                    let event_bus = Arc::clone(&self.event_bus);
                    
                    // Создаем chat_receiver для этого клиента
                    let chat_receiver = chat_sender.subscribe();

                    // Запускаем обработку клиента в отдельной задаче
                    tokio::spawn(async move {
                        if let Err(e) = Self::handle_client(stream, connection_id, session_manager, event_bus, chat_receiver).await {
                            log_core!(LogLevel::Error, "Ошибка обработки клиента {}: {}", connection_id, e);
                        }
                        log_core!(LogLevel::Info, "Клиент {} отключился", connection_id);
                    });

                    log_core!(LogLevel::Debug, "Клиент #{} создан, продолжаем принимать подключения", connection_id);
                }
                Err(e) => {
                    log_core!(LogLevel::Error, "Ошибка принятия подключения: {}", e);
                }
            }
        }
    }

    /// Обрабатывает подключение одного клиента
    async fn handle_client(stream: TcpStream, entity_id: i32, session_manager: Arc<SessionManager>, event_bus: Arc<EventBus>, chat_receiver: tokio::sync::broadcast::Receiver<crate::core::gameloop::ChatBroadcast>) -> Result<()> {
        log_core!(LogLevel::Debug, "Запуск обработчика клиента для entity ID: {}", entity_id);

        // Создаем соединение с клиентом
        let mut connection = ClientConnection::new(stream);
        
        // Устанавливаем SessionManager для соединения
        connection.set_session_manager(session_manager.clone());
        
        // Устанавливаем EventBus для соединения
        connection.set_event_bus(event_bus.clone());
        
        // Устанавливаем chat_receiver для соединения
        connection.set_chat_receiver(chat_receiver);
        
        log_core!(LogLevel::Debug, "Соединение с клиентом инициализировано, начинаем обработку пакетов");

        // Запускаем обработку пакетов
        match connection.handle().await {
            Ok(_) => {
                log_core!(LogLevel::Info, "Клиент {} успешно завершил работу", entity_id);
            }
            Err(e) => {
                log_core!(LogLevel::Error, "Ошибка клиента {}: {}", entity_id, e);
                return Err(e);
            }
        }

        Ok(())
    }

    /// Возвращает конфигурацию сервера
    pub fn get_config(&self) -> &ServerConfig {
        &self.config
    }

    /// Возвращает количество активных подключений
    pub fn get_connection_count(&self) -> i32 {
        self.connection_count.load(Ordering::SeqCst)
    }

    /// Возвращает ссылку на тик-систему
    pub fn get_tick_system(&self) -> Arc<TickSystem> {
        Arc::clone(&self.tick_system)
    }

    /// Возвращает ссылку на менеджер тиков
    pub fn get_tick_manager(&self) -> Arc<std::sync::Mutex<TickManager>> {
        Arc::clone(&self.tick_manager)
    }

    /// Возвращает ссылку на менеджер мира
    pub fn get_world_manager(&self) -> Arc<std::sync::Mutex<WorldManager>> {
        Arc::clone(&self.world_manager)
    }


    /// Возвращает ссылку на менеджер сессий
    pub fn get_session_manager(&self) -> Arc<SessionManager> {
          let addr = Arc::as_ptr(&self.session_manager) as usize;
        log_core!(LogLevel::Info, "[TEST] Arc SessionManager  get session manager addr: {:#x}", addr);
        Arc::clone(&self.session_manager)
    }

    /// Возвращает ссылку на EventBus
    pub fn get_event_bus(&self) -> Arc<EventBus> {
        Arc::clone(&self.event_bus)
    }
}