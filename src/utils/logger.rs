// utils/logger.rs - Система логирования по модулям
// Поддерживает логирование по подсистемам: network, world, gameplay
// Создает как latest.log, так и детальные логи с временными метками

use std::fs::{File, OpenOptions};
use std::io::{Write, BufWriter};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::collections::HashMap;
use chrono::{DateTime, Local, Utc};

/// Уровни логирования
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogLevel {
    Trace,
    Debug,
    Info,
    Warn,
    Error,
}

impl LogLevel {
    pub fn as_str(&self) -> &'static str {
        match self {
            LogLevel::Trace => "TRACE",
            LogLevel::Debug => "DEBUG",
            LogLevel::Info => "INFO",
            LogLevel::Warn => "WARN",
            LogLevel::Error => "ERROR",
        }
    }

    pub fn color_code(&self) -> &'static str {
        match self {
            LogLevel::Trace => "\x1b[90m",  // Dark Gray
            LogLevel::Debug => "\x1b[36m", // Cyan
            LogLevel::Info => "\x1b[32m",  // Green
            LogLevel::Warn => "\x1b[33m",  // Yellow
            LogLevel::Error => "\x1b[31m", // Red
        }
    }
}

/// Подсистемы для логирования
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LogSubsystem {
    Network,
    World,
    Gameplay,
    Core,
}

impl LogSubsystem {
    pub fn as_str(&self) -> &'static str {
        match self {
            LogSubsystem::Network => "network",
            LogSubsystem::World => "world",
            LogSubsystem::Gameplay => "gameplay",
            LogSubsystem::Core => "core",
        }
    }

    pub fn get_log_dir(&self) -> &'static str {
        match self {
            LogSubsystem::Network => "logs/network",
            LogSubsystem::World => "logs/world",
            LogSubsystem::Gameplay => "logs/gameplay",
            LogSubsystem::Core => "logs/core",
        }
    }
}

/// Структура для управления файлами логов
struct LogFile {
    latest_writer: BufWriter<File>,
    detailed_writer: Option<BufWriter<File>>,
    detailed_path: Option<PathBuf>,
}

/// Основная структура логгера
pub struct Logger {
    writers: Arc<Mutex<HashMap<LogSubsystem, LogFile>>>,
    console_output: bool,
    detailed_logging: bool,
}

impl Logger {
    /// Создает новый экземпляр логгера
    pub fn new(console_output: bool, detailed_logging: bool) -> Result<Self, std::io::Error> {
        let logger = Logger {
            writers: Arc::new(Mutex::new(HashMap::new())),
            console_output,
            detailed_logging,
        };

        // Инициализируем файлы логов для всех подсистем
        logger.init_subsystem(LogSubsystem::Network)?;
        logger.init_subsystem(LogSubsystem::World)?;
        logger.init_subsystem(LogSubsystem::Gameplay)?;
        logger.init_subsystem(LogSubsystem::Core)?;

        Ok(logger)
    }

    /// Инициализирует файлы логов для подсистемы
    fn init_subsystem(&self, subsystem: LogSubsystem) -> Result<(), std::io::Error> {
        let log_dir = subsystem.get_log_dir();
        std::fs::create_dir_all(log_dir)?;

        // Создаем latest.log
        let latest_path = Path::new(log_dir).join("latest.log");
        let latest_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&latest_path)?;
        let latest_writer = BufWriter::new(latest_file);

        // Создаем детальный лог если включен
        let (detailed_writer, detailed_path) = if self.detailed_logging {
            let now = Local::now();
            let detailed_filename = format!("{}.log", now.format("%Y-%m-%d_%H-%M-%S"));
            let detailed_path = Path::new(log_dir).join(&detailed_filename);
            let detailed_file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&detailed_path)?;
            let detailed_writer = BufWriter::new(detailed_file);
            (Some(detailed_writer), Some(detailed_path))
        } else {
            (None, None)
        };

        let log_file = LogFile {
            latest_writer,
            detailed_writer,
            detailed_path,
        };

        let mut writers = self.writers.lock().unwrap();
        writers.insert(subsystem, log_file);

        Ok(())
    }

    /// Записывает сообщение в лог
    pub fn log(&self, subsystem: LogSubsystem, level: LogLevel, message: &str) {
        let timestamp = Local::now();
        let formatted_message = self.format_message(&timestamp, level, subsystem, message);

        // Вывод в консоль
        if self.console_output {
            println!("{}", formatted_message);
        }

        // Запись в файлы
        if let Ok(mut writers) = self.writers.lock() {
            if let Some(log_file) = writers.get_mut(&subsystem) {
                // Запись в latest.log
                if let Err(e) = writeln!(log_file.latest_writer, "{}", formatted_message) {
                    eprintln!("Ошибка записи в latest.log: {}", e);
                }
                if let Err(e) = log_file.latest_writer.flush() {
                    eprintln!("Ошибка сброса latest.log: {}", e);
                }

                // Запись в детальный лог
                if let Some(ref mut detailed_writer) = log_file.detailed_writer {
                    if let Err(e) = writeln!(detailed_writer, "{}", formatted_message) {
                        eprintln!("Ошибка записи в детальный лог: {}", e);
                    }
                    if let Err(e) = detailed_writer.flush() {
                        eprintln!("Ошибка сброса детального лога: {}", e);
                    }
                }
            }
        }
    }

    /// Форматирует сообщение лога
    fn format_message(&self, timestamp: &DateTime<Local>, level: LogLevel, subsystem: LogSubsystem, message: &str) -> String {
        let time_str = timestamp.format("%Y-%m-%d %H:%M:%S%.3f");
        let reset_color = "\x1b[0m";
        
        if self.console_output {
            format!("[{}] {}{:<5}{} [{}] {}", 
                time_str, 
                level.color_code(), 
                level.as_str(), 
                reset_color,
                subsystem.as_str().to_uppercase(), 
                message
            )
        } else {
            format!("[{}] {:<5} [{}] {}", 
                time_str, 
                level.as_str(), 
                subsystem.as_str().to_uppercase(), 
                message
            )
        }
    }

    /// Логирование сетевых событий
    pub fn log_network(&self, level: LogLevel, message: &str) {
        self.log(LogSubsystem::Network, level, message);
    }

    /// Логирование событий мира
    pub fn log_world(&self, level: LogLevel, message: &str) {
        self.log(LogSubsystem::World, level, message);
    }

    /// Логирование игровых событий
    pub fn log_gameplay(&self, level: LogLevel, message: &str) {
        self.log(LogSubsystem::Gameplay, level, message);
    }

    /// Логирование основных событий сервера
    pub fn log_core(&self, level: LogLevel, message: &str) {
        self.log(LogSubsystem::Core, level, message);
    }

    /// Получает пути к файлам логов для подсистемы
    pub fn get_log_paths(&self, subsystem: LogSubsystem) -> Option<(PathBuf, Option<PathBuf>)> {
        if let Ok(writers) = self.writers.lock() {
            if let Some(log_file) = writers.get(&subsystem) {
                let latest_path = Path::new(subsystem.get_log_dir()).join("latest.log");
                return Some((latest_path, log_file.detailed_path.clone()));
            }
        }
        None
    }
}

/// Глобальный экземпляр логгера
static mut GLOBAL_LOGGER: Option<Logger> = None;
static INIT: std::sync::Once = std::sync::Once::new();

/// Инициализирует глобальный логгер
pub fn init_logger(console_output: bool, detailed_logging: bool) -> Result<(), std::io::Error> {
    INIT.call_once(|| {
        unsafe {
            match Logger::new(console_output, detailed_logging) {
                Ok(logger) => GLOBAL_LOGGER = Some(logger),
                Err(e) => panic!("Не удалось инициализировать логгер: {}", e),
            }
        }
    });
    Ok(())
}

/// Получает ссылку на глобальный логгер
pub fn get_logger() -> &'static Logger {
    unsafe {
        GLOBAL_LOGGER.as_ref().expect("Логгер не инициализирован. Вызовите init_logger() сначала.")
    }
}

// Макросы для удобного логирования
#[macro_export]
macro_rules! log_network {
    ($level:expr, $($arg:tt)*) => {
        $crate::utils::logger::get_logger().log_network($level, &format!($($arg)*));
    };
}

#[macro_export]
macro_rules! log_world {
    ($level:expr, $($arg:tt)*) => {
        $crate::utils::logger::get_logger().log_world($level, &format!($($arg)*));
    };
}

#[macro_export]
macro_rules! log_gameplay {
    ($level:expr, $($arg:tt)*) => {
        $crate::utils::logger::get_logger().log_gameplay($level, &format!($($arg)*));
    };
}

#[macro_export]
macro_rules! log_core {
    ($level:expr, $($arg:tt)*) => {
        $crate::utils::logger::get_logger().log_core($level, &format!($($arg)*));
    };
}