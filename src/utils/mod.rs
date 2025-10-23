// utils/mod.rs - Вспомогательные утилиты
// Содержит общие утилиты, хелперы и вспомогательные функции

pub mod logger;

pub use logger::{Logger, LogLevel, LogSubsystem, init_logger, get_logger};