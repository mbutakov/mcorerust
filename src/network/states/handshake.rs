// handshake.rs - Обработка состояния Handshake
// Первое состояние при подключении клиента к серверу

use crate::network::packet::serverbound;
use crate::network::packet::ConnectionState;
use std::io::Result;

/// Обработчик состояния Handshake
/// В этом состоянии клиент отправляет информацию о себе и указывает следующее состояние
pub struct HandshakeHandler;

impl HandshakeHandler {
    /// Обрабатывает Handshake пакет от клиента
    /// Возвращает следующее состояние соединения
    pub fn handle_handshake(handshake: &serverbound::Handshake) -> Result<ConnectionState> {
        println!("Processing Handshake:");
        println!("  Protocol Version: {}", handshake.protocol_version);
        println!("  Server Address: {}", handshake.server_address);
        println!("  Server Port: {}", handshake.server_port);
        println!("  Next State: {}", handshake.next_state);

        // Проверяем версию протокола
        if handshake.protocol_version != 340 {
            println!("Warning: Client using protocol version {} instead of 340 (1.12.2)", 
                handshake.protocol_version);
        }

        // Определяем следующее состояние на основе next_state
        match handshake.next_state {
            1 => {
                println!("Client requesting Status - switching to Status state");
                Ok(ConnectionState::Status)
            }
            2 => {
                println!("Client requesting Login - switching to Login state");
                Ok(ConnectionState::Login)
            }
            _ => {
                println!("Error: Invalid next_state value: {}", handshake.next_state);
                Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("Invalid next_state: {}", handshake.next_state)
                ))
            }
        }
    }

    /// Валидирует Handshake пакет
    pub fn validate_handshake(handshake: &serverbound::Handshake) -> Result<()> {
        // Проверяем длину адреса сервера
        if handshake.server_address.len() > 255 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "Server address too long"
            ));
        }

        // Проверяем валидность next_state
        if handshake.next_state != 1 && handshake.next_state != 2 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Invalid next_state: {}", handshake.next_state)
            ));
        }

        // Проверяем разумность версии протокола
        if handshake.protocol_version < 0 || handshake.protocol_version > 1000 {
            println!("Warning: Unusual protocol version: {}", handshake.protocol_version);
        }

        Ok(())
    }
}

// ============================================================================
// РАСШИРЕНИЕ ФУНКЦИОНАЛЬНОСТИ
// ============================================================================

/*
Для расширения функциональности handshake.rs:

1. Добавление поддержки других версий протокола:
   - Можно добавить таблицу соответствия версий протокола и версий игры
   - Реализовать автоматическое определение совместимости

2. Улучшенная валидация:
   - Добавить проверку формата server_address (IP/домен)
   - Валидировать диапазон портов
   - Проверять на подозрительные значения

3. Логирование и метрики:
   - Собирать статистику по версиям клиентов
   - Логировать попытки подключения с неподдерживаемыми версиями

4. Безопасность:
   - Добавить rate limiting для handshake пакетов
   - Блокировать подозрительные IP адреса

Пример расширенной валидации:

```rust
pub fn validate_handshake_extended(handshake: &serverbound::Handshake) -> Result<()> {
    // Базовая валидация
    Self::validate_handshake(handshake)?;
    
    // Проверка формата адреса
    if !is_valid_address(&handshake.server_address) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "Invalid server address format"
        ));
    }
    
    // Проверка порта
    if handshake.server_port == 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "Invalid server port"
        ));
    }
    
    Ok(())
}

fn is_valid_address(address: &str) -> bool {
    // Простая проверка на валидность адреса
    !address.is_empty() && address.len() <= 253 && !address.contains('\0')
}
```
*/