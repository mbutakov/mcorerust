// connection.rs - Управление TCP соединениями и состояниями протокола Minecraft
// Обрабатывает входящие соединения и переключение между состояниями
use bytes::{BytesMut, Buf};
use std::io::{Error, ErrorKind, Result};
use std::time::{Instant, Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

use crate::network::md5::generate_offline_uuid;
use crate::network::packet::{ConnectionState, Packet, create_packet, read_packet_header};
use crate::network::packet::serverbound;
use crate::network::packet::clientbound;
use crate::network::varint::*;
use crate::network::states::{handshake, status, login, play};
use crate::chunk::Chunk;

/// Структура для управления соединением с клиентом
pub struct ClientConnection {
    stream: TcpStream,
    state: ConnectionState,
    buffer: BytesMut,
    username: Option<String>,
    uuid: Option<[u8; 16]>,
    entity_id: i32,
    // Keep Alive система
    last_keep_alive_sent: Option<Instant>,
    last_keep_alive_received: Option<Instant>,
    last_keep_alive_id: i64, // Изменено на i64 для Long
    keep_alive_timeout: Duration,
    keep_alive_interval: Duration,
    // Позиция игрока для валидации движения
    last_position: Option<(f64, f64, f64)>,
    last_position_time: Option<Instant>,
}

impl ClientConnection {
    /// Создает новое соединение с клиентом
    pub fn new(stream: TcpStream) -> Self {
        println!("[CONNECTION] Клиент подключился с адреса: {:?}", stream.peer_addr());
        
        Self {
            stream,
            state: ConnectionState::Handshake,
            buffer: BytesMut::with_capacity(4096),
            username: None,
            uuid: None,
            entity_id: 1, // Фиксированный ID для единственного игрока
            // Keep Alive настройки
            last_keep_alive_sent: None,
            last_keep_alive_received: None,
            last_keep_alive_id: 0i64, // Изменено на i64
            keep_alive_timeout: Duration::from_secs(30),
            keep_alive_interval: Duration::from_secs(15), // Отправляем каждые 10 секунд
            // Позиция игрока для валидации движения
            last_position: None,
            last_position_time: None,
        }
    }

    /// Основной цикл обработки соединения
    pub async fn handle(&mut self) -> Result<()> {
        println!("[CONNECTION] Запуск обработчика соединения в состоянии: {:?}", self.state);

        loop {
            // Проверяем Keep Alive таймаут в Play состоянии
            if self.state == ConnectionState::Play {
                if let Err(e) = self.check_keep_alive_timeout().await {
                    println!("[KEEPALIVE] Ошибка проверки Keep Alive: {}", e);
                    return Err(e);
                }
                
                // Отправляем Keep Alive если нужно
                if let Err(e) = self.send_keep_alive_if_needed().await {
                    println!("[KEEPALIVE] Ошибка отправки Keep Alive: {}", e);
                    return Err(e);
                }
            }

            // Читаем данные от клиента с таймаутом
            let read_timeout = Duration::from_millis(100); // Короткий таймаут для неблокирующего чтения
            match timeout(read_timeout, self.read_packet()).await {
                Ok(Ok(Some((packet_id, mut packet_data)))) => {
                    println!("[PACKET] Получен пакет ID: 0x{:02X} в состоянии: {:?}", packet_id, self.state);
                    
                    // Обрабатываем пакет в зависимости от текущего состояния
                    match self.handle_packet(packet_id, &mut packet_data).await {
                        Ok(()) => {
                            // Пакет обработан успешно
                        }
                        Err(e) => {
                            println!("[ERROR] Ошибка обработки пакета: {}", e);
                            return Err(e);
                        }
                    }
                }
                Ok(Ok(None)) => {
                    // Соединение закрыто клиентом
                    println!("[CONNECTION] Клиент отключился");
                    break;
                }
                Ok(Err(e)) => {
                    println!("[ERROR] Ошибка чтения пакета: {}", e);
                    return Err(e);
                }
                Err(_) => {
                    // Таймаут чтения - это нормально, продолжаем цикл
                    // Keep Alive будет отправлен в следующей итерации если нужно
                }
            }
        }

        Ok(())
    }

    /// Читает пакет из TCP потока
    async fn read_packet(&mut self) -> Result<Option<(i32, BytesMut)>> {
        // Сначала читаем VarInt длину пакета
        let packet_len = match read_varint(&mut self.stream).await {
            Ok(len) => {
                println!("[DEBUG] Прочитана VarInt длина пакета: {} байт", len);
                if len < 0 || len > 2097151 { // Максимальный размер пакета в Minecraft
                    return Err(Error::new(ErrorKind::InvalidData, "Недопустимая длина пакета"));
                }
                len as usize
            },
            Err(e) => {
                println!("[DEBUG] Ошибка чтения VarInt длины пакета: {}", e);
                // Если ошибка чтения - возможно соединение закрыто
                if e.kind() == ErrorKind::UnexpectedEof {
                    return Ok(None);
                }
                return Err(e);
            }
        };

        // Проверяем, что пакет не пустой
        if packet_len == 0 {
            return Err(Error::new(ErrorKind::InvalidData, "Пакет не может иметь нулевую длину"));
        }

        // Читаем ровно packet_len байт используя read_exact
        // Это гарантирует, что мы получим весь пакет целиком
        let mut packet_buf = vec![0u8; packet_len];
        match self.stream.read_exact(&mut packet_buf).await {
            Ok(_) => {
                println!("[DEBUG] Успешно прочитано {} байт данных пакета", packet_len);
                // Успешно прочитали весь пакет
            },
            Err(e) => {
                println!("[DEBUG] Ошибка чтения данных пакета: {}", e);
                if e.kind() == ErrorKind::UnexpectedEof {
                    return Ok(None); // Соединение закрыто
                }
                return Err(e);
            }
        }

        // Теперь разбираем пакет из буфера используя Cursor
        use std::io::Cursor;
        use byteorder::{BigEndian, ReadBytesExt};
        
        let mut cursor = Cursor::new(packet_buf);
        
        // Читаем ID пакета
        let packet_id = match read_varint_from_cursor(&mut cursor) {
            Ok(id) => {
                println!("[DEBUG] Прочитан ID пакета: 0x{:02X}", id);
                id
            },
            Err(_) => return Err(Error::new(ErrorKind::InvalidData, "Не удалось прочитать ID пакета")),
        };
        
        // Оставшиеся данные пакета помещаем в BytesMut
        let cursor_position = cursor.position() as usize;
        let remaining_data = cursor.into_inner();
        let mut packet_data = BytesMut::new();
        packet_data.extend_from_slice(&remaining_data[cursor_position..]);
        
        println!("[DEBUG] Размер данных пакета после ID: {} байт", packet_data.len());
        println!("[DEBUG] Полный пакет: ID=0x{:02X}, длина={}, данные={} байт", 
                packet_id, packet_len, packet_data.len());
        
        Ok(Some((packet_id, packet_data)))
    }

    /// Обрабатывает пакет в зависимости от текущего состояния
    async fn handle_packet(&mut self, packet_id: i32, packet_data: &mut BytesMut) -> Result<()> {
        match self.state {
            ConnectionState::Handshake => {
                self.handle_handshake_packet(packet_id, packet_data).await
            }
            ConnectionState::Status => {
                self.handle_status_packet(packet_id, packet_data).await
            }
            ConnectionState::Login => {
                self.handle_login_packet(packet_id, packet_data).await
            }
            ConnectionState::Play => {
                self.handle_play_packet(packet_id, packet_data).await
            }
        }
    }

    /// Обрабатывает пакеты в состоянии Handshake
    async fn handle_handshake_packet(&mut self, packet_id: i32, packet_data: &mut BytesMut) -> Result<()> {
        match packet_id {
            0x00 => {
                // [Serverbound] Handshake пакет
                let handshake = serverbound::Handshake::deserialize(packet_data)?;
                println!("Received Handshake: protocol_version={}, server_address={}, server_port={}, next_state={}", 
                    handshake.protocol_version, handshake.server_address, handshake.server_port, handshake.next_state);

                // Проверяем версию протокола
                if handshake.protocol_version != 340 {
                    println!("Warning: Client protocol version {} != 340 (1.12.2)", handshake.protocol_version);
                }

                // Переключаемся на следующее состояние
                match handshake.next_state {
                    1 => {
                        self.state = ConnectionState::Status;
                        println!("Switched to Status state");
                    }
                    2 => {
                        self.state = ConnectionState::Login;
                        println!("Switched to Login state");
                    }
                    _ => {
                        return Err(Error::new(ErrorKind::InvalidData, 
                            format!("Invalid next_state: {}", handshake.next_state)));
                    }
                }

                Ok(())
            }
            _ => {
                Err(Error::new(ErrorKind::InvalidData, 
                    format!("Unknown packet ID in Handshake state: 0x{:02X}", packet_id)))
            }
        }
    }

    /// Обрабатывает пакеты в состоянии Status
    async fn handle_status_packet(&mut self, packet_id: i32, packet_data: &mut BytesMut) -> Result<()> {
        match packet_id {
            0x00 => {
                // [Serverbound] Status Request
                let _request = serverbound::StatusRequest::deserialize(packet_data)?;
                println!("Received Status Request");

                // Отправляем ответ со статусом сервера
                let status_json = r#"{
                    "version": {
                        "name": "1.12.2",
                        "protocol": 340
                    },
                    "players": {
                        "max": 20,
                        "online": 0,
                        "sample": []
                    },
                    "description": {
                        "text": "MCoreRust - Minecraft Server in Rust"
                    }
                }"#;

                let response = clientbound::StatusResponse {
                    json_response: status_json.to_string(),
                };

                self.send_packet(&response).await?;
                println!("Sent Status Response");

                Ok(())
            }
            0x01 => {
                // [Serverbound] Status Ping
                let ping = serverbound::StatusPing::deserialize(packet_data)?;
                println!("Received Status Ping with payload: {}", ping.payload);

                // Отправляем pong с тем же payload
                let pong = clientbound::StatusPong {
                    payload: ping.payload,
                };

                self.send_packet(&pong).await?;
                println!("Sent Status Pong with payload: {}", ping.payload);

                Ok(())
            }
            _ => {
                Err(Error::new(ErrorKind::InvalidData, 
                    format!("Unknown packet ID in Status state: 0x{:02X}", packet_id)))
            }
        }
    }

    /// Обрабатывает пакеты в состоянии Login
    async fn handle_login_packet(&mut self, packet_id: i32, packet_data: &mut BytesMut) -> Result<()> {
        match packet_id {
            0x00 => {
                // [Serverbound] Login Start
                let login_start = serverbound::LoginStart::deserialize(packet_data)?;
                println!("Received Login Start: username={}", login_start.username);

                // Генерируем offline UUID для пользователя
                let uuid_string = generate_offline_uuid(&login_start.username);
                println!("Generated UUID: {}", uuid_string);
                
                // Парсим UUID строку в байты для отправки
                let uuid_bytes = parse_uuid_string(&uuid_string);

                // Сохраняем данные игрока
                self.username = Some(login_start.username.clone());
                self.uuid = Some(uuid_bytes);

                // Отправляем Login Success
                let login_success = clientbound::LoginSuccess {
                    uuid: uuid_bytes,
                    username: login_start.username,
                };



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

                self.send_packet(&login_success).await?;
                println!("Sent Login Success");

                // Переключаемся в состояние Play
                self.state = ConnectionState::Play;
                println!("Switched to Play state");

                // Отправляем Join Game пакет
                let join_game = clientbound::JoinGame {
                    entity_id: self.entity_id,
                    gamemode: 1,  // Survival
                    dimension: 0, // Overworld
                    difficulty: 0, // Peaceful
                    max_players: 20,
                    level_type: "default".to_string(),
                    reduced_debug_info: false,
                };

                self.send_packet(&join_game).await?;
                println!("Sent Join Game");

                // Отправляем Player Position and Look пакет
                let player_pos = clientbound::PlayerPositionAndLook {
                    x: 0.0,
                    y: 64.0,
                    z: 0.0,
                    yaw: 0.0,
                    pitch: 0.0,
                    flags: 0x00, // Все координаты абсолютные
                    teleport_id: 1,
                };

                self.send_packet(&player_pos).await?;
                println!("Sent Player Position and Look");
                
                // Отправляем чанки вокруг игрока
                self.send_initial_chunks().await?;
                
                println!("Client fully in Play state - player spawned at (0, 64, 0)");

                Ok(())
            }
            _ => {
                Err(Error::new(ErrorKind::InvalidData, 
                    format!("Unknown packet ID in Login state: 0x{:02X}", packet_id)))
            }
        }
    }

    /// Обрабатывает пакеты в состоянии Play
    async fn handle_play_packet(&mut self, packet_id: i32, packet_data: &mut BytesMut) -> Result<()> {
        match packet_id {
            0x0B => {
                // [Serverbound] Keep Alive
                let keep_alive = serverbound::KeepAlive::deserialize(packet_data)?;
                println!("[KEEPALIVE] Получен Keep Alive от клиента: ID {}", keep_alive.keep_alive_id);
                
                // Обновляем время последнего полученного Keep Alive
                self.last_keep_alive_received = Some(Instant::now());
                
                // Проверяем, что это ответ на наш последний Keep Alive
                if keep_alive.keep_alive_id != self.last_keep_alive_id {
                    println!("[KEEPALIVE] ПРЕДУПРЕЖДЕНИЕ: Несоответствие Keep Alive ID. Ожидался: {}, Получен: {}", 
                        self.last_keep_alive_id, keep_alive.keep_alive_id);
                } else {
                    println!("[KEEPALIVE] Keep Alive ID корректный: {}", keep_alive.keep_alive_id);
                }

                Ok(())
            }
            0x0C => {
                // [Serverbound] Player Position - позиция игрока без поворота
                let position = serverbound::PlayerPosition::deserialize(packet_data)?;
               
                // Логируем движение игрока
                if let Some(username) = &self.username {
                    println!("[MOVEMENT] {} переместился в позицию: ({:.2}, {:.2}, {:.2}) [на земле: {}]", 
                        username, position.x, position.feet_y, position.z, position.on_ground);
                }
                
                // Здесь можно добавить валидацию движения и анти-чит проверки
                self.validate_player_movement(position.x, position.feet_y, position.z)?;
                
                Ok(())
            }

            0x0E => {
                // [Serverbound] Player Look - только поворот игрока
                let look = serverbound::PlayerLook::deserialize(packet_data)?;
                
                // Логируем поворот игрока
                if let Some(username) = &self.username {
                    println!("[LOOK] {} повернулся: (yaw: {:.1}°, pitch: {:.1}°) [на земле: {}]", 
                        username, look.yaw, look.pitch, look.on_ground);
                }
                
                // Здесь можно добавить валидацию поворота и анти-чит проверки
                // (например, проверка на слишком быстрый поворот)
                
                Ok(())
            }
            0x0D => {
                // [Serverbound] Player Position and Look - позиция и поворот игрока
                let data_size = packet_data.remaining();
                println!("[DEBUG] Получен пакет с ID 0x0D, размер данных: {} байт", data_size);
                
                // Выводим первые несколько байт для анализа
                if data_size > 0 {
                    let bytes_to_show = std::cmp::min(data_size, 40);
                    let preview: Vec<u8> = packet_data.chunk()[..bytes_to_show].to_vec();
                    println!("[DEBUG] Первые {} байт пакета: {:02X?}", bytes_to_show, preview);
                }
                
                // Проверяем размер данных и определяем тип пакета
                if data_size == 25 {
                    // Это PlayerPosition (25 байт: x, y, z, on_ground)
                    println!("[DEBUG] Обрабатываем как PlayerPosition (25 байт)");
                    let position = serverbound::PlayerPosition::deserialize(packet_data)?;
                    
                    // Логируем движение игрока
                    if let Some(username) = &self.username {
                        println!("[MOVEMENT] {} переместился в позицию: ({:.2}, {:.2}, {:.2}) [на земле: {}]", 
                            username, position.x, position.feet_y, position.z, position.on_ground);
                    }
                    
                    // Здесь можно добавить валидацию движения и анти-чит проверки
                    self.validate_player_movement(position.x, position.feet_y, position.z)?;
                } else if data_size == 33 {
                    // Это PlayerPositionAndLook (33 байт: x, y, z, yaw, pitch, on_ground)
                    println!("[DEBUG] Обрабатываем как PlayerPositionAndLook (33 байт)");
                    let position_look = serverbound::PlayerPositionAndLook::deserialize(packet_data)?;
                    
                    // Логируем движение и поворот игрока
                    if let Some(username) = &self.username {
                        println!("[MOVEMENT] {} переместился в позицию: ({:.2}, {:.2}, {:.2}) поворот: (yaw: {:.1}°, pitch: {:.1}°) [на земле: {}]", 
                            username, position_look.x, position_look.feet_y, position_look.z, 
                            position_look.yaw, position_look.pitch, position_look.on_ground);
                    }
                    
                    // Здесь можно добавить валидацию движения и анти-чит проверки
                    self.validate_player_movement(position_look.x, position_look.feet_y, position_look.z)?;
                } else {
                    return Err(Error::new(ErrorKind::InvalidData, 
                        format!("Неожиданный размер данных для пакета 0x0D: {} байт (ожидается 25 или 33)", data_size)));
                }
                
                Ok(())
            }
            _ => {
                // Игнорируем неизвестные пакеты в Play состоянии
                println!("[PLAY] Игнорируем неизвестный пакет ID: 0x{:02X}", packet_id);
                Ok(())
            }
        }
    }

    /// Валидирует движение игрока для предотвращения читов
    fn validate_player_movement(&mut self, x: f64, y: f64, z: f64) -> Result<()> {
        let current_time = Instant::now();
        
        if let (Some((last_x, last_y, last_z)), Some(last_time)) = (self.last_position, self.last_position_time) {
            // Вычисляем расстояние и время
            let distance = ((x - last_x).powi(2) + (y - last_y).powi(2) + (z - last_z).powi(2)).sqrt();
            let time_diff = current_time.duration_since(last_time).as_secs_f64();
            
            // Максимальная скорость игрока (блоков в секунду)
            // В Minecraft игрок может двигаться со скоростью ~4.3 блока/сек при беге
            // Добавляем запас для лагов и прыжков
            let max_speed = 15.0; // блоков в секунду
            
            if time_diff > 0.0 {
                let speed = distance / time_diff;
                
                if speed > max_speed {
                    if let Some(username) = &self.username {
                        println!("[ANTICHEAT] ПРЕДУПРЕЖДЕНИЕ: {} движется слишком быстро! Скорость: {:.2} б/с (макс: {:.2} б/с), расстояние: {:.2} за {:.3}с", 
                            username, speed, max_speed, distance, time_diff);
                    }
                    
                    // В реальном сервере здесь можно было бы:
                    // - Откатить позицию игрока
                    // - Заблокировать игрока
                    // - Записать в лог нарушений
                    // Пока что просто предупреждаем
                }
                
                // Проверяем на телепортацию (мгновенное перемещение на большое расстояние)
                if distance > 50.0 && time_diff < 1.0 {
                    if let Some(username) = &self.username {
                        println!("[ANTICHEAT] ПРЕДУПРЕЖДЕНИЕ: {} возможная телепортация! Расстояние: {:.2} за {:.3}с", 
                            username, distance, time_diff);
                    }
                }
            }
        }
        
        // Обновляем последнюю позицию
        self.last_position = Some((x, y, z));
        self.last_position_time = Some(current_time);
        
        Ok(())
    }

    /// Отправляет пакет клиенту
    async fn send_packet<P: Packet>(&mut self, packet: &P) -> Result<()> {
        let packet_data = create_packet(packet)?;
        self.stream.write_all(&packet_data).await?;
        self.stream.flush().await?;
        Ok(())
    }

    /// Проверяет таймаут Keep Alive и отключает клиента при необходимости
    async fn check_keep_alive_timeout(&self) -> Result<()> {
        if let Some(last_received) = self.last_keep_alive_received {
            let elapsed = last_received.elapsed();
            if elapsed > self.keep_alive_timeout {
                println!("[KEEPALIVE] ТАЙМАУТ! Клиент не отвечал {} секунд. Отключаем.", elapsed.as_secs());
                return Err(Error::new(ErrorKind::TimedOut, "Keep Alive timeout"));
            }
        } else if let Some(last_sent) = self.last_keep_alive_sent {
            // Если мы отправили Keep Alive, но еще не получили ответ
            let elapsed = last_sent.elapsed();
            if elapsed > self.keep_alive_timeout {
                println!("[KEEPALIVE] ТАЙМАУТ! Клиент не ответил на Keep Alive за {} секунд. Отключаем.", elapsed.as_secs());
                return Err(Error::new(ErrorKind::TimedOut, "Keep Alive response timeout"));
            }
        }
        Ok(())
    }

    /// Отправляет Keep Alive если прошло достаточно времени
    async fn send_keep_alive_if_needed(&mut self) -> Result<()> {
        let should_send = match self.last_keep_alive_sent {
            Some(last_sent) => last_sent.elapsed() >= self.keep_alive_interval,
            None => true, // Отправляем первый Keep Alive сразу
        };

        if should_send {
            // Генерируем новый Keep Alive ID
            self.last_keep_alive_id = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64; // Изменено на i64

            let keep_alive = clientbound::KeepAlive {
                keep_alive_id: self.last_keep_alive_id,
            };

            println!("[KEEPALIVE] Отправляем Keep Alive клиенту: ID {}", self.last_keep_alive_id);
            self.send_packet(&keep_alive).await?;
            self.last_keep_alive_sent = Some(Instant::now());
        }

        Ok(())
    }

    /// Отправляет начальные чанки вокруг игрока
    async fn send_initial_chunks(&mut self) -> Result<()> {
        println!("[CHUNKS] Отправляем начальные чанки клиенту...");
        
        // Отправляем чанки в радиусе 5x5 вокруг спавна (0, 0)
        let render_distance = 2; // Увеличиваем радиус для лучшего опыта
        
        for chunk_x in -render_distance..=render_distance {
            for chunk_z in -render_distance..=render_distance {
                // Создаем чанк с землей на дне
                let chunk = Chunk::with_ground(chunk_x, chunk_z);
                let chunk_packet = chunk.to_packet();
                
                println!("[CHUNKS] Отправляем чанк ({}, {})", chunk_x, chunk_z);
                self.send_packet(&chunk_packet).await?;
            }
        }
        
        println!("[CHUNKS] Отправлено {} чанков", (render_distance * 2 + 1).pow(2));
        Ok(())
    }

    /// Получает текущее состояние соединения
    pub fn get_state(&self) -> ConnectionState {
        self.state
    }

    /// Получает имя пользователя (если установлено)
    pub fn get_username(&self) -> Option<&String> {
        self.username.as_ref()
    }

    /// Получает UUID пользователя (если установлен)
    pub fn get_uuid(&self) -> Option<&[u8; 16]> {
        self.uuid.as_ref()
    }
}



// ============================================================================
// РАСШИРЕНИЕ ФУНКЦИОНАЛЬНОСТИ
// ============================================================================

/*
Для расширения функциональности connection.rs:

1. Добавление новых состояний:
   - Добавьте новый вариант в enum ConnectionState в packet.rs
   - Создайте новый метод handle_new_state_packet()
   - Добавьте обработку в handle_packet()

2. Добавление новых пакетов:
   - Определите пакет в packet.rs
   - Добавьте обработку в соответствующий handle_*_packet() метод
   - Обновите логику переключения состояний при необходимости

3. Улучшение буферизации:
   - Можно добавить более сложную логику буферизации для больших пакетов
   - Реализовать сжатие пакетов (если требуется)

4. Добавление логирования:
   - Можно заменить println! на более продвинутую систему логирования
   - Добавить уровни логирования (debug, info, warn, error)

5. Обработка ошибок:
   - Добавить более детальную обработку различных типов ошибок
   - Реализовать graceful shutdown при ошибках

Пример добавления нового пакета в Play состоянии:

```rust
0x0C => {
    // [Serverbound] Player Position
    let pos = serverbound::PlayerPosition::deserialize(packet_data)?;
    println!("Player moved to: ({}, {}, {})", pos.x, pos.y, pos.z);
    // Здесь можно добавить логику обновления позиции игрока
    Ok(())
}
```
*/