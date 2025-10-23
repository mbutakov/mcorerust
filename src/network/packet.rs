// packet.rs - Определения пакетов Minecraft протокола версии 1.12.2 (protocol 340)
// Содержит структуры и методы сериализации/десериализации для всех используемых пакетов

use bytes::{BytesMut, BufMut, Buf};
use std::io::{Error, ErrorKind, Result};
use crate::network::varint::*;

/// Состояния соединения в протоколе Minecraft
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ConnectionState {
    Handshake,
    Status,
    Login,
    Play,
}

/// Базовый трейт для всех пакетов
pub trait Packet {
    /// ID пакета в протоколе
    fn packet_id() -> i32 where Self: Sized;
    
    /// Сериализация пакета в BytesMut буфер
    fn serialize(&self, buf: &mut BytesMut) -> Result<()>;
    
    /// Десериализация пакета из BytesMut буфера
    fn deserialize(buf: &mut BytesMut) -> Result<Self> where Self: Sized;
}

// ============================================================================
// SERVERBOUND ПАКЕТЫ (от клиента к серверу)
// ============================================================================

pub mod serverbound {
    use super::*;

    /// [Serverbound] Handshake пакет - первый пакет от клиента
    /// Packet ID: 0x00 (в состоянии Handshake)
    #[derive(Debug, Clone)]
    pub struct Handshake {
        pub protocol_version: i32,  // Версия протокола (340 для 1.12.2)
        pub server_address: String, // Адрес сервера
        pub server_port: u16,       // Порт сервера
        pub next_state: i32,        // Следующее состояние (1 = Status, 2 = Login)
    }

    impl Packet for Handshake {
        fn packet_id() -> i32 { 0x00 }

        fn serialize(&self, buf: &mut BytesMut) -> Result<()> {
            write_varint_to_buf(buf, self.protocol_version);
            write_string_to_buf(buf, &self.server_address);
            buf.put_u16(self.server_port);
            write_varint_to_buf(buf, self.next_state);
            Ok(())
        }

        fn deserialize(buf: &mut BytesMut) -> Result<Self> {
            let protocol_version = read_varint_from_buf(buf)?;
            let server_address = read_string_from_buf(buf)?;
            
            if buf.remaining() < 2 {
                return Err(Error::new(ErrorKind::UnexpectedEof, "Недостаточно данных для server_port"));
            }
            let server_port = buf.get_u16();
            
            let next_state = read_varint_from_buf(buf)?;

            Ok(Handshake {
                protocol_version,
                server_address,
                server_port,
                next_state,
            })
        }
    }

    /// [Serverbound] Request пакет для статуса сервера
    /// Packet ID: 0x00 (в состоянии Status)
    #[derive(Debug, Clone)]
    pub struct StatusRequest;

    impl Packet for StatusRequest {
        fn packet_id() -> i32 { 0x00 }

        fn serialize(&self, _buf: &mut BytesMut) -> Result<()> {
            // Пакет не содержит данных
            Ok(())
        }

        fn deserialize(_buf: &mut BytesMut) -> Result<Self> {
            Ok(StatusRequest)
        }
    }

    /// [Serverbound] Ping пакет для измерения задержки
    /// Packet ID: 0x01 (в состоянии Status)
    #[derive(Debug, Clone)]
    pub struct StatusPing {
        pub payload: i64,
    }

    impl Packet for StatusPing {
        fn packet_id() -> i32 { 0x01 }

        fn serialize(&self, buf: &mut BytesMut) -> Result<()> {
            buf.put_i64(self.payload);
            Ok(())
        }

        fn deserialize(buf: &mut BytesMut) -> Result<Self> {
            if buf.remaining() < 8 {
                return Err(Error::new(ErrorKind::UnexpectedEof, "Недостаточно данных для payload"));
            }
            let payload = buf.get_i64();
            Ok(StatusPing { payload })
        }
    }

    /// [Serverbound] Login Start пакет - начало процесса входа
    /// Packet ID: 0x00 (в состоянии Login)
    #[derive(Debug, Clone)]
    pub struct LoginStart {
        pub username: String,
    }

    impl Packet for LoginStart {
        fn packet_id() -> i32 { 0x00 }

        fn serialize(&self, buf: &mut BytesMut) -> Result<()> {
            write_string_to_buf(buf, &self.username);
            Ok(())
        }

        fn deserialize(buf: &mut BytesMut) -> Result<Self> {
            let username = read_string_from_buf(buf)?;
            Ok(LoginStart { username })
        }
    }

    /// [Serverbound] Keep Alive пакет для поддержания соединения
    /// Packet ID: 0x0B (в состоянии Play)
    #[derive(Debug, Clone)]
    pub struct KeepAlive {
        pub keep_alive_id: i64, // Long (8 байт) согласно протоколу 1.12.2
    }

    impl Packet for KeepAlive {
        fn packet_id() -> i32 { 0x0B }

        fn serialize(&self, buf: &mut BytesMut) -> Result<()> {
            buf.put_i64(self.keep_alive_id); // Long (8 байт, big-endian)
            Ok(())
        }

        fn deserialize(buf: &mut BytesMut) -> Result<Self> {
            if buf.remaining() < 8 {
                return Err(Error::new(ErrorKind::UnexpectedEof, "Not enough data for Long"));
            }
            let keep_alive_id = buf.get_i64(); // Long (8 байт, big-endian)
            Ok(KeepAlive { keep_alive_id })
        }
    }

    /// [Serverbound] Player Position пакет - позиция игрока без поворота
    /// Packet ID: 0x0C (в состоянии Play)
    #[derive(Debug, Clone)]
    pub struct PlayerPosition {
        pub x: f64,         // X координата
        pub feet_y: f64,    // Y координата ног игрока
        pub z: f64,         // Z координата
        pub on_ground: bool, // Находится ли игрок на земле
    }

    impl Packet for PlayerPosition {
        fn packet_id() -> i32 { 0x0C }

        fn serialize(&self, buf: &mut BytesMut) -> Result<()> {
            buf.put_f64(self.x);
            buf.put_f64(self.feet_y);
            buf.put_f64(self.z);
            buf.put_u8(if self.on_ground { 1 } else { 0 });
            Ok(())
        }

        fn deserialize(buf: &mut BytesMut) -> Result<Self> {
            if buf.remaining() < 25 { // 8 + 8 + 8 + 1 = 25 байт
                return Err(Error::new(ErrorKind::UnexpectedEof, "Недостаточно данных для PlayerPosition"));
            }
            
            let x = buf.get_f64();
            let feet_y = buf.get_f64();
            let z = buf.get_f64();
            let on_ground = buf.get_u8() != 0;

            Ok(PlayerPosition {
                x, feet_y, z, on_ground,
            })
        }
    }

    /// [Serverbound] Player Position and Look пакет - позиция и поворот игрока
    /// Packet ID: 0x0D (в состоянии Play)
    #[derive(Debug, Clone)]
    pub struct PlayerPositionAndLook {
        pub x: f64,         // X координата
        pub feet_y: f64,    // Y координата ног игрока
        pub z: f64,         // Z координата
        pub yaw: f32,       // Поворот по горизонтали
        pub pitch: f32,     // Поворот по вертикали
        pub on_ground: bool, // Находится ли игрок на земле
    }

    impl Packet for PlayerPositionAndLook {
        fn packet_id() -> i32 { 0x0D }

        fn serialize(&self, buf: &mut BytesMut) -> Result<()> {
            buf.put_f64(self.x);
            buf.put_f64(self.feet_y);
            buf.put_f64(self.z);
            buf.put_f32(self.yaw);
            buf.put_f32(self.pitch);
            buf.put_u8(if self.on_ground { 1 } else { 0 });
            Ok(())
        }

        fn deserialize(buf: &mut BytesMut) -> Result<Self> {
            let available_bytes = buf.remaining();
            println!("[DEBUG] PlayerPositionAndLook: доступно {} байт, минимум требуется 33", available_bytes);
            
            if available_bytes < 33 { // 8 + 8 + 8 + 4 + 4 + 1 = 33 байт
                return Err(Error::new(ErrorKind::UnexpectedEof, 
                    format!("Недостаточно данных для PlayerPositionAndLook: доступно {} байт, требуется минимум 33", available_bytes)));
            }
            
            let x = buf.get_f64();
            let feet_y = buf.get_f64();
            let z = buf.get_f64();
            let yaw = buf.get_f32();
            let pitch = buf.get_f32();
            let on_ground = buf.get_u8() != 0;

            println!("[DEBUG] PlayerPositionAndLook десериализован: x={}, y={}, z={}, yaw={}, pitch={}, on_ground={}", 
                x, feet_y, z, yaw, pitch, on_ground);

            Ok(PlayerPositionAndLook {
                x, feet_y, z, yaw, pitch, on_ground,
            })
        }
    }

    /// [Serverbound] Player Look пакет - только поворот игрока
    /// Packet ID: 0x0E (в состоянии Play)
    #[derive(Debug, Clone)]
    pub struct PlayerLook {
        pub yaw: f32,       // Поворот по горизонтали
        pub pitch: f32,     // Поворот по вертикали
        pub on_ground: bool, // Находится ли игрок на земле
    }

    impl Packet for PlayerLook {
        fn packet_id() -> i32 { 0x0E }

        fn serialize(&self, buf: &mut BytesMut) -> Result<()> {
            buf.put_f32(self.yaw);
            buf.put_f32(self.pitch);
            buf.put_u8(if self.on_ground { 1 } else { 0 });
            Ok(())
        }

        fn deserialize(buf: &mut BytesMut) -> Result<Self> {
            let available_bytes = buf.remaining();
            println!("[DEBUG] PlayerLook: доступно {} байт, минимум требуется 9", available_bytes);
            
            if available_bytes < 9 { // 4 + 4 + 1 = 9 байт
                return Err(Error::new(ErrorKind::UnexpectedEof, 
                    format!("Недостаточно данных для PlayerLook: доступно {} байт, требуется минимум 9", available_bytes)));
            }
            
            let yaw = buf.get_f32();
            let pitch = buf.get_f32();
            let on_ground = buf.get_u8() != 0;

            println!("[DEBUG] PlayerLook десериализован: yaw={}, pitch={}, on_ground={}", 
                yaw, pitch, on_ground);

            Ok(PlayerLook {
                yaw, pitch, on_ground,
            })
        }
    }

    /// [Serverbound] Chat Message пакет - сообщение чата от клиента
    /// Packet ID: 0x02 (в состоянии Play)
    #[derive(Debug, Clone)]
    pub struct ChatMessage {
        pub message: String,  // Текст сообщения (максимум 256 символов)
    }

    impl Packet for ChatMessage {
        fn packet_id() -> i32 { 0x02 }

        fn serialize(&self, buf: &mut BytesMut) -> Result<()> {
            write_string_to_buf(buf, &self.message);
            Ok(())
        }

        fn deserialize(buf: &mut BytesMut) -> Result<Self> {
            let message = read_string_from_buf(buf)?;
            Ok(Self { message })
        }
    }
}

// ============================================================================
// CLIENTBOUND ПАКЕТЫ (от сервера к клиенту)
// ============================================================================

pub mod clientbound {
    use super::*;

    /// [Clientbound] Status Response пакет - ответ на запрос статуса
    /// Packet ID: 0x00 (в состоянии Status)
    #[derive(Debug, Clone)]
    pub struct StatusResponse {
        pub json_response: String,
    }

    impl Packet for StatusResponse {
        fn packet_id() -> i32 { 0x00 }

        fn serialize(&self, buf: &mut BytesMut) -> Result<()> {
            write_string_to_buf(buf, &self.json_response);
            Ok(())
        }

        fn deserialize(buf: &mut BytesMut) -> Result<Self> {
            let json_response = read_string_from_buf(buf)?;
            Ok(StatusResponse { json_response })
        }
    }

    /// [Clientbound] Status Pong пакет - ответ на ping
    /// Packet ID: 0x01 (в состоянии Status)
    #[derive(Debug, Clone)]
    pub struct StatusPong {
        pub payload: i64,
    }

    impl Packet for StatusPong {
        fn packet_id() -> i32 { 0x01 }

        fn serialize(&self, buf: &mut BytesMut) -> Result<()> {
            buf.put_i64(self.payload);
            Ok(())
        }

        fn deserialize(buf: &mut BytesMut) -> Result<Self> {
            if buf.remaining() < 8 {
                return Err(Error::new(ErrorKind::UnexpectedEof, "Недостаточно данных для payload"));
            }
            let payload = buf.get_i64();
            Ok(StatusPong { payload })
        }
    }

    /// [Clientbound] Login Success пакет - успешная авторизация
    /// Packet ID: 0x02 (в состоянии Login)
    #[derive(Debug, Clone)]
    pub struct LoginSuccess {
        pub uuid: [u8; 16],     // UUID игрока
        pub username: String,   // Имя игрока
    }

    impl Packet for LoginSuccess {
        fn packet_id() -> i32 { 0x02 }

        fn serialize(&self, buf: &mut BytesMut) -> Result<()> {
            // UUID передается как строка в формате xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
            let uuid_string = format!(
                "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
                self.uuid[0], self.uuid[1], self.uuid[2], self.uuid[3],
                self.uuid[4], self.uuid[5], self.uuid[6], self.uuid[7],
                self.uuid[8], self.uuid[9], self.uuid[10], self.uuid[11],
                self.uuid[12], self.uuid[13], self.uuid[14], self.uuid[15]
            );
            write_string_to_buf(buf, &uuid_string);
            write_string_to_buf(buf, &self.username);
            Ok(())
        }

        fn deserialize(buf: &mut BytesMut) -> Result<Self> {
            let uuid_string = read_string_from_buf(buf)?;
            let username = read_string_from_buf(buf)?;
            
            // Парсим UUID из строки
            let uuid_clean = uuid_string.replace("-", "");
            if uuid_clean.len() != 32 {
                return Err(Error::new(ErrorKind::InvalidData, "Некорректный формат UUID"));
            }
            
            let mut uuid = [0u8; 16];
            for i in 0..16 {
                let hex_str = &uuid_clean[i*2..i*2+2];
                uuid[i] = u8::from_str_radix(hex_str, 16)
                    .map_err(|_| Error::new(ErrorKind::InvalidData, "Некорректный hex в UUID"))?;
            }

            Ok(LoginSuccess { uuid, username })
        }
    }

    /// [Clientbound] Join Game пакет - вход в игру
    /// Packet ID: 0x23 (в состоянии Play)
    #[derive(Debug, Clone)]
    pub struct JoinGame {
        pub entity_id: i32,         // ID сущности игрока
        pub gamemode: u8,           // Режим игры (0 = Survival, 1 = Creative, 2 = Adventure, 3 = Spectator)
        pub dimension: i32,         // Измерение (-1 = Nether, 0 = Overworld, 1 = End)
        pub difficulty: u8,         // Сложность (0 = Peaceful, 1 = Easy, 2 = Normal, 3 = Hard)
        pub max_players: u8,        // Максимальное количество игроков
        pub level_type: String,     // Тип мира ("default", "flat", "largeBiomes", "amplified", "customized", "buffet", "default_1_1")
        pub reduced_debug_info: bool, // Уменьшенная отладочная информация
    }

    impl Packet for JoinGame {
        fn packet_id() -> i32 { 0x23 }

        fn serialize(&self, buf: &mut BytesMut) -> Result<()> {
            buf.put_i32(self.entity_id);
            buf.put_u8(self.gamemode);
            buf.put_i32(self.dimension);
            buf.put_u8(self.difficulty);
            buf.put_u8(self.max_players);
            write_string_to_buf(buf, &self.level_type);
            buf.put_u8(if self.reduced_debug_info { 1 } else { 0 });
            Ok(())
        }

        fn deserialize(buf: &mut BytesMut) -> Result<Self> {
            if buf.remaining() < 11 {
                return Err(Error::new(ErrorKind::UnexpectedEof, "Недостаточно данных для JoinGame"));
            }
            
            let entity_id = buf.get_i32();
            let gamemode = buf.get_u8();
            let dimension = buf.get_i32();
            let difficulty = buf.get_u8();
            let max_players = buf.get_u8();
            let level_type = read_string_from_buf(buf)?;
            
            if buf.remaining() < 1 {
                return Err(Error::new(ErrorKind::UnexpectedEof, "Недостаточно данных для reduced_debug_info"));
            }
            let reduced_debug_info = buf.get_u8() != 0;

            Ok(JoinGame {
                entity_id,
                gamemode,
                dimension,
                difficulty,
                max_players,
                level_type,
                reduced_debug_info,
            })
        }
    }

    /// [Clientbound] Player Position and Look пакет - позиция и поворот игрока
    /// Packet ID: 0x2F (в состоянии Play)
    #[derive(Debug, Clone)]
    pub struct PlayerPositionAndLook {
        pub x: f64,             // X координата
        pub y: f64,             // Y координата
        pub z: f64,             // Z координата
        pub yaw: f32,           // Поворот по горизонтали
        pub pitch: f32,         // Поворот по вертикали
        pub flags: u8,          // Флаги относительности координат
        pub teleport_id: i32,   // ID телепортации
    }

    impl Packet for PlayerPositionAndLook {
        fn packet_id() -> i32 { 0x2F }

        fn serialize(&self, buf: &mut BytesMut) -> Result<()> {
            buf.put_f64(self.x);
            buf.put_f64(self.y);
            buf.put_f64(self.z);
            buf.put_f32(self.yaw);
            buf.put_f32(self.pitch);
            buf.put_u8(self.flags);
            write_varint_to_buf(buf, self.teleport_id);
            Ok(())
        }

        fn deserialize(buf: &mut BytesMut) -> Result<Self> {
            if buf.remaining() < 33 {
                return Err(Error::new(ErrorKind::UnexpectedEof, "Недостаточно данных для PlayerPositionAndLook"));
            }
            
            let x = buf.get_f64();
            let y = buf.get_f64();
            let z = buf.get_f64();
            let yaw = buf.get_f32();
            let pitch = buf.get_f32();
            let flags = buf.get_u8();
            let teleport_id = read_varint_from_buf(buf)?;

            Ok(PlayerPositionAndLook {
                x, y, z, yaw, pitch, flags, teleport_id,
            })
        }
    }

    /// [Clientbound] Keep Alive пакет для поддержания соединения
    /// Packet ID: 0x1F (в состоянии Play)
    #[derive(Debug, Clone)]
    pub struct KeepAlive {
        pub keep_alive_id: i64, // Long (8 байт) согласно протоколу 1.12.2
    }

    impl Packet for KeepAlive {
        fn packet_id() -> i32 { 0x1F }

        fn serialize(&self, buf: &mut BytesMut) -> Result<()> {
            buf.put_i64(self.keep_alive_id); // Long (8 байт, big-endian)
            Ok(())
        }

        fn deserialize(buf: &mut BytesMut) -> Result<Self> {
            if buf.remaining() < 8 {
                return Err(Error::new(ErrorKind::UnexpectedEof, "Not enough data for Long"));
            }
            let keep_alive_id = buf.get_i64(); // Long (8 байт, big-endian)
            Ok(KeepAlive { keep_alive_id })
        }
    }

    /// [Clientbound] Chunk Data пакет для отправки данных чанка
    /// Packet ID: 0x20 (в состоянии Play)
    #[derive(Debug, Clone)]
    pub struct ChunkData {
        pub chunk_x: i32,              // X координата чанка
        pub chunk_z: i32,              // Z координата чанка
        pub ground_up_continuous: bool, // Полный чанк или частичное обновление
        pub primary_bitmask: i32,       // Битовая маска присутствующих секций
        pub data: Vec<u8>,             // Данные секций чанка
        pub block_entities: Vec<u8>,   // NBT данные блочных сущностей (пустой для минимального чанка)
    }

    impl Packet for ChunkData {
        fn packet_id() -> i32 { 0x20 }

        fn serialize(&self, buf: &mut BytesMut) -> Result<()> {
            // Координаты чанка
            buf.put_i32(self.chunk_x);
            buf.put_i32(self.chunk_z);
            
            // Ground-Up Continuous
            buf.put_u8(if self.ground_up_continuous { 1 } else { 0 });
            
            // Primary Bit Mask
            write_varint_to_buf(buf, self.primary_bitmask);
            
            // Размер данных
            write_varint_to_buf(buf, self.data.len() as i32);
            
            // Данные секций
            buf.extend_from_slice(&self.data);
            
            // Количество блочных сущностей
            write_varint_to_buf(buf, 0); // Всегда 0 для минимального чанка
            
            Ok(())
        }

        fn deserialize(buf: &mut BytesMut) -> Result<Self> {
            if buf.remaining() < 9 {
                return Err(Error::new(ErrorKind::UnexpectedEof, "Недостаточно данных для ChunkData"));
            }
            
            let chunk_x = buf.get_i32();
            let chunk_z = buf.get_i32();
            let ground_up_continuous = buf.get_u8() != 0;
            let primary_bitmask = read_varint_from_buf(buf)?;
            let data_size = read_varint_from_buf(buf)? as usize;
            
            if buf.remaining() < data_size {
                return Err(Error::new(ErrorKind::UnexpectedEof, "Недостаточно данных для chunk data"));
            }
            
            let mut data = vec![0u8; data_size];
            buf.copy_to_slice(&mut data);
            
            let _block_entities_count = read_varint_from_buf(buf)?;
            let block_entities = Vec::new(); // Пустой для минимального чанка
            
            Ok(ChunkData {
                chunk_x,
                chunk_z,
                ground_up_continuous,
                primary_bitmask,
                data,
                block_entities,
            })
        }
    }

    /// [Clientbound] Chat Message пакет - сообщение чата от сервера к клиенту
    /// Packet ID: 0x0F (в состоянии Play)
    #[derive(Debug, Clone)]
    pub struct ChatMessage {
        pub json_data: String,  // JSON данные сообщения
        pub position: u8,       // Позиция сообщения (0 = чат, 1 = системное сообщение, 2 = action bar)
    }

    impl Packet for ChatMessage {
        fn packet_id() -> i32 { 0x0F }

        fn serialize(&self, buf: &mut BytesMut) -> Result<()> {
            write_string_to_buf(buf, &self.json_data);
            buf.put_u8(self.position);
            Ok(())
        }

        fn deserialize(buf: &mut BytesMut) -> Result<Self> {
            let json_data = read_string_from_buf(buf)?;
            let position = buf.get_u8();
            Ok(Self { json_data, position })
        }
    }
}

/// Вспомогательные функции для работы с пакетами

/// Создает полный пакет с заголовком (длина + packet_id + данные)
pub fn create_packet<P: Packet>(packet: &P) -> Result<BytesMut> {
    let mut data_buf = BytesMut::new();
    
    // Записываем ID пакета
    write_varint_to_buf(&mut data_buf, P::packet_id());
    
    // Записываем данные пакета
    packet.serialize(&mut data_buf)?;
    
    // Создаем финальный буфер с длиной
    let mut final_buf = BytesMut::new();
    write_varint_to_buf(&mut final_buf, data_buf.len() as i32);
    final_buf.extend_from_slice(&data_buf);
    
    Ok(final_buf)
}

/// Читает пакет из буфера (возвращает длину, packet_id и данные)
pub fn read_packet_header(buf: &mut BytesMut) -> Result<(i32, i32)> {
    let length = read_varint_from_buf(buf)?;
    let packet_id = read_varint_from_buf(buf)?;
    Ok((length, packet_id))
}

// ============================================================================
// РАСШИРЕНИЕ ФУНКЦИОНАЛЬНОСТИ
// ============================================================================

/*
Для добавления новых пакетов:

1. Создайте структуру пакета в соответствующем модуле (serverbound/clientbound)
2. Реализуйте трейт Packet с правильным packet_id для версии 1.12.2
3. Добавьте обработку в соответствующий модуль состояния (handshake.rs, status.rs, login.rs, play.rs)
4. Обновите логику в connection.rs для обработки нового пакета

Пример добавления нового пакета:

```rust
/// [Clientbound] Новый пакет
/// Packet ID: 0xXX (в состоянии Play)
#[derive(Debug, Clone)]
pub struct NewPacket {
    pub field1: i32,
    pub field2: String,
}

impl Packet for NewPacket {
    fn packet_id() -> i32 { 0xXX }

    fn serialize(&self, buf: &mut BytesMut) -> Result<()> {
        buf.put_i32(self.field1);
        write_string_to_buf(buf, &self.field2);
        Ok(())
    }

    fn deserialize(buf: &mut BytesMut) -> Result<Self> {
        let field1 = buf.get_i32();
        let field2 = read_string_from_buf(buf)?;
        Ok(NewPacket { field1, field2 })
    }
}
```

Важно: всегда проверяйте правильность packet_id для версии протокола 1.12.2 (340)
*/