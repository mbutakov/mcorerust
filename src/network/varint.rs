// varint.rs - Реализация кодирования/декодирования типов данных Minecraft протокола
// Включает VarInt, VarLong, String, UUID и базовые примитивы

use bytes::{Buf, BufMut, BytesMut};
use std::io::{Error, ErrorKind, Result};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Читает VarInt из потока данных
/// VarInt - это переменная длина целого числа, используемая в Minecraft протоколе
/// Каждый байт содержит 7 бит данных и 1 бит продолжения
pub async fn read_varint<R: AsyncRead + Unpin>(reader: &mut R) -> Result<i32> {
    let mut value = 0i32;
    let mut position = 0;
    
    loop {
        let byte = reader.read_u8().await?;
        value |= ((byte & 0x7F) as i32) << position;
        
        if (byte & 0x80) == 0 {
            break;
        }
        
        position += 7;
        if position >= 32 {
            return Err(Error::new(ErrorKind::InvalidData, "VarInt слишком большой"));
        }
    }
    
    Ok(value)
}

/// Записывает VarInt в поток данных
pub async fn write_varint<W: AsyncWrite + Unpin>(writer: &mut W, mut value: i32) -> Result<()> {
    loop {
        let mut byte = (value & 0x7F) as u8;
        value >>= 7;
        
        if value != 0 {
            byte |= 0x80;
        }
        
        writer.write_u8(byte).await?;
        
        if value == 0 {
            break;
        }
    }
    
    Ok(())
}

/// Читает VarLong из потока данных (аналогично VarInt, но для 64-битных чисел)
pub async fn read_varlong<R: AsyncRead + Unpin>(reader: &mut R) -> Result<i64> {
    let mut value = 0i64;
    let mut position = 0;
    
    loop {
        let byte = reader.read_u8().await?;
        value |= ((byte & 0x7F) as i64) << position;
        
        if (byte & 0x80) == 0 {
            break;
        }
        
        position += 7;
        if position >= 64 {
            return Err(Error::new(ErrorKind::InvalidData, "VarLong слишком большой"));
        }
    }
    
    Ok(value)
}

/// Записывает VarLong в поток данных
pub async fn write_varlong<W: AsyncWrite + Unpin>(writer: &mut W, mut value: i64) -> Result<()> {
    loop {
        let mut byte = (value & 0x7F) as u8;
        value >>= 7;
        
        if value != 0 {
            byte |= 0x80;
        }
        
        writer.write_u8(byte).await?;
        
        if value == 0 {
            break;
        }
    }
    
    Ok(())
}

/// Читает строку из потока данных
/// Формат: VarInt (длина) + UTF-8 байты
pub async fn read_string<R: AsyncRead + Unpin>(reader: &mut R) -> Result<String> {
    let length = read_varint(reader).await? as usize;
    
    if length > 32767 {
        return Err(Error::new(ErrorKind::InvalidData, "Строка слишком длинная"));
    }
    
    let mut buffer = vec![0u8; length];
    reader.read_exact(&mut buffer).await?;
    
    String::from_utf8(buffer)
        .map_err(|_| Error::new(ErrorKind::InvalidData, "Некорректная UTF-8 строка"))
}

/// Записывает строку в поток данных
pub async fn write_string<W: AsyncWrite + Unpin>(writer: &mut W, value: &str) -> Result<()> {
    let bytes = value.as_bytes();
    write_varint(writer, bytes.len() as i32).await?;
    writer.write_all(bytes).await?;
    Ok(())
}

/// Читает UUID из потока данных (16 байт)
pub async fn read_uuid<R: AsyncRead + Unpin>(reader: &mut R) -> Result<[u8; 16]> {
    let mut uuid = [0u8; 16];
    reader.read_exact(&mut uuid).await?;
    Ok(uuid)
}

/// Записывает UUID в поток данных
pub async fn write_uuid<W: AsyncWrite + Unpin>(writer: &mut W, uuid: &[u8; 16]) -> Result<()> {
    writer.write_all(uuid).await?;
    Ok(())
}

/// Читает 32-битное целое число (big-endian)
pub async fn read_i32<R: AsyncRead + Unpin>(reader: &mut R) -> Result<i32> {
    Ok(reader.read_i32().await?)
}

/// Записывает 32-битное целое число (big-endian)
pub async fn write_i32<W: AsyncWrite + Unpin>(writer: &mut W, value: i32) -> Result<()> {
    writer.write_i32(value).await?;
    Ok(())
}

/// Читает 64-битное целое число (big-endian)
pub async fn read_i64<R: AsyncRead + Unpin>(reader: &mut R) -> Result<i64> {
    Ok(reader.read_i64().await?)
}

/// Записывает 64-битное целое число (big-endian)
pub async fn write_i64<W: AsyncWrite + Unpin>(writer: &mut W, value: i64) -> Result<()> {
    writer.write_i64(value).await?;
    Ok(())
}

/// Читает 32-битное число с плавающей точкой (big-endian)
pub async fn read_f32<R: AsyncRead + Unpin>(reader: &mut R) -> Result<f32> {
    Ok(reader.read_f32().await?)
}

/// Записывает 32-битное число с плавающей точкой (big-endian)
pub async fn write_f32<W: AsyncWrite + Unpin>(writer: &mut W, value: f32) -> Result<()> {
    writer.write_f32(value).await?;
    Ok(())
}

/// Читает 64-битное число с плавающей точкой (big-endian)
pub async fn read_f64<R: AsyncRead + Unpin>(reader: &mut R) -> Result<f64> {
    Ok(reader.read_f64().await?)
}

/// Записывает 64-битное число с плавающей точкой (big-endian)
pub async fn write_f64<W: AsyncWrite + Unpin>(writer: &mut W, value: f64) -> Result<()> {
    writer.write_f64(value).await?;
    Ok(())
}

/// Читает булево значение (1 байт: 0x00 = false, 0x01 = true)
pub async fn read_bool<R: AsyncRead + Unpin>(reader: &mut R) -> Result<bool> {
    let byte = reader.read_u8().await?;
    Ok(byte != 0)
}

/// Записывает булево значение
pub async fn write_bool<W: AsyncWrite + Unpin>(writer: &mut W, value: bool) -> Result<()> {
    writer.write_u8(if value { 1 } else { 0 }).await?;
    Ok(())
}

/// Читает один байт
pub async fn read_u8<R: AsyncRead + Unpin>(reader: &mut R) -> Result<u8> {
    Ok(reader.read_u8().await?)
}

/// Записывает один байт
pub async fn write_u8<W: AsyncWrite + Unpin>(writer: &mut W, value: u8) -> Result<()> {
    writer.write_u8(value).await?;
    Ok(())
}

/// Вспомогательные функции для работы с BytesMut (используется в packet.rs)

/// Записывает VarInt в BytesMut буфер
pub fn write_varint_to_buf(buf: &mut BytesMut, mut value: i32) {
    loop {
        let mut byte = (value & 0x7F) as u8;
        value >>= 7;
        
        if value != 0 {
            byte |= 0x80;
        }
        
        buf.put_u8(byte);
        
        if value == 0 {
            break;
        }
    }
}

/// Читает VarInt из BytesMut буфера
pub fn read_varint_from_buf(buf: &mut BytesMut) -> Result<i32> {
    let mut value = 0i32;
    let mut position = 0;
    
    loop {
        if !buf.has_remaining() {
            return Err(Error::new(ErrorKind::UnexpectedEof, "Недостаточно данных для VarInt"));
        }
        
        let byte = buf.get_u8();
        value |= ((byte & 0x7F) as i32) << position;
        
        if (byte & 0x80) == 0 {
            break;
        }
        
        position += 7;
        if position >= 32 {
            return Err(Error::new(ErrorKind::InvalidData, "VarInt слишком большой"));
        }
    }
    
    Ok(value)
}

/// Записывает строку в BytesMut буфер
pub fn write_string_to_buf(buf: &mut BytesMut, value: &str) {
    let bytes = value.as_bytes();
    write_varint_to_buf(buf, bytes.len() as i32);
    buf.put_slice(bytes);
}

/// Читает строку из BytesMut буфера
pub fn read_string_from_buf(buf: &mut BytesMut) -> Result<String> {
    let length = read_varint_from_buf(buf)? as usize;
    
    if length > 32767 {
        return Err(Error::new(ErrorKind::InvalidData, "Строка слишком длинная"));
    }
    
    if buf.remaining() < length {
        return Err(Error::new(ErrorKind::UnexpectedEof, "Недостаточно данных для строки"));
    }
    
    let mut string_bytes = vec![0u8; length];
    buf.copy_to_slice(&mut string_bytes);
    
    String::from_utf8(string_bytes)
        .map_err(|_| Error::new(ErrorKind::InvalidData, "Некорректная UTF-8 строка"))
}

/// Записывает UUID в BytesMut буфер
pub fn write_uuid_to_buf(buf: &mut BytesMut, uuid: &[u8; 16]) {
    buf.put_slice(uuid);
}

/// Читает VarInt из Cursor (для работы с буферами)
pub fn read_varint_from_cursor<T: AsRef<[u8]>>(cursor: &mut std::io::Cursor<T>) -> Result<i32> {
    use std::io::Read;
    
    let mut value = 0i32;
    let mut position = 0;
    
    loop {
        let mut byte_buf = [0u8; 1];
        match cursor.read_exact(&mut byte_buf) {
            Ok(()) => {
                let byte = byte_buf[0];
                value |= ((byte & 0x7F) as i32) << position;
                
                if (byte & 0x80) == 0 {
                    break;
                }
                
                position += 7;
                if position >= 32 {
                    return Err(Error::new(ErrorKind::InvalidData, "VarInt слишком большой"));
                }
            },
            Err(_) => return Err(Error::new(ErrorKind::UnexpectedEof, "Недостаточно данных для VarInt")),
        }
    }
    
    Ok(value)
}

/// Читает UUID из буфера (16 байт)
pub fn read_uuid_from_buf(buf: &mut BytesMut) -> Result<[u8; 16]> {
    if buf.remaining() < 16 {
        return Err(Error::new(ErrorKind::UnexpectedEof, "Недостаточно данных для UUID"));
    }
    
    let mut uuid = [0u8; 16];
    buf.copy_to_slice(&mut uuid);
    Ok(uuid)
}