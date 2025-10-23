// chunk.rs - Минимальная реализация чанка для Minecraft 1.12.2
// Содержит только необходимые данные для отправки клиенту

use bytes::{BytesMut, BufMut};
use crate::network::varint::write_varint_to_buf;
use crate::network::packet::clientbound::ChunkData;
use crate::core::tick::Tickable;
use crate::{log_world, utils::LogLevel};

/// Минимальная секция чанка (16x16x16 блоков)
#[derive(Debug, Clone)]
pub struct ChunkSection {
    pub blocks: [u16; 4096],        // ID блоков (16*16*16 = 4096)
    pub metadata: [u8; 2048],       // Метаданные блоков (4 бита на блок)
    pub block_light: [u8; 2048],    // Освещение от блоков (4 бита на блок)
    pub sky_light: [u8; 2048],      // Освещение от неба (4 бита на блок)
}

impl ChunkSection {
    /// Создает пустую секцию (воздух)
    pub fn empty() -> Self {
        Self {
            blocks: [0; 4096],          // 0 = Air
            metadata: [0; 2048],        // Нет метаданных
            block_light: [0; 2048],     // Нет света от блоков
            sky_light: [0xFF; 2048],    // Максимальный свет от неба
        }
    }

    /// Создает секцию с одним типом блока
    pub fn filled(block_id: u16) -> Self {
        Self {
            blocks: [block_id; 4096],
            metadata: [0; 2048],
            block_light: [0; 2048],
            sky_light: [0xFF; 2048],
        }
    }
}

/// Минимальный чанк 16x16 блоков
#[derive(Debug, Clone)]
pub struct Chunk {
    pub x: i32,                     // X координата чанка
    pub z: i32,                     // Z координата чанка
    pub sections: Vec<ChunkSection>, // Секции чанка (по 16 блоков в высоту)
    pub biomes: [u8; 256],          // Биомы (16x16 = 256)
}

impl Chunk {
    /// Создает полностью пустой чанк (только воздух)
    pub fn empty(x: i32, z: i32) -> Self {
        log_world!(LogLevel::Info, "Создание пустого чанка в координатах ({}, {})", x, z);
        Self {
            x,
            z,
            sections: vec![ChunkSection::empty()], // Только одна секция
            biomes: [1; 256], // Биом Plains (ID = 1)
        }
    }

    /// Создает чанк с одним слоем земли на Y=0
    pub fn with_ground(x: i32, z: i32) -> Self {
        log_world!(LogLevel::Info, "Создание чанка с землей в координатах ({}, {})", x, z);
        let mut section = ChunkSection::empty();
        
        // Заполняем нижний слой (Y=0) блоками земли
        for z_block in 0..16 {
            for x_block in 0..16 {
                let index = y_to_index(0) + z_block * 16 + x_block;
                section.blocks[index] = 2; // Grass Block ID = 2
            }
        }

        log_world!(LogLevel::Debug, "Заполнен нижний слой чанка ({}, {}) блоками земли", x, z);

        Self {
            x,
            z,
            sections: vec![section],
            biomes: [1; 256], // Plains биом
        }
    }

    /// Сериализует чанк в формат пакета Chunk Data (0x20)
    pub fn serialize_packet(&self) -> BytesMut {
        log_world!(LogLevel::Debug, "Сериализация чанка ({}, {}) в пакет", self.x, self.z);
        
        let mut buf = BytesMut::new();

        // Packet ID для Chunk Data в протоколе 1.12.2
        write_varint_to_buf(&mut buf, 0x20);

        // Координаты чанка
        buf.put_i32(self.x);
        buf.put_i32(self.z);

        // Ground-Up Continuous (всегда true для полного чанка)
        buf.put_u8(1);

        // Primary Bit Mask - какие секции присутствуют
        // Для одной секции (секция 0) = 0x01
        let primary_bitmask = (1 << self.sections.len()) - 1;
        write_varint_to_buf(&mut buf, primary_bitmask);

        // Сериализуем данные секций
        let mut section_data = BytesMut::new();
        
        for section in &self.sections {
            // Блоки (2 байта на блок)
            for &block_id in &section.blocks {
                section_data.put_u16(block_id);
            }
            
            // Метаданные блоков
            section_data.extend_from_slice(&section.metadata);
            
            // Освещение от блоков
            section_data.extend_from_slice(&section.block_light);
            
            // Освещение от неба
            section_data.extend_from_slice(&section.sky_light);
        }

        // Биомы (только если Ground-Up Continuous = true)
        section_data.extend_from_slice(&self.biomes);

        // Размер данных секций
        write_varint_to_buf(&mut buf, section_data.len() as i32);
        
        // Данные секций
        buf.extend_from_slice(&section_data);

        // Количество блочных сущностей (всегда 0 для минимального чанка)
        write_varint_to_buf(&mut buf, 0);

        log_world!(LogLevel::Debug, "Завершена сериализация чанка ({}, {}), размер пакета: {} байт", self.x, self.z, buf.len());
        buf
    }

    /// Создает ChunkData пакет для отправки клиенту
    pub fn to_packet(&self) -> ChunkData {
        log_world!(LogLevel::Debug, "Создание ChunkData пакета для чанка ({}, {})", self.x, self.z);
        
        // Сериализуем данные секций
        let mut section_data = Vec::new();
        
        for section in &self.sections {
            // Блоки (2 байта на блок)
            for &block_id in &section.blocks {
                section_data.extend_from_slice(&block_id.to_be_bytes());
            }
            
            // Метаданные блоков
            section_data.extend_from_slice(&section.metadata);
            
            // Освещение от блоков
            section_data.extend_from_slice(&section.block_light);
            
            // Освещение от неба
            section_data.extend_from_slice(&section.sky_light);
        }

        // Биомы (только если Ground-Up Continuous = true)
        section_data.extend_from_slice(&self.biomes);

        log_world!(LogLevel::Debug, "ChunkData пакет для чанка ({}, {}) готов, размер данных: {} байт", self.x, self.z, section_data.len());

        ChunkData {
            chunk_x: self.x,
            chunk_z: self.z,
            ground_up_continuous: true,
            primary_bitmask: (1 << self.sections.len()) - 1,
            data: section_data,
            block_entities: Vec::new(), // Пустой для минимального чанка
        }
    }
}

impl Tickable for Chunk {
    fn tick(&mut self, tick_number: u64) -> std::io::Result<()> {
        // Логируем тик чанка (только для отладки)
        log_world!(LogLevel::Trace, "Тик чанка ({}, {}): #{}", self.x, self.z, tick_number);
        
        // TODO: Здесь будет логика обновления чанка:
        // - Рост растений
        // - Обновление жидкостей
        // - Физика блоков
        
        Ok(())
    }
}

/// Преобразует Y координату в индекс внутри секции
fn y_to_index(y: usize) -> usize {
    (y % 16) * 16 * 16
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_empty_chunk() {
        let chunk = Chunk::empty(0, 0);
        assert_eq!(chunk.x, 0);
        assert_eq!(chunk.z, 0);
        assert_eq!(chunk.sections.len(), 1);
        assert_eq!(chunk.biomes[0], 1);
    }

    #[test]
    fn test_chunk_with_ground() {
        let chunk = Chunk::with_ground(5, -3);
        assert_eq!(chunk.x, 5);
        assert_eq!(chunk.z, -3);
        
        // Проверяем что на Y=0 есть блоки земли
        let first_block = chunk.sections[0].blocks[0];
        assert_eq!(first_block, 2); // Grass Block
    }

    #[test]
    fn test_chunk_serialization() {
        let chunk = Chunk::empty(0, 0);
        let packet = chunk.serialize_packet();
        
        // Пакет должен содержать данные
        assert!(packet.len() > 10);
    }
}