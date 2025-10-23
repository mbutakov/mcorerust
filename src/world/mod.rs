// world/mod.rs - Модуль управления миром
// Содержит логику мира, чанков, блоков и генерации

pub mod chunk;

pub use chunk::{Chunk, ChunkSection};
use crate::core::tick::Tickable;
use crate::{log_world, utils::LogLevel};
use std::collections::HashMap;

/// Менеджер мира, управляющий всеми чанками
pub struct WorldManager {
    chunks: HashMap<(i32, i32), Chunk>,
    loaded_chunks: Vec<(i32, i32)>,
}

impl WorldManager {
    /// Создает новый менеджер мира
    pub fn new() -> Self {
        log_world!(LogLevel::Info, "Создан новый менеджер мира");
        Self {
            chunks: HashMap::new(),
            loaded_chunks: Vec::new(),
        }
    }

    /// Загружает чанк в мир
    pub fn load_chunk(&mut self, x: i32, z: i32) {
        if !self.chunks.contains_key(&(x, z)) {
            let chunk = Chunk::with_ground(x, z);
            self.chunks.insert((x, z), chunk);
            self.loaded_chunks.push((x, z));
            log_world!(LogLevel::Debug, "Загружен чанк ({}, {})", x, z);
        }
    }

    /// Выгружает чанк из мира
    pub fn unload_chunk(&mut self, x: i32, z: i32) {
        if self.chunks.remove(&(x, z)).is_some() {
            self.loaded_chunks.retain(|&pos| pos != (x, z));
            log_world!(LogLevel::Debug, "Выгружен чанк ({}, {})", x, z);
        }
    }

    /// Получает чанк по координатам
    pub fn get_chunk(&self, x: i32, z: i32) -> Option<&Chunk> {
        self.chunks.get(&(x, z))
    }

    /// Получает мутабельную ссылку на чанк
    pub fn get_chunk_mut(&mut self, x: i32, z: i32) -> Option<&mut Chunk> {
        self.chunks.get_mut(&(x, z))
    }

    /// Возвращает список загруженных чанков
    pub fn get_loaded_chunks(&self) -> &Vec<(i32, i32)> {
        &self.loaded_chunks
    }
}

impl Tickable for WorldManager {
    fn tick(&mut self, tick_number: u64) -> std::io::Result<()> {
        // Тикаем все загруженные чанки
        for chunk in self.chunks.values_mut() {
            chunk.tick(tick_number)?;
        }
        
        log_world!(LogLevel::Trace, "Тик мира: {} чанков обновлено", self.chunks.len());
        Ok(())
    }
    
    fn tick_with_logging(&mut self, tick_number: u64, log_tps: u32) -> std::io::Result<()> {
        // Тикаем все загруженные чанки
        for chunk in self.chunks.values_mut() {
            chunk.tick(tick_number)?;
        }
        
        // Логируем с частотой log_tps (например, при log_tps=20 и TARGET_TPS=150, логируем каждые 150/20=7.5 тиков)
          if tick_number % log_tps as u64 == 0 {
            log_world!(LogLevel::Trace, "Тик мира: {} чанков обновлено", self.chunks.len());
        }
        Ok(())
    }
}