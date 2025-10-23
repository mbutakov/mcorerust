// core/tick.rs - Тик-система сервера
// Реализует фиксированный цикл обновлений с частотой 150 TPS (~6.66ms на тик)

use std::time::{Duration, Instant};
use std::sync::atomic::{AtomicU64, AtomicBool, Ordering};
use std::sync::Arc;
use tokio::time::{sleep, interval, MissedTickBehavior};
use crate::{log_core, utils::LogLevel};

/// Константы тик-системы
pub const TARGET_TPS: u64 = 150;
pub const TICK_DURATION_MS: u64 = 1000 / TARGET_TPS; // ~6.66ms
pub const TICK_DURATION: Duration = Duration::from_millis(TICK_DURATION_MS);

/// Статистика производительности тик-системы
#[derive(Debug, Clone)]
pub struct TickStats {
    /// Текущий номер тика
    pub current_tick: u64,
    /// Фактический TPS за последнюю секунду
    pub actual_tps: f64,
    /// Среднее время выполнения тика в микросекундах
    pub avg_tick_time_us: u64,
    /// Максимальное время выполнения тика в микросекундах
    pub max_tick_time_us: u64,
    /// Количество пропущенных тиков
    pub missed_ticks: u64,
    /// Время работы сервера в секундах
    pub uptime_seconds: u64,
}

impl Default for TickStats {
    fn default() -> Self {
        Self {
            current_tick: 0,
            actual_tps: 0.0,
            avg_tick_time_us: 0,
            max_tick_time_us: 0,
            missed_ticks: 0,
            uptime_seconds: 0,
        }
    }
}

/// Основная структура тик-системы
pub struct TickSystem {
    /// Текущий номер тика
    current_tick: AtomicU64,
    /// Флаг работы системы
    running: AtomicBool,
    /// Время запуска системы
    start_time: Instant,
    /// Статистика производительности
    stats: Arc<std::sync::Mutex<TickStats>>,
    /// Буфер времени выполнения тиков для расчета среднего
    tick_times: Arc<std::sync::Mutex<Vec<u64>>>,
}

impl TickSystem {
    /// Создает новую тик-систему
    pub fn new() -> Self {
        log_core!(LogLevel::Info, "Инициализация тик-системы с частотой {} TPS", TARGET_TPS);
        
        Self {
            current_tick: AtomicU64::new(0),
            running: AtomicBool::new(false),
            start_time: Instant::now(),
            stats: Arc::new(std::sync::Mutex::new(TickStats::default())),
            tick_times: Arc::new(std::sync::Mutex::new(Vec::with_capacity(TARGET_TPS as usize))),
        }
    }

    /// Запускает тик-систему
    pub async fn start<F, Fut>(&self, mut tick_handler: F) -> std::io::Result<()>
    where
        F: FnMut(u64) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = std::io::Result<()>> + Send,
    {
        self.running.store(true, Ordering::SeqCst);
        log_core!(LogLevel::Info, "Запуск тик-системы с интервалом {}ms", TICK_DURATION_MS);

        // Создаем интервал с фиксированной частотой
        let mut interval = interval(TICK_DURATION);
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);

        // Переменные для статистики
        let mut last_stats_update = Instant::now();
        let mut ticks_in_last_second = 0u64;
        let mut last_second_start = Instant::now();

        while self.running.load(Ordering::SeqCst) {
            // Ждем следующий тик
            interval.tick().await;
            
            let tick_start = Instant::now();
            let current_tick = self.current_tick.fetch_add(1, Ordering::SeqCst) + 1;

            // Выполняем тик
            if let Err(e) = tick_handler(current_tick).await {
                log_core!(LogLevel::Error, "Ошибка выполнения тика {}: {}", current_tick, e);
                continue;
            }

            let tick_duration = tick_start.elapsed();
            let tick_time_us = tick_duration.as_micros() as u64;

            // Обновляем статистику времени выполнения
            self.update_tick_timing(tick_time_us);

            // Подсчитываем TPS
            ticks_in_last_second += 1;
            if last_second_start.elapsed() >= Duration::from_secs(1) {
                let actual_tps = ticks_in_last_second as f64;
                self.update_tps_stats(current_tick, actual_tps);
                
                ticks_in_last_second = 0;
                last_second_start = Instant::now();
            }

            // Логируем статистику каждые 5 секунд для тестирования
            if last_stats_update.elapsed() >= Duration::from_secs(5) {
                self.log_performance_stats();
                last_stats_update = Instant::now();
            }

            // Предупреждение о медленных тиках
            if tick_time_us > TICK_DURATION.as_micros() as u64 {
                log_core!(LogLevel::Warn, 
                    "Медленный тик {}: {}μs (лимит: {}μs)", 
                    current_tick, tick_time_us, TICK_DURATION.as_micros()
                );
            }
        }

        log_core!(LogLevel::Info, "Тик-система остановлена");
        Ok(())
    }

    /// Запускает тик-систему с менеджером тикаемых объектов
    /// Запускает основной цикл тик-системы с конфигурируемым логированием
    pub async fn start_tick_loop_with_config(&self, tick_manager: Arc<std::sync::Mutex<TickManager>>, log_tps: u32) -> std::io::Result<()> {
        self.running.store(true, Ordering::SeqCst);
        log_core!(LogLevel::Info, "Запуск тик-системы с интервалом {}ms, логирование каждого {}-го тика", TICK_DURATION_MS, log_tps);

        // Создаем интервал с фиксированной частотой
        let mut interval = interval(TICK_DURATION);
        interval.set_missed_tick_behavior(MissedTickBehavior::Skip);

        // Переменные для статистики
        let mut last_stats_update = Instant::now();
        let mut ticks_in_last_second = 0u64;
        let mut last_second_start = Instant::now();

        while self.running.load(Ordering::SeqCst) {
            // Ждем следующий тик
            interval.tick().await;
            
            let tick_start = Instant::now();
            let current_tick = self.current_tick.fetch_add(1, Ordering::SeqCst) + 1;

            // Выполняем тик для всех объектов
            if let Ok(mut manager) = tick_manager.lock() {
                if let Err(e) = manager.tick_all_with_logging(current_tick, log_tps) {
                    log_core!(LogLevel::Error, "Ошибка выполнения тика {}: {}", current_tick, e);
                }
            }

            let tick_duration = tick_start.elapsed();
            let tick_time_us = tick_duration.as_micros() as u64;

            // Обновляем статистику времени выполнения
            self.update_tick_timing(tick_time_us);

            // Подсчитываем TPS
            ticks_in_last_second += 1;
            if last_second_start.elapsed() >= Duration::from_secs(1) {
                let actual_tps = ticks_in_last_second as f64;
                self.update_tps_stats(current_tick, actual_tps);
                
                ticks_in_last_second = 0;
                last_second_start = Instant::now();
            }

            // Логируем статистику каждые 5 секунд для тестирования
            if last_stats_update.elapsed() >= Duration::from_secs(5) {
                self.log_performance_stats();
                last_stats_update = Instant::now();
            }

            // Предупреждение о медленных тиках
            if tick_time_us > TICK_DURATION.as_micros() as u64 {
                log_core!(LogLevel::Warn, 
                    "Медленный тик {}: {}μs (лимит: {}μs)", 
                    current_tick, tick_time_us, TICK_DURATION.as_micros()
                );
            }
        }

        log_core!(LogLevel::Info, "Тик-система остановлена");
        Ok(())
    }

    /// Запускает основной цикл тик-системы (устаревший метод для обратной совместимости)
    pub async fn start_tick_loop(&self, tick_manager: Arc<std::sync::Mutex<TickManager>>) -> std::io::Result<()> {
        self.start_tick_loop_with_config(tick_manager, 20).await
    }

    /// Останавливает тик-систему
    pub fn stop(&self) {
        log_core!(LogLevel::Info, "Остановка тик-системы");
        self.running.store(false, Ordering::SeqCst);
    }

    /// Возвращает текущий номер тика
    pub fn get_current_tick(&self) -> u64 {
        self.current_tick.load(Ordering::SeqCst)
    }

    /// Возвращает статистику производительности
    pub fn get_stats(&self) -> TickStats {
        self.stats.lock().unwrap().clone()
    }

    /// Проверяет, работает ли система
    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }

    /// Обновляет статистику времени выполнения тиков
    fn update_tick_timing(&self, tick_time_us: u64) {
        let mut tick_times = self.tick_times.lock().unwrap();
        tick_times.push(tick_time_us);

        // Ограничиваем размер буфера
        if tick_times.len() > TARGET_TPS as usize {
            tick_times.remove(0);
        }

        // Обновляем статистику
        let mut stats = self.stats.lock().unwrap();
        if tick_time_us > stats.max_tick_time_us {
            stats.max_tick_time_us = tick_time_us;
        }

        // Рассчитываем среднее время
        if !tick_times.is_empty() {
            stats.avg_tick_time_us = tick_times.iter().sum::<u64>() / tick_times.len() as u64;
        }
    }

    /// Обновляет статистику TPS
    fn update_tps_stats(&self, current_tick: u64, actual_tps: f64) {
        let mut stats = self.stats.lock().unwrap();
        stats.current_tick = current_tick;
        stats.actual_tps = actual_tps;
        stats.uptime_seconds = self.start_time.elapsed().as_secs();

        // Подсчитываем пропущенные тики
        if actual_tps < TARGET_TPS as f64 * 0.95 {
            stats.missed_ticks += (TARGET_TPS as f64 - actual_tps) as u64;
        }
    }

    /// Логирует статистику производительности
    fn log_performance_stats(&self) {
        let stats = self.stats.lock().unwrap();
        log_core!(LogLevel::Info, 
            "Статистика тик-системы: Тик #{}, TPS: {:.1}/{}, Среднее время: {}μs, Макс: {}μs, Пропущено: {}, Время работы: {}с",
            stats.current_tick,
            stats.actual_tps,
            TARGET_TPS,
            stats.avg_tick_time_us,
            stats.max_tick_time_us,
            stats.missed_ticks,
            stats.uptime_seconds
        );
    }
}

/// Трейт для объектов, которые могут обновляться каждый тик
pub trait Tickable: Send + Sync {
    /// Вызывается каждый тик для обновления состояния
    fn tick(&mut self, tick_number: u64) -> std::io::Result<()>;
    
    /// Выполняет тик с конфигурируемым логированием
    fn tick_with_logging(&mut self, tick_number: u64, log_tps: u32) -> std::io::Result<()> {
        self.tick(tick_number)
    }
}

/// Менеджер тикаемых объектов
pub struct TickManager {
    /// Список объектов для обновления
    tickables: Vec<Box<dyn Tickable + Send>>,
}

impl TickManager {
    /// Создает новый менеджер
    pub fn new() -> Self {
        Self {
            tickables: Vec::new(),
        }
    }

    /// Добавляет объект для тикания
    pub fn add_tickable(&mut self, tickable: Box<dyn Tickable + Send>) {
        self.tickables.push(tickable);
    }

    /// Выполняет тик для всех зарегистрированных объектов с конфигурируемым логированием
    pub fn tick_all_with_logging(&mut self, tick_number: u64, log_tps: u32) -> std::io::Result<()> {
        for tickable in &mut self.tickables {
            if let Err(e) = tickable.tick_with_logging(tick_number, log_tps) {
                log_core!(LogLevel::Error, "Ошибка тика объекта: {}", e);
                // Продолжаем выполнение других объектов
            }
        }
        Ok(())
    }

    /// Выполняет тик для всех зарегистрированных объектов (устаревший метод)
    pub fn tick_all(&mut self, tick_number: u64) -> std::io::Result<()> {
        self.tick_all_with_logging(tick_number, 20)
    }

    /// Возвращает количество зарегистрированных объектов
    pub fn count(&self) -> usize {
        self.tickables.len()
    }
}