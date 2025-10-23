// core/mod.rs - Основные компоненты сервера

pub mod server;
pub mod tick;
pub mod session;
pub mod events;
pub mod gameloop;

pub use server::{MinecraftServer, ServerConfig};
pub use tick::{TickSystem, TickManager, Tickable, TickStats, TARGET_TPS, TICK_DURATION};
pub use session::{SessionManager, PlayerSession, Position};
pub use gameloop::GameLoop;
// Содержит базовую логику сервера, управление состояниями, тик-систему, события и игровой цикл