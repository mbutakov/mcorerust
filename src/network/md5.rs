// MD5 хеширование для генерации offline UUID
// Простая реализация MD5 алгоритма без внешних зависимостей

/// Простая реализация MD5 хеширования
/// Используется для генерации детерминированных UUID в offline режиме
pub struct Md5 {
    state: [u32; 4],
    count: [u32; 2],
    buffer: [u8; 64],
}

impl Md5 {
    /// Создает новый экземпляр MD5 хешера
    pub fn new() -> Self {
        Self {
            // Начальные значения MD5
            state: [0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476],
            count: [0, 0],
            buffer: [0; 64],
        }
    }

    /// Обновляет хеш с новыми данными
    pub fn update(&mut self, input: &[u8]) {
        let mut index = ((self.count[0] >> 3) & 0x3f) as usize;
        
        // Обновляем счетчик битов
        self.count[0] = self.count[0].wrapping_add((input.len() as u32) << 3);
        if self.count[0] < ((input.len() as u32) << 3) {
            self.count[1] = self.count[1].wrapping_add(1);
        }
        self.count[1] = self.count[1].wrapping_add((input.len() as u32) >> 29);

        let part_len = 64 - index;
        let mut i = 0;

        // Обрабатываем данные блоками по 64 байта
        if input.len() >= part_len {
            self.buffer[index..64].copy_from_slice(&input[0..part_len]);
            let buffer_copy = self.buffer;
            self.transform(&buffer_copy);

            i = part_len;
            while i + 63 < input.len() {
                let mut block = [0u8; 64];
                block.copy_from_slice(&input[i..i + 64]);
                self.transform(&block);
                i += 64;
            }
            index = 0;
        }

        // Сохраняем оставшиеся данные в буфере
        if i < input.len() {
            let remaining = input.len() - i;
            self.buffer[index..index + remaining].copy_from_slice(&input[i..]);
        }
    }

    /// Завершает хеширование и возвращает результат
    pub fn finalize(mut self) -> [u8; 16] {
        // Padding
        let mut bits = [0u8; 8];
        self.encode(&mut bits, &self.count, 8);

        let index = ((self.count[0] >> 3) & 0x3f) as usize;
        let pad_len = if index < 56 { 56 - index } else { 120 - index };
        
        let mut padding = vec![0x80u8];
        padding.extend(vec![0u8; pad_len - 1]);
        self.update(&padding);
        self.update(&bits);

        // Кодируем финальный результат
        let mut digest = [0u8; 16];
        self.encode(&mut digest, &self.state, 16);
        digest
    }

    /// Основная функция трансформации MD5
    fn transform(&mut self, block: &[u8; 64]) {
        let mut a = self.state[0];
        let mut b = self.state[1];
        let mut c = self.state[2];
        let mut d = self.state[3];

        let mut x = [0u32; 16];
        self.decode(&mut x, block, 64);

        // Раунд 1
        a = Self::ff(a, b, c, d, x[0], 7, 0xd76aa478);
        d = Self::ff(d, a, b, c, x[1], 12, 0xe8c7b756);
        c = Self::ff(c, d, a, b, x[2], 17, 0x242070db);
        b = Self::ff(b, c, d, a, x[3], 22, 0xc1bdceee);
        a = Self::ff(a, b, c, d, x[4], 7, 0xf57c0faf);
        d = Self::ff(d, a, b, c, x[5], 12, 0x4787c62a);
        c = Self::ff(c, d, a, b, x[6], 17, 0xa8304613);
        b = Self::ff(b, c, d, a, x[7], 22, 0xfd469501);
        a = Self::ff(a, b, c, d, x[8], 7, 0x698098d8);
        d = Self::ff(d, a, b, c, x[9], 12, 0x8b44f7af);
        c = Self::ff(c, d, a, b, x[10], 17, 0xffff5bb1);
        b = Self::ff(b, c, d, a, x[11], 22, 0x895cd7be);
        a = Self::ff(a, b, c, d, x[12], 7, 0x6b901122);
        d = Self::ff(d, a, b, c, x[13], 12, 0xfd987193);
        c = Self::ff(c, d, a, b, x[14], 17, 0xa679438e);
        b = Self::ff(b, c, d, a, x[15], 22, 0x49b40821);

        // Раунд 2
        a = Self::gg(a, b, c, d, x[1], 5, 0xf61e2562);
        d = Self::gg(d, a, b, c, x[6], 9, 0xc040b340);
        c = Self::gg(c, d, a, b, x[11], 14, 0x265e5a51);
        b = Self::gg(b, c, d, a, x[0], 20, 0xe9b6c7aa);
        a = Self::gg(a, b, c, d, x[5], 5, 0xd62f105d);
        d = Self::gg(d, a, b, c, x[10], 9, 0x02441453);
        c = Self::gg(c, d, a, b, x[15], 14, 0xd8a1e681);
        b = Self::gg(b, c, d, a, x[4], 20, 0xe7d3fbc8);
        a = Self::gg(a, b, c, d, x[9], 5, 0x21e1cde6);
        d = Self::gg(d, a, b, c, x[14], 9, 0xc33707d6);
        c = Self::gg(c, d, a, b, x[3], 14, 0xf4d50d87);
        b = Self::gg(b, c, d, a, x[8], 20, 0x455a14ed);
        a = Self::gg(a, b, c, d, x[13], 5, 0xa9e3e905);
        d = Self::gg(d, a, b, c, x[2], 9, 0xfcefa3f8);
        c = Self::gg(c, d, a, b, x[7], 14, 0x676f02d9);
        b = Self::gg(b, c, d, a, x[12], 20, 0x8d2a4c8a);

        // Раунд 3
        a = Self::hh(a, b, c, d, x[5], 4, 0xfffa3942);
        d = Self::hh(d, a, b, c, x[8], 11, 0x8771f681);
        c = Self::hh(c, d, a, b, x[11], 16, 0x6d9d6122);
        b = Self::hh(b, c, d, a, x[14], 23, 0xfde5380c);
        a = Self::hh(a, b, c, d, x[1], 4, 0xa4beea44);
        d = Self::hh(d, a, b, c, x[4], 11, 0x4bdecfa9);
        c = Self::hh(c, d, a, b, x[7], 16, 0xf6bb4b60);
        b = Self::hh(b, c, d, a, x[10], 23, 0xbebfbc70);
        a = Self::hh(a, b, c, d, x[13], 4, 0x289b7ec6);
        d = Self::hh(d, a, b, c, x[0], 11, 0xeaa127fa);
        c = Self::hh(c, d, a, b, x[3], 16, 0xd4ef3085);
        b = Self::hh(b, c, d, a, x[6], 23, 0x04881d05);
        a = Self::hh(a, b, c, d, x[9], 4, 0xd9d4d039);
        d = Self::hh(d, a, b, c, x[12], 11, 0xe6db99e5);
        c = Self::hh(c, d, a, b, x[15], 16, 0x1fa27cf8);
        b = Self::hh(b, c, d, a, x[2], 23, 0xc4ac5665);

        // Раунд 4
        a = Self::ii(a, b, c, d, x[0], 6, 0xf4292244);
        d = Self::ii(d, a, b, c, x[7], 10, 0x432aff97);
        c = Self::ii(c, d, a, b, x[14], 15, 0xab9423a7);
        b = Self::ii(b, c, d, a, x[5], 21, 0xfc93a039);
        a = Self::ii(a, b, c, d, x[12], 6, 0x655b59c3);
        d = Self::ii(d, a, b, c, x[3], 10, 0x8f0ccc92);
        c = Self::ii(c, d, a, b, x[10], 15, 0xffeff47d);
        b = Self::ii(b, c, d, a, x[1], 21, 0x85845dd1);
        a = Self::ii(a, b, c, d, x[8], 6, 0x6fa87e4f);
        d = Self::ii(d, a, b, c, x[15], 10, 0xfe2ce6e0);
        c = Self::ii(c, d, a, b, x[6], 15, 0xa3014314);
        b = Self::ii(b, c, d, a, x[13], 21, 0x4e0811a1);
        a = Self::ii(a, b, c, d, x[4], 6, 0xf7537e82);
        d = Self::ii(d, a, b, c, x[11], 10, 0xbd3af235);
        c = Self::ii(c, d, a, b, x[2], 15, 0x2ad7d2bb);
        b = Self::ii(b, c, d, a, x[9], 21, 0xeb86d391);

        self.state[0] = self.state[0].wrapping_add(a);
        self.state[1] = self.state[1].wrapping_add(b);
        self.state[2] = self.state[2].wrapping_add(c);
        self.state[3] = self.state[3].wrapping_add(d);
    }

    // MD5 вспомогательные функции
    fn f(x: u32, y: u32, z: u32) -> u32 {
        (x & y) | (!x & z)
    }

    fn g(x: u32, y: u32, z: u32) -> u32 {
        (x & z) | (y & !z)
    }

    fn h(x: u32, y: u32, z: u32) -> u32 {
        x ^ y ^ z
    }

    fn i(x: u32, y: u32, z: u32) -> u32 {
        y ^ (x | !z)
    }

    fn rotleft(value: u32, amount: u32) -> u32 {
        (value << amount) | (value >> (32 - amount))
    }

    fn ff(a: u32, b: u32, c: u32, d: u32, x: u32, s: u32, ac: u32) -> u32 {
        let a = a.wrapping_add(Self::f(b, c, d)).wrapping_add(x).wrapping_add(ac);
        Self::rotleft(a, s).wrapping_add(b)
    }

    fn gg(a: u32, b: u32, c: u32, d: u32, x: u32, s: u32, ac: u32) -> u32 {
        let a = a.wrapping_add(Self::g(b, c, d)).wrapping_add(x).wrapping_add(ac);
        Self::rotleft(a, s).wrapping_add(b)
    }

    fn hh(a: u32, b: u32, c: u32, d: u32, x: u32, s: u32, ac: u32) -> u32 {
        let a = a.wrapping_add(Self::h(b, c, d)).wrapping_add(x).wrapping_add(ac);
        Self::rotleft(a, s).wrapping_add(b)
    }

    fn ii(a: u32, b: u32, c: u32, d: u32, x: u32, s: u32, ac: u32) -> u32 {
        let a = a.wrapping_add(Self::i(b, c, d)).wrapping_add(x).wrapping_add(ac);
        Self::rotleft(a, s).wrapping_add(b)
    }

    // Кодирование u32 массива в u8 массив (little-endian)
    fn encode(&self, output: &mut [u8], input: &[u32], len: usize) {
        for i in 0..(len / 4) {
            output[i * 4] = (input[i] & 0xff) as u8;
            output[i * 4 + 1] = ((input[i] >> 8) & 0xff) as u8;
            output[i * 4 + 2] = ((input[i] >> 16) & 0xff) as u8;
            output[i * 4 + 3] = ((input[i] >> 24) & 0xff) as u8;
        }
    }

    // Декодирование u8 массива в u32 массив (little-endian)
    fn decode(&self, output: &mut [u32], input: &[u8], len: usize) {
        for i in 0..(len / 4) {
            output[i] = (input[i * 4] as u32)
                | ((input[i * 4 + 1] as u32) << 8)
                | ((input[i * 4 + 2] as u32) << 16)
                | ((input[i * 4 + 3] as u32) << 24);
        }
    }
}

/// Вычисляет MD5 хеш от строки
pub fn md5_hash(input: &str) -> [u8; 16] {
    let mut hasher = Md5::new();
    hasher.update(input.as_bytes());
    hasher.finalize()
}

/// Генерирует offline UUID из имени пользователя
/// Использует формат "OfflinePlayer:username" для совместимости с Minecraft
pub fn generate_offline_uuid(username: &str) -> String {
    let input = format!("OfflinePlayer:{}", username);
    let hash = md5_hash(&input);
    
    // Конвертируем MD5 хеш в UUID формат
    // UUID версия 3 (name-based using MD5)
    let mut uuid_bytes = hash;
    
    // Устанавливаем версию UUID (версия 3 = 0011)
    uuid_bytes[6] = (uuid_bytes[6] & 0x0f) | 0x30;
    
    // Устанавливаем вариант UUID (10xxxxxx)
    uuid_bytes[8] = (uuid_bytes[8] & 0x3f) | 0x80;
    
    // Форматируем как UUID строку: xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        uuid_bytes[0], uuid_bytes[1], uuid_bytes[2], uuid_bytes[3],
        uuid_bytes[4], uuid_bytes[5],
        uuid_bytes[6], uuid_bytes[7],
        uuid_bytes[8], uuid_bytes[9],
        uuid_bytes[10], uuid_bytes[11], uuid_bytes[12], uuid_bytes[13], uuid_bytes[14], uuid_bytes[15]
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_md5_empty() {
        let hash = md5_hash("");
        let expected = [
            0xd4, 0x1d, 0x8c, 0xd9, 0x8f, 0x00, 0xb2, 0x04,
            0xe9, 0x80, 0x09, 0x98, 0xec, 0xf8, 0x42, 0x7e
        ];
        assert_eq!(hash, expected);
    }

    #[test]
    fn test_md5_abc() {
        let hash = md5_hash("abc");
        let expected = [
            0x90, 0x01, 0x50, 0x98, 0x3c, 0xd2, 0x4f, 0xb0,
            0xd6, 0x96, 0x3f, 0x7d, 0x28, 0xe1, 0x7f, 0x72
        ];
        assert_eq!(hash, expected);
    }

    #[test]
    fn test_offline_uuid_generation() {
        let uuid = generate_offline_uuid("TestPlayer");
        // UUID должен быть в правильном формате
        assert_eq!(uuid.len(), 36);
        assert_eq!(uuid.chars().nth(8).unwrap(), '-');
        assert_eq!(uuid.chars().nth(13).unwrap(), '-');
        assert_eq!(uuid.chars().nth(18).unwrap(), '-');
        assert_eq!(uuid.chars().nth(23).unwrap(), '-');
        
        // UUID должен быть детерминированным
        let uuid2 = generate_offline_uuid("TestPlayer");
        assert_eq!(uuid, uuid2);
    }
}