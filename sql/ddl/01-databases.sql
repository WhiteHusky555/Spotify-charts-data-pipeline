-- Создаёт три базы ClickHouse для разных этапов обработки чартов Spotify.

-- Приём сообщений, проверка качества и хранение отклонённых записей.
CREATE DATABASE IF NOT EXISTS staging;

-- Хранение проверенных записей о позициях треков в чартах.
CREATE DATABASE IF NOT EXISTS storage;

-- Дневные отчёты по рынкам и отдельным трекам.
CREATE DATABASE IF NOT EXISTS data_marts;
