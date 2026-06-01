-- Практическая работа 3 — Задача 2: ksqlDB аналитика
-- Выполнять в ksqlDB CLI: docker compose --profile analytics exec ksqldb ksql http://localhost:8088
--
-- Примечание: наш сервис использует поля sender/recipient/text вместо user_id/recipient_id/message,
-- так как они определены моделью Go-сервиса, который публикует сообщения в топик messages.

-- Установка: читать с начала топика
SET 'auto.offset.reset' = 'earliest';

-- ============================================================
-- 1. STREAM: исходный поток входящих сообщений из топика messages
-- ============================================================
CREATE STREAM IF NOT EXISTS messages_stream (
  sender    VARCHAR,
  recipient VARCHAR,
  text      VARCHAR
) WITH (
  KAFKA_TOPIC  = 'messages',
  VALUE_FORMAT = 'JSON'
);

-- ============================================================
-- 2. TABLE: общее количество отправленных сообщений
-- ============================================================
CREATE TABLE IF NOT EXISTS message_count WITH (
  KAFKA_TOPIC  = 'message_count',
  VALUE_FORMAT = 'JSON'
) AS
SELECT
  'global'  AS id,
  COUNT(*)  AS total_messages
FROM messages_stream
GROUP BY 'global'
EMIT CHANGES;

-- ============================================================
-- 3. TABLE: количество уникальных получателей сообщений
-- ============================================================
CREATE TABLE IF NOT EXISTS recipient_count WITH (
  KAFKA_TOPIC  = 'recipient_count',
  VALUE_FORMAT = 'JSON'
) AS
SELECT
  'global'                  AS id,
  COUNT_DISTINCT(recipient) AS unique_recipients
FROM messages_stream
GROUP BY 'global'
EMIT CHANGES;

-- ============================================================
-- 4. TABLE: количество сообщений, отправленных каждым пользователем
-- ============================================================
CREATE TABLE IF NOT EXISTS user_message_count WITH (
  KAFKA_TOPIC  = 'user_message_count',
  VALUE_FORMAT = 'JSON'
) AS
SELECT
  sender,
  COUNT(*) AS messages_sent
FROM messages_stream
GROUP BY sender
EMIT CHANGES;

-- ============================================================
-- 5. TABLE: агрегирование данных по каждому пользователю
--    (топик: user_statistics)
-- ============================================================
CREATE TABLE IF NOT EXISTS user_statistics WITH (
  KAFKA_TOPIC  = 'user_statistics',
  VALUE_FORMAT = 'JSON'
) AS
SELECT
  sender,
  COUNT(*)                  AS messages_sent,
  COUNT_DISTINCT(recipient) AS unique_recipients
FROM messages_stream
GROUP BY sender
EMIT CHANGES;

-- ============================================================
-- Запросы для проверки (запускать в ksqlDB CLI):
-- ============================================================

-- Общее количество отправленных сообщений:
-- SELECT total_messages FROM message_count WHERE id = 'global';

-- Количество уникальных получателей:
-- SELECT unique_recipients FROM recipient_count WHERE id = 'global';

-- Количество сообщений по отправителям:
-- SELECT * FROM user_message_count;

-- Полная статистика по пользователям:
-- SELECT * FROM user_statistics;

-- Живой поток всех сообщений:
-- SELECT sender, recipient, text FROM messages_stream EMIT CHANGES;
