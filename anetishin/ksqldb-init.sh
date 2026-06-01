#!/bin/sh
# Инициализация ksqlDB через REST API — запускается из alpine+curl контейнера

KSQLDB_URL="http://ksqldb:8088"

echo "Ожидание ksqlDB на $KSQLDB_URL..."
until curl -sf "$KSQLDB_URL/info" > /dev/null 2>&1; do
  echo "  не готова, повтор через 3 секунды..."
  sleep 3
done
echo "ksqlDB готова."

ksql_post() {
  curl -sf -X POST "$KSQLDB_URL/ksql" \
    -H "Content-Type: application/vnd.ksql.v1+json; charset=utf-8" \
    -d "@$1" && echo " OK" || echo " ОШИБКА (может уже существует)"
}

# 1. Stream: поток из топика messages
cat > /tmp/q1.json << 'EOF'
{
  "ksql": "CREATE STREAM IF NOT EXISTS messages_stream (sender VARCHAR, recipient VARCHAR, text VARCHAR) WITH (KAFKA_TOPIC = 'messages', VALUE_FORMAT = 'JSON');",
  "streamsProperties": {"ksql.streams.auto.offset.reset": "earliest"}
}
EOF

# 2. Table: общее количество отправленных сообщений
cat > /tmp/q2.json << 'EOF'
{
  "ksql": "CREATE TABLE IF NOT EXISTS message_count WITH (KAFKA_TOPIC = 'message_count', VALUE_FORMAT = 'JSON') AS SELECT 'global' AS id, COUNT(*) AS total_messages FROM messages_stream GROUP BY 'global' EMIT CHANGES;",
  "streamsProperties": {"ksql.streams.auto.offset.reset": "earliest"}
}
EOF

# 3. Table: количество уникальных получателей
cat > /tmp/q3.json << 'EOF'
{
  "ksql": "CREATE TABLE IF NOT EXISTS recipient_count WITH (KAFKA_TOPIC = 'recipient_count', VALUE_FORMAT = 'JSON') AS SELECT 'global' AS id, COUNT_DISTINCT(recipient) AS unique_recipients FROM messages_stream GROUP BY 'global' EMIT CHANGES;",
  "streamsProperties": {"ksql.streams.auto.offset.reset": "earliest"}
}
EOF

# 4. Table: сообщения по отправителям
cat > /tmp/q4.json << 'EOF'
{
  "ksql": "CREATE TABLE IF NOT EXISTS user_message_count WITH (KAFKA_TOPIC = 'user_message_count', VALUE_FORMAT = 'JSON') AS SELECT sender, COUNT(*) AS messages_sent FROM messages_stream GROUP BY sender EMIT CHANGES;",
  "streamsProperties": {"ksql.streams.auto.offset.reset": "earliest"}
}
EOF

# 5. Table: агрегирование по пользователям
cat > /tmp/q5.json << 'EOF'
{
  "ksql": "CREATE TABLE IF NOT EXISTS user_statistics WITH (KAFKA_TOPIC = 'user_statistics', VALUE_FORMAT = 'JSON') AS SELECT sender, COUNT(*) AS messages_sent, COUNT_DISTINCT(recipient) AS unique_recipients FROM messages_stream GROUP BY sender EMIT CHANGES;",
  "streamsProperties": {"ksql.streams.auto.offset.reset": "earliest"}
}
EOF

echo "Создаём messages_stream..."
ksql_post /tmp/q1.json

echo "Создаём message_count..."
ksql_post /tmp/q2.json

echo "Создаём recipient_count..."
ksql_post /tmp/q3.json

echo "Создаём user_message_count..."
ksql_post /tmp/q4.json

echo "Создаём user_statistics..."
ksql_post /tmp/q5.json

echo "Инициализация завершена."
