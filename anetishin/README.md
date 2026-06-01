# Практическая работа 3 — Сервис сообщений

Язык: **Go + Goka** (потоковая обработка с сохранением состояния).

## Архитектура

```
┌───────────────┐     ┌─────────────────────────────────────────────┐
│  banned_words │────▶│  BannedWordsProcessor (group: banned-words) │
│  (key: слово) │     │  State: bool per word (true = запрещено)     │
└───────────────┘     └──────────────────────┬──────────────────────┘
                                             │ banned-words-table (group table)
                                             ▼
┌───────────────┐     ┌─────────────────────────────────────────────┐
│ blocked_users │────▶│                                             │
│ (key: blocker)│     │  MessagingProcessor (group: messaging-srv)  │◀── View (point lookup)
├───────────────┤     │  State: UserState per user (блок-список)    │
│   messages    │────▶│                                             │────▶ filtered_messages
│ (key: recip.) │     └─────────────────────────────────────────────┘
└───────────────┘
```

**Ключевое решение:** оба топика `messages` и `blocked_users` используют один и тот же ключ — ID пользователя-получателя. Это позволяет хранить блок-список в едином Goka group table (state per recipient).

## Топики

| Топик | Ключ | Значение | Назначение |
|---|---|---|---|
| `messages` | recipient | `{sender, recipient, text}` | Входящие сообщения |
| `blocked_users` | blocker | `{action, target}` | Команды блокировки |
| `banned_words` | слово (lowercase) | `{action}` | Управление запрещёнными словами |
| `filtered_messages` | recipient | `{sender, recipient, text, censored}` | Прошедшие фильтрацию |

## Компоненты

### internal/model/model.go
- `Message` — входящее сообщение
- `FilteredMessage` — отфильтрованное сообщение (с флагом `censored`)
- `BlockCommand` — команда блокировки (`action: block|unblock`, `target`)
- `BannedWordCmd` — команда управления словом (`action: add|remove`)
- `UserState` — персистентное состояние: `{blocked_users: []}` — блок-список пользователя

### internal/codec/codec.go
Goka-кодеки (интерфейс `Encode/Decode`) для каждого типа:
- `MessageCodec`, `BlockCommandCodec`, `BannedWordCodec`, `FilteredMessageCodec` — JSON
- `UserStateCodec` — JSON, для Goka group table messaging-service
- `BoolCodec` — однобайтовый, для Goka group table banned-words

### internal/processor/processor.go
- `HandleBannedWord` — обработчик `banned_words`: `add` → `ctx.SetValue(true)`, `remove` → `ctx.SetValue(false)` (nil запрещён в Goka)
- `HandleBlockCommand` — обработчик `blocked_users`: обновляет `UserState.BlockedUsers`
- `NewMessageHandler(view)` — замыкание, возвращает обработчик `messages`:
  1. Проверяет, есть ли `m.Sender` в блок-листе получателя → дропает если да
  2. Вызывает `censorText` с View для замены запрещённых слов на `***`
  3. Эмитит в `filtered_messages`
- `censorText(text, view)` — разбивает текст на слова, для каждого делает `view.Get(слово)`

### cmd/service/main.go
Запускает три компонента параллельно:
1. `goka.View` на `banned-words-table` — для чтения состояния запрещённых слов
2. `BannedWordsProcessor` — обрабатывает `banned_words`
3. `MessagingProcessor` — обрабатывает `messages` + `blocked_users`, эмитит в `filtered_messages`

### cmd/producer/main.go
Тестовый продюсер: отправляет тестовые данные и читает результат из `filtered_messages`.

## Запуск

```bash
# Запустить Kafka + сервис фильтрации
docker-compose up --build

# В другом терминале — запустить тестовый продюсер
docker-compose --profile test run --rm producer
```

### Тестовые данные для ручной отправки

Все топики используют формат: `key:json-value`. Разделитель ключа и значения — двоеточие (`:`).

```bash
# ── Продюсер для запрещённых слов (ключ = слово) ────────────────────────
docker-compose exec kafka kafka-console-producer.sh \
  --bootstrap-server kafka:9092 --topic banned_words \
  --property parse.key=true --property key.separator=:
```

Данные для вставки (каждая строка — отдельное сообщение):
```
spam:{"action":"add"}
hack:{"action":"add"}
spam:{"action":"remove"}
```

```bash
# ── Продюсер для блокировок (ключ = blocker) ────────────────────────────
docker-compose exec kafka kafka-console-producer.sh \
  --bootstrap-server kafka:9092 --topic blocked_users \
  --property parse.key=true --property key.separator=:
```

Данные для вставки:
```
bob:{"action":"block","target":"alice"}
bob:{"action":"unblock","target":"alice"}
```

```bash
# ── Продюсер для сообщений (ключ = recipient) ────────────────────────────
docker-compose exec kafka kafka-console-producer.sh \
  --bootstrap-server kafka:9092 --topic messages \
  --property parse.key=true --property key.separator=:
```

Данные для вставки:
```
bob:{"sender":"alice","recipient":"bob","text":"Hello Bob!"}
charlie:{"sender":"alice","recipient":"charlie","text":"Hey!"}
bob:{"sender":"charlie","recipient":"bob","text":"no spam here"}
alice:{"sender":"dave","recipient":"alice","text":"Hi Alice!"}
bob:{"sender":"eve","recipient":"bob","text":"stop this hack now"}
```

```bash
# ── Консьюмер для результатов ────────────────────────────────────────────
docker-compose exec kafka kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic filtered_messages \
  --from-beginning \
  --property print.key=true
```

Ожидаемые результаты (при условии, что bob заблокировал alice, слова `spam` и `hack` запрещены):
- `bob:{"sender":"alice",...}` — **не появится** (заблокировано)
- `charlie:{"sender":"alice","recipient":"charlie","text":"Hey!","censored":false}` — пропущено
- `bob:{"sender":"charlie","recipient":"bob","text":"no *** here","censored":true}` — цензура `spam`
- `alice:{"sender":"dave","recipient":"alice","text":"Hi Alice!","censored":false}` — пропущено
- `bob:{"sender":"eve","recipient":"bob","text":"stop this *** now","censored":true}` — цензура `hack`

## Тестовые данные (продюсер)

Продюсер (`cmd/producer/main.go`) выполняет следующий сценарий:

| Шаг | Действие | Ожидаемый результат |
|---|---|---|
| 1 | Добавляем запрещённые слова: `spam`, `hack` | — |
| 2 | Bob блокирует Alice | — |
| 3 | alice → bob: `"Hello Bob!"` | **ЗАБЛОКИРОВАНО** (bob заблокировал alice) |
| 3 | alice → charlie: `"Hey!"` | ПРОПУЩЕНО |
| 3 | charlie → bob: `"no spam here"` | ПРОПУЩЕНО, `spam` → `***` |
| 3 | dave → alice: `"Hi Alice!"` | ПРОПУЩЕНО |
| 3 | eve → bob: `"stop this hack now"` | ПРОПУЩЕНО, `hack` → `***` |
| 4 | Bob разблокирует Alice | — |
| 4 | alice → bob: `"Hi again!"` | ПРОПУЩЕНО |
| 5 | Удаляем `spam` из запрещённых слов | — |
| 5 | charlie → bob: `"no spam here"` | ПРОПУЩЕНО, без цензуры |

---

## Задача 2 (опциональная) — ksqlDB аналитика

> **Примечание по полям:** задание предполагает поля `user_id`, `recipient_id`, `message`, `timestamp`.
> В нашем сервисе Go-модель использует `sender`, `recipient`, `text` (timestamp не нужен для аналитики).
> ksqlDB читает тот же топик `messages`, поэтому в stream-определении используются наши реальные поля.

### Запуск

```bash
# Запустить Kafka + сервис + ksqlDB (схемы создаются автоматически через ksqldb-init)
docker compose --profile analytics up -d --build
```

### Объекты ksqlDB

| Объект | Тип | Топик | Назначение |
|---|---|---|---|
| `messages_stream` | STREAM | `messages` | Исходный поток входящих сообщений |
| `message_count` | TABLE | `message_count` | Общее количество отправленных сообщений |
| `recipient_count` | TABLE | `recipient_count` | Количество уникальных получателей |
| `user_message_count` | TABLE | `user_message_count` | Кол-во сообщений по каждому отправителю |
| `user_statistics` | TABLE | `user_statistics` | Агрегация по отправителям (сообщения + получатели) |

### Тестовые данные для ksqlDB

Отправьте сообщения в топик `messages` (ключ = recipient):

```bash
docker-compose exec kafka kafka-console-producer.sh \
  --bootstrap-server kafka:9092 --topic messages \
  --property parse.key=true --property key.separator=:
```

Данные:
```
bob:{"sender":"alice","recipient":"bob","text":"Hello Bob!"}
charlie:{"sender":"alice","recipient":"charlie","text":"Hey!"}
bob:{"sender":"charlie","recipient":"bob","text":"no spam here"}
alice:{"sender":"dave","recipient":"alice","text":"Hi Alice!"}
bob:{"sender":"eve","recipient":"bob","text":"stop this hack now"}
alice:{"sender":"alice","recipient":"alice","text":"note to self"}
charlie:{"sender":"charlie","recipient":"charlie","text":"testing"}
```

### Проверка через REST API

```bash
# Общее количество отправленных сообщений
curl -X POST http://localhost:8088/query \
  -H "Content-Type: application/vnd.ksql.v1+json; charset=utf-8" \
  -d '{"ksql": "SELECT total_messages FROM message_count WHERE id = '\''global'\'';", "streamsProperties": {"ksql.streams.auto.offset.reset": "earliest"}}'
# → {"TOTAL_MESSAGES":7}

# Количество уникальных получателей
curl -X POST http://localhost:8088/query \
  -H "Content-Type: application/vnd.ksql.v1+json; charset=utf-8" \
  -d '{"ksql": "SELECT unique_recipients FROM recipient_count WHERE id = '\''global'\'';", "streamsProperties": {"ksql.streams.auto.offset.reset": "earliest"}}'
# → {"UNIQUE_RECIPIENTS":3}

# Статистика по пользователям
curl -X POST http://localhost:8088/query \
  -H "Content-Type: application/vnd.ksql.v1+json; charset=utf-8" \
  -d '{"ksql": "SELECT * FROM user_statistics;", "streamsProperties": {"ksql.streams.auto.offset.reset": "earliest"}}'
# → alice: 3 сообщения, 2 уникальных получателя
# → charlie: 2 сообщения, 1 получатель
# → dave, eve: по 1 сообщению
```

### Проверка в ksqlDB CLI

```bash
# Подключиться к ksqlDB CLI
docker compose --profile analytics exec ksqldb \
  /usr/bin/ksql http://localhost:8088
```

```sql
-- Список объектов
SHOW STREAMS;
SHOW TABLES;

-- Общее количество сообщений
SELECT total_messages FROM message_count WHERE id = 'global';

-- Уникальные получатели
SELECT unique_recipients FROM recipient_count WHERE id = 'global';

-- Статистика по каждому пользователю
SELECT * FROM user_statistics;

-- Живой поток входящих сообщений
SELECT sender, recipient, text FROM messages_stream EMIT CHANGES;
```

### Файлы

| Файл | Назначение |
|---|---|
| `ksqldb-queries.sql` | SQL-запросы для ручного выполнения (с комментариями) |
| `ksqldb-init.sh` | Автоматическая инициализация через REST API |

---

## Структура файлов

```
anetishin/
├── docker-compose.yml
├── README.md
├── ksqldb-queries.sql       # Задача 2: SQL-запросы (5 объектов)
├── ksqldb-init.sh           # Задача 2: автоматическая инициализация через REST API
└── go/
    ├── Dockerfile
    ├── go.mod
    ├── cmd/
    │   ├── service/main.go    # Goka processors + View
    │   └── producer/main.go   # Тестовый продюсер
    └── internal/
        ├── model/model.go     # Структуры данных
        ├── codec/codec.go     # Goka кодеки
        └── processor/         # Обработчики и логика фильтрации
            └── processor.go
```
