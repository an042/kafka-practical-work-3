package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"strings"
	"time"

	kafka "github.com/segmentio/kafka-go"

	"github.com/anetishin/kafka-practical-3/internal/model"
)

func main() {
	brokers := strings.Split(getEnv("KAFKA_BROKERS", "kafka:9092"), ",")
	ctx := context.Background()

	log.Println("=== Тестовый продюсер: Практическая работа 3 ===")
	log.Println("Ждём готовности сервиса...")
	time.Sleep(5 * time.Second)

	// 1. Добавляем запрещённые слова
	log.Println("\n[1] Добавляем запрещённые слова: 'spam', 'hack'")
	sendBannedWord(ctx, brokers, "spam", "add")
	sendBannedWord(ctx, brokers, "hack", "add")
	time.Sleep(2 * time.Second)

	// 2. Bob блокирует Alice
	log.Println("\n[2] Bob блокирует Alice")
	sendBlockCmd(ctx, brokers, "bob", "block", "alice")
	time.Sleep(time.Second)

	// 3. Отправляем сообщения
	log.Println("\n[3] Сообщения:")

	log.Println("  alice → bob: 'Hello Bob!'  (ожидается: ЗАБЛОКИРОВАНО)")
	sendMessage(ctx, brokers, "alice", "bob", "Hello Bob!")

	log.Println("  alice → charlie: 'Hey!'     (ожидается: ПРОПУЩЕНО)")
	sendMessage(ctx, brokers, "alice", "charlie", "Hey!")

	log.Println("  charlie → bob: 'no spam here'  (ожидается: ЦЕНЗУРА слова 'spam')")
	sendMessage(ctx, brokers, "charlie", "bob", "no spam here")

	log.Println("  dave → alice: 'Hi Alice!'   (ожидается: ПРОПУЩЕНО)")
	sendMessage(ctx, brokers, "dave", "alice", "Hi Alice!")

	log.Println("  eve → bob: 'stop this hack now'  (ожидается: ЦЕНЗУРА слова 'hack')")
	sendMessage(ctx, brokers, "eve", "bob", "stop this hack now")

	time.Sleep(2 * time.Second)

	// 4. Bob разблокирует Alice
	log.Println("\n[4] Bob разблокирует Alice")
	sendBlockCmd(ctx, brokers, "bob", "unblock", "alice")
	time.Sleep(time.Second)

	log.Println("  alice → bob: 'Hi again!'  (ожидается: ПРОПУЩЕНО)")
	sendMessage(ctx, brokers, "alice", "bob", "Hi again!")

	// 5. Удаляем 'spam' из запрещённых слов
	log.Println("\n[5] Удаляем 'spam' из запрещённых слов")
	sendBannedWord(ctx, brokers, "spam", "remove")
	time.Sleep(2 * time.Second)

	log.Println("  charlie → bob: 'no spam here'  (ожидается: БЕЗ цензуры)")
	sendMessage(ctx, brokers, "charlie", "bob", "no spam here")

	time.Sleep(3 * time.Second)

	// Читаем результат из filtered_messages
	log.Println("\n=== Результат в filtered_messages ===")
	readFilteredMessages(ctx, brokers)
}

func sendMessage(ctx context.Context, brokers []string, sender, recipient, text string) {
	msg := model.Message{Sender: sender, Recipient: recipient, Text: text}
	data, _ := json.Marshal(msg)
	publish(ctx, brokers, "messages", recipient, data)
}

func sendBlockCmd(ctx context.Context, brokers []string, blocker, action, target string) {
	cmd := model.BlockCommand{Action: action, Target: target}
	data, _ := json.Marshal(cmd)
	publish(ctx, brokers, "blocked_users", blocker, data)
}

func sendBannedWord(ctx context.Context, brokers []string, word, action string) {
	cmd := model.BannedWordCmd{Action: action}
	data, _ := json.Marshal(cmd)
	publish(ctx, brokers, "banned_words", strings.ToLower(word), data)
}

func publish(ctx context.Context, brokers []string, topic, key string, value []byte) {
	w := &kafka.Writer{
		Addr:  kafka.TCP(brokers...),
		Topic: topic,
	}
	defer w.Close()

	if err := w.WriteMessages(ctx, kafka.Message{
		Key:   []byte(key),
		Value: value,
	}); err != nil {
		log.Printf("[producer] ошибка записи в %s: %v", topic, err)
	}
}

func readFilteredMessages(ctx context.Context, brokers []string) {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: brokers,
		Topic:   "filtered_messages",
		GroupID: "test-reader-" + time.Now().Format("150405"),
		MaxWait: time.Second,
	})
	defer r.Close()

	readCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()

	count := 0
	for {
		msg, err := r.ReadMessage(readCtx)
		if err != nil {
			break
		}
		var fm model.FilteredMessage
		if err := json.Unmarshal(msg.Value, &fm); err != nil {
			continue
		}
		censoredMark := ""
		if fm.Censored {
			censoredMark = " [ЦЕНЗУРА]"
		}
		log.Printf("  %s → %s: '%s'%s", fm.Sender, fm.Recipient, fm.Text, censoredMark)
		count++
	}

	if count == 0 {
		log.Println("  (нет сообщений — возможно, сервис ещё не обработал)")
	}
}

func getEnv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
