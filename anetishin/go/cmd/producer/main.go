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

const publishTimeout = 5 * time.Second

func main() {
	brokers := strings.Split(getEnv("KAFKA_BROKERS", "kafka:9092"), ",")

	writers := map[string]*kafka.Writer{
		"messages":      newWriter(brokers, "messages"),
		"blocked_users": newWriter(brokers, "blocked_users"),
		"banned_words":  newWriter(brokers, "banned_words"),
	}
	defer func() {
		for _, w := range writers {
			w.Close()
		}
	}()

	log.Println("=== Тестовый продюсер: Практическая работа 3 ===")
	log.Println("Ждём готовности сервиса...")
	time.Sleep(5 * time.Second)

	// 1. Добавляем запрещённые слова
	log.Println("\n[1] Добавляем запрещённые слова: 'spam', 'hack'")
	sendBannedWord(writers, "spam", "add")
	sendBannedWord(writers, "hack", "add")
	time.Sleep(2 * time.Second)

	// 2. Bob блокирует Alice
	log.Println("\n[2] Bob блокирует Alice")
	sendBlockCmd(writers, "bob", "block", "alice")
	time.Sleep(time.Second)

	// 3. Отправляем сообщения
	log.Println("\n[3] Сообщения:")

	log.Println("  alice → bob: 'Hello Bob!'  (ожидается: ЗАБЛОКИРОВАНО)")
	sendMessage(writers, "alice", "bob", "Hello Bob!")

	log.Println("  alice → charlie: 'Hey!'     (ожидается: ПРОПУЩЕНО)")
	sendMessage(writers, "alice", "charlie", "Hey!")

	log.Println("  charlie → bob: 'no spam here'  (ожидается: ЦЕНЗУРА слова 'spam')")
	sendMessage(writers, "charlie", "bob", "no spam here")

	log.Println("  dave → alice: 'Hi Alice!'   (ожидается: ПРОПУЩЕНО)")
	sendMessage(writers, "dave", "alice", "Hi Alice!")

	log.Println("  eve → bob: 'stop this hack now'  (ожидается: ЦЕНЗУРА слова 'hack')")
	sendMessage(writers, "eve", "bob", "stop this hack now")

	time.Sleep(2 * time.Second)

	// 4. Bob разблокирует Alice
	log.Println("\n[4] Bob разблокирует Alice")
	sendBlockCmd(writers, "bob", "unblock", "alice")
	time.Sleep(time.Second)

	log.Println("  alice → bob: 'Hi again!'  (ожидается: ПРОПУЩЕНО)")
	sendMessage(writers, "alice", "bob", "Hi again!")

	// 5. Удаляем 'spam' из запрещённых слов
	log.Println("\n[5] Удаляем 'spam' из запрещённых слов")
	sendBannedWord(writers, "spam", "remove")
	time.Sleep(2 * time.Second)

	log.Println("  charlie → bob: 'no spam here'  (ожидается: БЕЗ цензуры)")
	sendMessage(writers, "charlie", "bob", "no spam here")

	time.Sleep(3 * time.Second)

	// Читаем результат из filtered_messages
	log.Println("\n=== Результат в filtered_messages ===")
	readFilteredMessages(brokers)
}

func newWriter(brokers []string, topic string) *kafka.Writer {
	return &kafka.Writer{
		Addr:  kafka.TCP(brokers...),
		Topic: topic,
	}
}

func sendMessage(writers map[string]*kafka.Writer, sender, recipient, text string) {
	msg := model.Message{Sender: sender, Recipient: recipient, Text: text}
	data, _ := json.Marshal(msg)
	publish(writers["messages"], recipient, data)
}

func sendBlockCmd(writers map[string]*kafka.Writer, blocker, action, target string) {
	cmd := model.BlockCommand{Action: action, Target: target}
	data, _ := json.Marshal(cmd)
	publish(writers["blocked_users"], blocker, data)
}

func sendBannedWord(writers map[string]*kafka.Writer, word, action string) {
	cmd := model.BannedWordCmd{Action: action}
	data, _ := json.Marshal(cmd)
	publish(writers["banned_words"], strings.ToLower(word), data)
}

func publish(w *kafka.Writer, key string, value []byte) {
	ctx, cancel := context.WithTimeout(context.Background(), publishTimeout)
	defer cancel()

	if err := w.WriteMessages(ctx, kafka.Message{
		Key:   []byte(key),
		Value: value,
	}); err != nil {
		log.Printf("[producer] ошибка записи в %s: %v", w.Topic, err)
	}
}

func readFilteredMessages(brokers []string) {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers: brokers,
		Topic:   "filtered_messages",
		GroupID: "test-reader-" + time.Now().Format("150405"),
		MaxWait: time.Second,
	})
	defer r.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	count := 0
	for {
		msg, err := r.ReadMessage(ctx)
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
