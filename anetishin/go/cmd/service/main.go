package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/anetishin/kafka-practical-3/internal/codec"
	"github.com/anetishin/kafka-practical-3/internal/processor"
	"github.com/lovoo/goka"
)

func main() {
	brokers := strings.Split(getEnv("KAFKA_BROKERS", "kafka:9092"), ",")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		log.Println("получен сигнал завершения")
		cancel()
	}()

	log.Printf("запуск сервиса, brokers=%v", brokers)

	// View на group table banned-words — используется процессором фильтрации
	// для point-lookup запрещённых слов по ключу (слову).
	view, err := goka.NewView(
		brokers,
		goka.GroupTable(processor.GroupBannedWords),
		new(codec.BoolCodec),
	)
	if err != nil {
		log.Fatalf("ошибка создания view: %v", err)
	}

	// Процессор 1: обновляет состояние запрещённых слов.
	// Топик: banned_words (ключ = слово, значение = BannedWordCmd).
	// Состояние: bool (true = слово запрещено) в banned-words-table.
	bannedWordsGroup := goka.DefineGroup(
		processor.GroupBannedWords,
		goka.Input(processor.TopicBannedWords, new(codec.BannedWordCodec), processor.HandleBannedWord),
		goka.Persist(new(codec.BoolCodec)),
	)
	bannedWordsProc, err := goka.NewProcessor(brokers, bannedWordsGroup)
	if err != nil {
		log.Fatalf("ошибка создания banned-words processor: %v", err)
	}

	// Процессор 2: фильтрует сообщения.
	// Топик messages (ключ = recipient): проверяет блокировки и цензурирует.
	// Топик blocked_users (ключ = blocker): обновляет блок-лист пользователя.
	// Состояние: UserState (блок-лист) в messaging-service-table.
	messagingGroup := goka.DefineGroup(
		processor.GroupMessaging,
		goka.Input(processor.TopicMessages, new(codec.MessageCodec), processor.NewMessageHandler(view)),
		goka.Input(processor.TopicBlockedUsers, new(codec.BlockCommandCodec), processor.HandleBlockCommand),
		goka.Output(processor.TopicFilteredMessages, new(codec.FilteredMessageCodec)),
		goka.Persist(new(codec.UserStateCodec)),
	)
	messagingProc, err := goka.NewProcessor(brokers, messagingGroup)
	if err != nil {
		log.Fatalf("ошибка создания messaging processor: %v", err)
	}

	errc := make(chan error, 3)
	go func() { errc <- view.Run(ctx) }()
	go func() { errc <- bannedWordsProc.Run(ctx) }()
	go func() { errc <- messagingProc.Run(ctx) }()

	// Ждём завершения всех компонентов.
	// При ошибке одного — отменяем контекст, останавливая остальные.
	for i := 0; i < 3; i++ {
		if err := <-errc; err != nil && ctx.Err() == nil {
			log.Printf("компонент завершился с ошибкой: %v", err)
			cancel()
		}
	}

	log.Println("сервис остановлен")
}

func getEnv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
