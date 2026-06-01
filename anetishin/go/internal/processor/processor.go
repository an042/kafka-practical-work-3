package processor

import (
	"log"
	"strings"

	"github.com/anetishin/kafka-practical-3/internal/model"
	"github.com/lovoo/goka"
)

// Имена топиков и Goka-групп.
const (
	TopicMessages         goka.Stream = "messages"
	TopicBlockedUsers     goka.Stream = "blocked_users"
	TopicBannedWords      goka.Stream = "banned_words"
	TopicFilteredMessages goka.Stream = "filtered_messages"

	GroupMessaging   goka.Group = "messaging-service"
	GroupBannedWords goka.Group = "banned-words"
)

// HandleBannedWord обновляет состояние запрещённых слов.
// Ключ сообщения = слово. Значение состояния = bool (true = слово запрещено).
func HandleBannedWord(ctx goka.Context, msg interface{}) {
	cmd := msg.(*model.BannedWordCmd)
	word := strings.ToLower(ctx.Key())

	switch cmd.Action {
	case "add":
		ctx.SetValue(true)
		log.Printf("[banned] слово '%s' добавлено в список", word)
	case "remove":
		ctx.SetValue(false) // false = слово разрешено; nil запрещён в Goka
		log.Printf("[banned] слово '%s' удалено из списка", word)
	default:
		log.Printf("[banned] неизвестное действие: %s", cmd.Action)
	}
}

// HandleBlockCommand обновляет список заблокированных пользователей.
// Ключ = blocker (пользователь, который блокирует).
// Состояние: UserState.BlockedUsers — список тех, кого он заблокировал.
func HandleBlockCommand(ctx goka.Context, msg interface{}) {
	cmd := msg.(*model.BlockCommand)
	state := loadState(ctx)

	switch cmd.Action {
	case "block":
		for _, u := range state.BlockedUsers {
			if u == cmd.Target {
				return // уже заблокирован
			}
		}
		state.BlockedUsers = append(state.BlockedUsers, cmd.Target)
		log.Printf("[block] пользователь %s заблокировал %s (список: %v)", ctx.Key(), cmd.Target, state.BlockedUsers)
	case "unblock":
		filtered := make([]string, 0, len(state.BlockedUsers))
		for _, u := range state.BlockedUsers {
			if u != cmd.Target {
				filtered = append(filtered, u)
			}
		}
		state.BlockedUsers = filtered
		log.Printf("[block] пользователь %s разблокировал %s (список: %v)", ctx.Key(), cmd.Target, state.BlockedUsers)
	default:
		log.Printf("[block] неизвестное действие: %s", cmd.Action)
		return
	}

	ctx.SetValue(state)
}

// NewMessageHandler возвращает обработчик входящих сообщений.
// Использует Goka View на group table banned-words для цензуры.
// Ключ сообщения = recipient. Состояние = блок-лист получателя.
func NewMessageHandler(view *goka.View) func(goka.Context, interface{}) {
	return func(ctx goka.Context, msg interface{}) {
		m := msg.(*model.Message)
		state := loadState(ctx)

		// Проверяем: заблокировал ли получатель отправителя?
		for _, blocked := range state.BlockedUsers {
			if blocked == m.Sender {
				log.Printf("[filter] сообщение %s → %s ЗАБЛОКИРОВАНО", m.Sender, m.Recipient)
				return
			}
		}

		// Цензурируем запрещённые слова через View на banned-words table.
		text, censored := censorText(m.Text, view)

		out := &model.FilteredMessage{
			Sender:    m.Sender,
			Recipient: m.Recipient,
			Text:      text,
			Censored:  censored,
		}

		ctx.Emit(TopicFilteredMessages, m.Recipient, out)
		log.Printf("[filter] сообщение %s → %s отправлено (цензура=%v)", m.Sender, m.Recipient, censored)
	}
}

func loadState(ctx goka.Context) *model.UserState {
	if v := ctx.Value(); v != nil {
		return v.(*model.UserState)
	}
	return &model.UserState{BlockedUsers: []string{}}
}

// censorText заменяет запрещённые слова на "***".
// Проверка через View (point lookup по каждому слову).
func censorText(text string, view *goka.View) (string, bool) {
	words := strings.Fields(text)
	censored := false
	for i, word := range words {
		clean := strings.ToLower(strings.Trim(word, ".,!?;:'\""))
		val, err := view.Get(clean)
		if err == nil && val != nil {
			if banned, ok := val.(bool); ok && banned {
				words[i] = "***"
				censored = true
			}
		}
	}
	return strings.Join(words, " "), censored
}
