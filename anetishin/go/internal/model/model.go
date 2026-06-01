package model

// Message — входящее сообщение из топика messages.
// Ключ в Kafka: recipient (получатель).
type Message struct {
	Sender    string `json:"sender"`
	Recipient string `json:"recipient"`
	Text      string `json:"text"`
}

// FilteredMessage — исходящее сообщение в топик filtered_messages.
type FilteredMessage struct {
	Sender    string `json:"sender"`
	Recipient string `json:"recipient"`
	Text      string `json:"text"`
	Censored  bool   `json:"censored"`
}

// BlockCommand — команда из топика blocked_users.
// Ключ в Kafka: пользователь, который блокирует (blocker).
type BlockCommand struct {
	Action string `json:"action"` // "block" | "unblock"
	Target string `json:"target"` // кого блокируем/разблокируем
}

// BannedWordCmd — команда из топика banned_words.
// Ключ в Kafka: само слово (lowercase).
type BannedWordCmd struct {
	Action string `json:"action"` // "add" | "remove"
}

// UserState — персистентное состояние пользователя в Goka group table.
// Ключ: user ID. Хранит список заблокированных пользователей.
type UserState struct {
	BlockedUsers []string `json:"blocked_users"`
}
