package codec

import (
	"encoding/json"
	"fmt"

	"github.com/anetishin/kafka-practical-3/internal/model"
)

// MessageCodec — кодек для входящих сообщений (топик messages).
type MessageCodec struct{}

func (c *MessageCodec) Encode(v interface{}) ([]byte, error) { return json.Marshal(v) }
func (c *MessageCodec) Decode(data []byte) (interface{}, error) {
	var m model.Message
	return &m, json.Unmarshal(data, &m)
}

// BlockCommandCodec — кодек для команд блокировки (топик blocked_users).
type BlockCommandCodec struct{}

func (c *BlockCommandCodec) Encode(v interface{}) ([]byte, error) { return json.Marshal(v) }
func (c *BlockCommandCodec) Decode(data []byte) (interface{}, error) {
	var cmd model.BlockCommand
	return &cmd, json.Unmarshal(data, &cmd)
}

// BannedWordCodec — кодек для команд управления запрещёнными словами (топик banned_words).
type BannedWordCodec struct{}

func (c *BannedWordCodec) Encode(v interface{}) ([]byte, error) { return json.Marshal(v) }
func (c *BannedWordCodec) Decode(data []byte) (interface{}, error) {
	var cmd model.BannedWordCmd
	return &cmd, json.Unmarshal(data, &cmd)
}

// FilteredMessageCodec — кодек для отфильтрованных сообщений (топик filtered_messages).
type FilteredMessageCodec struct{}

func (c *FilteredMessageCodec) Encode(v interface{}) ([]byte, error) { return json.Marshal(v) }
func (c *FilteredMessageCodec) Decode(data []byte) (interface{}, error) {
	var m model.FilteredMessage
	return &m, json.Unmarshal(data, &m)
}

// UserStateCodec — кодек для персистентного состояния пользователя (Goka group table).
type UserStateCodec struct{}

func (c *UserStateCodec) Encode(v interface{}) ([]byte, error) {
	if v == nil {
		return nil, nil
	}
	return json.Marshal(v)
}
func (c *UserStateCodec) Decode(data []byte) (interface{}, error) {
	if len(data) == 0 {
		return &model.UserState{BlockedUsers: []string{}}, nil
	}
	var s model.UserState
	return &s, json.Unmarshal(data, &s)
}

// BoolCodec — кодек для булевого состояния (banned-words group table: word → banned?).
type BoolCodec struct{}

func (c *BoolCodec) Encode(v interface{}) ([]byte, error) {
	if v == nil {
		return []byte{0}, nil
	}
	b, ok := v.(bool)
	if !ok {
		return nil, fmt.Errorf("BoolCodec: unsupported type %T", v)
	}
	if b {
		return []byte{1}, nil
	}
	return []byte{0}, nil
}
func (c *BoolCodec) Decode(data []byte) (interface{}, error) {
	if len(data) == 0 {
		return false, nil
	}
	return data[0] == 1, nil
}
