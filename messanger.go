package main

import (
	"encoding/json"
	"os"
)

type Member struct {
	Name     string `json:"name"`
	Username string `json:"username"`
	Avatar   string `json:"avatar_url"`
	IsAdmin  bool   `json:"is_admin"`
}

type Message struct {
	Author        int    `json:"author"`
	Text          string `json:"text"`
	IsNotify      bool   `json:"is_notify"`
	AttachmentURL string `json:"attachment_url"`
}

type Chat struct {
	Title    string    `json:"title"`
	Members  []Member  `json:"members"`
	Messages []Message `json:"messages"`
}

type Step struct {
	IsChatChanger   bool     `json:"is_chat_changer"`
	MentionedMember int      `json:"mentioned_member"`
	Message         *Message `json:"message,omitempty"`
}

type Messanger struct {
	chat    *Chat
	members []Member
	broker  *Broker
	steps   []Step
}

func InitMessanger(broker *Broker) *Messanger {
	m := Messanger{
		broker: broker,
	}

	bytes, err := os.ReadFile("members.json")
	if err != nil {
		panic("Failed parse of members.json")
	}
	json.Unmarshal(bytes, &m.members)

	bytes, err = os.ReadFile("scenario.json")
	if err != nil {
		panic("Failed parse of scenario.json")
	}
	json.Unmarshal(bytes, &m.steps)

	return &m
}

func (m *Messanger) UpdateChat(title string, members []Member) *Chat {
	chat := &Chat{
		Title:    title,
		Members:  members,
		Messages: make([]Message, 0),
	}

	return chat
}

func (m *Messanger) NextStep() {
	step := m.steps[0]
	m.steps = m.steps[:1]

	res, err := json.Marshal(step)

	if err != nil {
		return
	}

	m.broker.Broadcast(string(res))
}
