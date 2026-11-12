package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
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

type Step struct {
	IsChatChanger   bool     `json:"is_chat_changer"`
	NewChatTitle    string   `json:"new_chat_title"`
	MentionedMember int      `json:"mentioned_member"`
	Message         *Message `json:"message,omitempty"`
}

type InitialState struct {
	IsStarted   bool      `json:"is_started"`
	CurrentStep int       `json:"current_step"`
	Title       string    `json:"title"`
	Members     []Member  `json:"members"`
	Messages    []Message `json:"messages"`
	OnlineCount int       `json:"online_count"`
}

type Messanger struct {
	mu           sync.RWMutex
	broker       *Broker
	members      []Member
	steps        []Step
	currentStep  int
	currentTitle string
	history      []Message
	isStarted    bool
}

func InitMessanger(broker *Broker) *Messanger {
	m := &Messanger{
		broker:       broker,
		currentStep:  0,
		history:      make([]Message, 0),
		isStarted:    false,
		currentTitle: "Ожидание начала...",
	}

	bytes, err := os.ReadFile("members.json")
	if err != nil {
		panic("Failed parse of members.json: " + err.Error())
	}
	if err := json.Unmarshal(bytes, &m.members); err != nil {
		panic("Failed unmarshal of members.json: " + err.Error())
	}

	bytes, err = os.ReadFile("scenario.json")
	if err != nil {
		panic("Failed parse of scenario.json: " + err.Error())
	}
	if err := json.Unmarshal(bytes, &m.steps); err != nil {
		panic("Failed unmarshal of scenario.json: " + err.Error())
	}

	return m
}

func (m *Messanger) GetInitialStateJSON() ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	state := InitialState{
		IsStarted:   m.isStarted,
		CurrentStep: m.currentStep,
		Title:       m.currentTitle,
		Members:     m.members,
		Messages:    m.history,
		OnlineCount: m.broker.ClientCount(),
	}
	return json.Marshal(state)
}

func (m *Messanger) applyStep(step Step) {
	m.isStarted = true

	if step.IsChatChanger {
		m.history = make([]Message, 0)
		if step.NewChatTitle != "" {
			m.currentTitle = step.NewChatTitle
		}
	}

	if step.Message != nil {
		m.history = append(m.history, *step.Message)
	}
}

func (m *Messanger) NextStep() (*Step, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.currentStep >= len(m.steps) {
		return nil, errors.New("сценарий завершен, шагов больше нет")
	}

	step := m.steps[m.currentStep]
	m.applyStep(step)
	m.currentStep++

	res, err := json.Marshal(step)
	if err != nil {
		return nil, err
	}

	m.broker.Broadcast(fmt.Sprintf("event: step\ndata: %s\n\n", string(res)))
	return &step, nil
}

func (m *Messanger) CustomStep(step Step) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.applyStep(step)

	res, err := json.Marshal(step)
	if err != nil {
		return err
	}

	m.broker.Broadcast(fmt.Sprintf("event: step\ndata: %s\n\n", string(res)))
	return nil
}

func (m *Messanger) SkipStep() (int, *Step, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.currentStep >= len(m.steps) {
		return m.currentStep, nil, errors.New("шагов для пропуска больше нет")
	}

	m.currentStep++

	if m.currentStep < len(m.steps) {
		next := m.steps[m.currentStep]
		return m.currentStep, &next, nil
	}

	return m.currentStep, nil, nil
}
