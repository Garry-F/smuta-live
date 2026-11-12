package main

import (
	"fmt"
	"sync"
)

type Broker struct {
	mu      sync.RWMutex
	clients map[chan string]struct{}
}

func NewBroker() *Broker {
	return &Broker{
		clients: make(map[chan string]struct{}),
	}
}

func (b *Broker) Subscribe() chan string {
	b.mu.Lock()
	defer b.mu.Unlock()

	c := make(chan string, 10)
	b.clients[c] = struct{}{}
	return c
}

func (b *Broker) UnSubscribe(c chan string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	delete(b.clients, c)
	close(c)
}

func (b *Broker) Broadcast(msg string) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	for clientChan := range b.clients {
		select {
		case clientChan <- msg:
		default:
			fmt.Println("Client buffer overflow, skipping message")
		}
	}
}

func (b *Broker) ClientCount() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.clients)
}
