package main

import (
	"fmt"
	"net/http"
)

func sseHandler(broker *Broker) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "Streaming unsupported", http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")

		msgChan := broker.Subscribe()
		defer broker.UnSubscribe(msgChan)

		for {
			select {
			case msg, ok := <-msgChan:
				if !ok {
					return
				}
				fmt.Fprintf(w, "data: %s\n\n", msg)
				flusher.Flush()

			case <-r.Context().Done():
				fmt.Println("Client disconnected")
				return
			}
		}
	}
}

func nextHandler(broker *Broker) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		//
		broker.Broadcast("Next!")

		w.WriteHeader(http.StatusOK)
		w.Write([]byte("Обновление принято и разослано всем клиентам"))
	}
}

func main() {
	broker := NewBroker()
	http.HandleFunc("GET /messages", sseHandler(broker))
	http.HandleFunc("POST /next", nextHandler(broker))
	fmt.Println("Сервер запущен на http://localhost:8080/events")
	http.ListenAndServe(":8080", nil)
}
