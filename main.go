package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
)

func broadcastOnlineCount(broker *Broker) {
	countJSON, _ := json.Marshal(map[string]int{"count": broker.ClientCount()})
	broker.Broadcast(fmt.Sprintf("event: count\ndata: %s\n\n", string(countJSON)))
}

func sseHandler(broker *Broker, messanger *Messanger) http.HandlerFunc {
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
		defer func() {
			broker.UnSubscribe(msgChan)
			broadcastOnlineCount(broker)
			fmt.Println("Клиент отключился. Онлайн:", broker.ClientCount())
		}()

		broadcastOnlineCount(broker)
		fmt.Println("Клиент подключился. Онлайн:", broker.ClientCount())

		initialData, err := messanger.GetInitialStateJSON()
		if err == nil {
			fmt.Fprintf(w, "event: init\ndata: %s\n\n", initialData)
			flusher.Flush()
		}

		for {
			select {
			case msg, ok := <-msgChan:
				if !ok {
					return
				}
				fmt.Fprint(w, msg)
				flusher.Flush()

			case <-r.Context().Done():
				return
			}
		}
	}
}

func nextHandler(messanger *Messanger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		step, err := messanger.NextStep()
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"status": "success",
			"step":   step,
		})
	}
}

func customStepHandler(messanger *Messanger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var step Step
		if err := json.NewDecoder(r.Body).Decode(&step); err != nil {
			http.Error(w, "Некорректный JSON шага", http.StatusBadRequest)
			return
		}

		if err := messanger.CustomStep(step); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"status": "custom step sent"})
	}
}

func skipStepHandler(messanger *Messanger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		nextIdx, nextStep, err := messanger.SkipStep()
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"status":        "skipped",
			"new_step_idx":  nextIdx,
			"upcoming_step": nextStep,
		})
	}
}

func reactHandler(broker *Broker) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || len(body) == 0 {
			http.Error(w, "Incorrect react", http.StatusBadRequest)
			return
		}

		dataJSON, _ := json.Marshal(map[string]string{"emoji": string(body)})
		broker.Broadcast(fmt.Sprintf("event: react\ndata: %s\n\n", string(dataJSON)))

		w.WriteHeader(http.StatusOK)
	}
}

func main() {
	broker := NewBroker()
	messanger := InitMessanger(broker)

	http.HandleFunc("GET /chat", sseHandler(broker, messanger))

	http.HandleFunc("POST /next", nextHandler(messanger))
	http.HandleFunc("POST /custom-step", customStepHandler(messanger))
	http.HandleFunc("POST /skipStep", skipStepHandler(messanger))

	http.HandleFunc("POST /react", reactHandler(broker))

	// fs := http.FileServer(http.Dir("./static"))
	// http.Handle("/", fs)

	fmt.Println("Сервер запущен на http://localhost:8080/")
	http.ListenAndServe(":8080", nil)
}
