package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// вот тут меняешь сообщения и кол во читателей для разных проверок
const (
	maxQueue   = 2
	maxWaiters = 2
)

type Queue struct {
	mu      sync.Mutex
	items   []string
	waiters []chan string
}

func NewQueue() *Queue {
	return &Queue{
		items:   make([]string, 0, 100),
		waiters: make([]chan string, 0, 10),
	}
}

func (q *Queue) Push(message string) bool {

	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.items) >= maxQueue {
		return false
	}

	if len(q.waiters) > 0 {
		waiter := q.waiters[0]
		q.waiters = q.waiters[1:]
		waiter <- message
		close(waiter)

		return true
	}

	q.items = append(q.items, message)

	return true
}

func (q *Queue) Pop(timeoutSec int) (string, bool) {
	q.mu.Lock()

	if len(q.items) > 0 {

		message := q.items[0]
		q.items = q.items[1:]
		q.mu.Unlock()

		return message, true
	}

	if timeoutSec == 0 {

		q.mu.Unlock()
		return "", false
	}

	if len(q.waiters) >= maxWaiters {

		q.mu.Unlock()
		return "", false
	}

	channel := make(chan string, 1)
	q.waiters = append(q.waiters, channel)
	q.mu.Unlock()

	select {

	case message := <-channel:
		return message, true

	case <-time.After(time.Duration(timeoutSec) * time.Second):
		q.mu.Lock()
		defer q.mu.Unlock()

		select {

		case message := <-channel:
			return message, true

		default:

		}

		for i, waiter := range q.waiters {

			if waiter == channel {
				q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
				break
			}
		}

		return "", false
	}
}

var queues sync.Map

func myQueue(name string) *Queue {

	if val, ok := queues.Load(name); ok {
		return val.(*Queue)
	}

	queue := NewQueue()
	actual, _ := queues.LoadOrStore(name, queue)

	return actual.(*Queue)
}

func put(w http.ResponseWriter, r *http.Request) {

	if r.Method != http.MethodPut {
		http.Error(w, "", http.StatusMethodNotAllowed)
		return
	}

	message := r.URL.Query().Get("v")

	if message == "" {
		http.Error(w, "", http.StatusBadRequest)
		return
	}

	queue := strings.Trim(r.URL.Path, "/")

	if queue == "" {
		http.Error(w, "", http.StatusBadRequest)
		return
	}

	if !myQueue(queue).Push(message) {
		http.Error(w, "", http.StatusServiceUnavailable)
		return
	}

	w.WriteHeader(http.StatusOK)
}

func get(w http.ResponseWriter, r *http.Request) {

	if r.Method != http.MethodGet {
		http.Error(w, "", http.StatusMethodNotAllowed)
		return
	}

	queue := strings.Trim(r.URL.Path, "/")

	if queue == "" {
		http.Error(w, "", http.StatusBadRequest)
		return
	}

	timeout := 0

	if timeoutParam := r.URL.Query().Get("timeout"); timeoutParam != "" {
		var err error
		timeout, err = strconv.Atoi(timeoutParam)

		if err != nil || timeout < 0 {
			http.Error(w, "", http.StatusBadRequest)
			return
		}
	}

	message, ok := myQueue(queue).Pop(timeout)

	if !ok {
		http.Error(w, "", http.StatusNotFound)
		return
	}

	w.Write([]byte(message))
}

func main() {
	port := flag.Int("port", 3001, "port listen")
	flag.Parse()
	addr := fmt.Sprintf(":%d", *port)

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cleanPath := strings.Trim(r.URL.Path, "/")

		if cleanPath == "" {
			http.Error(w, "", http.StatusNotFound)
			return
		}

		r.URL.Path = "/" + cleanPath

		if r.URL.Path == "/" {
			http.Error(w, "", http.StatusNotFound)
			return
		}

		switch r.Method {
		case http.MethodPut:
			put(w, r)
		case http.MethodGet:
			get(w, r)
		default:
			http.Error(w, "", http.StatusMethodNotAllowed)
		}
	})

	server := &http.Server{
		Addr:    addr,
		Handler: handler,
	}

	log.Printf("Starting server on %s", addr)
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
