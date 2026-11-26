package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
)

const (
	kafkaAddress = "localhost:9092"
	redisAddress = "localhost:6379"
	topic        = "like-events"
	numShards    = 10
)

var shardCounter uint64

type LikeEvent struct {
	EventID string `json:"event_id"`
	PostID  string `json:"post_id"`
}

type Application struct {
	redis  *redis.Client
	writer *kafka.Writer
}

func newEventID() (string, error) {
	b := make([]byte, 16)

	if _, err := rand.Read(b); err != nil {
		return "", err
	}

	return hex.EncodeToString(b), nil
}

func getNextShard() uint64 {
	return atomic.AddUint64(&shardCounter, 1) % numShards
}

func (app *Application) likeHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, 1024)

	var event LikeEvent

	if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	if event.PostID == "" {
		http.Error(w, "post_id is required", http.StatusBadRequest)
		return
	}

	event.EventID, _ = newEventID()

	data, err := json.Marshal(event)
	if err != nil {
		http.Error(w, "Encoding failed", http.StatusInternalServerError)
		return
	}

	err = app.writer.WriteMessages(r.Context(), kafka.Message{
		Key:   []byte(event.PostID),
		Value: data,
	})

	if err != nil {
		http.Error(w, "Kafka unavailable", http.StatusServiceUnavailable)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)

	json.NewEncoder(w).Encode(map[string]string{
		"message":  "like accepted",
		"event_id": event.EventID,
		"post_id":  event.PostID,
	})
}

func (app *Application) likesHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	postID := r.URL.Query().Get("post_id")

	if postID == "" {
		http.Error(w, "post_id is required", http.StatusBadRequest)
		return
	}

	var total int64

	for shard := 0; shard < numShards; shard++ {
		key := fmt.Sprintf("instalikes:post:%s:likes:%d", postID, shard)

		count, err := app.redis.Get(r.Context(), key).Int64()

		if err == redis.Nil {
			continue
		}

		if err != nil {
			http.Error(w, "Redis error", http.StatusInternalServerError)
			return
		}

		total += count
	}

	w.Header().Set("Content-Type", "application/json")

	json.NewEncoder(w).Encode(map[string]interface{}{
		"post_id": postID,
		"likes":   total,
	})
}

func runAPI(app *Application) {
	mux := http.NewServeMux()
	mux.HandleFunc("/like", app.likeHandler)
	mux.HandleFunc("/likes", app.likesHandler)

	server := &http.Server{
		Addr:              ":8080",
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	go func() {
		log.Println("InstaLikes V6 API running on :8080")

		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	<-stop

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	server.Shutdown(ctx)
	app.writer.Close()
}

func runConsumer() {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  []string{kafkaAddress},
		Topic:    topic,
		GroupID:  "instalikes-consumers",
		MinBytes: 1,
		MaxBytes: 10e6,
	})

	defer reader.Close()

	redisClient := redis.NewClient(&redis.Options{
		Addr: redisAddress,
	})

	defer redisClient.Close()

	ctx := context.Background()

	log.Println("InstaLikes V6 consumer started")

	for {
		message, err := reader.FetchMessage(ctx)

		if err != nil {
			log.Fatal("Kafka read error:", err)
		}

		var event LikeEvent

		if err := json.Unmarshal(message.Value, &event); err != nil {
			log.Printf("Invalid event: %v", err)
			continue
		}

		shard := getNextShard()

		key := fmt.Sprintf(
			"instalikes:post:%s:likes:%d",
			event.PostID,
			shard,
		)

		if err := redisClient.Incr(ctx, key).Err(); err != nil {
			log.Printf("Redis update failed: %v", err)
			continue
		}

		if err := reader.CommitMessages(ctx, message); err != nil {
			log.Printf("Kafka commit failed: %v", err)
			continue
		}

		log.Printf("Processed event %s | post %s | shard %d",
			event.EventID, event.PostID, shard)
	}
}

func main() {
	if len(os.Args) < 2 {
		log.Fatal("Usage: go run main.go api | consumer")
	}

	redisClient := redis.NewClient(&redis.Options{
		Addr: redisAddress,
	})

	defer redisClient.Close()

	if err := redisClient.Ping(context.Background()).Err(); err != nil {
		log.Fatal("Redis connection failed: ", err)
	}

	app := &Application{
		redis: redisClient,
		writer: &kafka.Writer{
			Addr:         kafka.TCP(kafkaAddress),
			Topic:        topic,
			Balancer:     &kafka.Hash{},
			RequiredAcks: kafka.RequireAll,
			Async:        false,
		},
	}

	switch os.Args[1] {
	case "api":
		runAPI(app)
	case "consumer":
		app.writer.Close()
		runConsumer()
	default:
		log.Fatal("Unknown mode. Use api or consumer")
	}
}
