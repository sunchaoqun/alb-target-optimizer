// test_server.go
// Deploy to target server to return real server-side concurrency
package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync/atomic"
	"time"
)

var (
	currentConcurrent int64
	maxConcurrent     int64
	totalRequests     int64
)

type Response struct {
	ServerConcurrent int64  `json:"server_concurrent"`
	MaxConcurrent    int64  `json:"max_concurrent"`
	TotalRequests    int64  `json:"total_requests"`
	Message          string `json:"message"`
}

func handler(w http.ResponseWriter, r *http.Request) {
	// Increment current concurrency count
	current := atomic.AddInt64(&currentConcurrent, 1)
	defer atomic.AddInt64(&currentConcurrent, -1)

	atomic.AddInt64(&totalRequests, 1)

	// Update max concurrency
	for {
		max := atomic.LoadInt64(&maxConcurrent)
		if current <= max {
			break
		}
		if atomic.CompareAndSwapInt64(&maxConcurrent, max, current) {
			// Log new max value
			log.Printf("New max concurrency: %d", current)
			break
		}
	}

	// Simulate processing time (1 second to allow concurrency to build up)
	time.Sleep(1 * time.Second)

	// Return current concurrency
	resp := Response{
		ServerConcurrent: current,
		MaxConcurrent:    atomic.LoadInt64(&maxConcurrent),
		TotalRequests:    atomic.LoadInt64(&totalRequests),
		Message:          "ok",
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

func statsHandler(w http.ResponseWriter, r *http.Request) {
	resp := Response{
		ServerConcurrent: atomic.LoadInt64(&currentConcurrent),
		MaxConcurrent:    atomic.LoadInt64(&maxConcurrent),
		TotalRequests:    atomic.LoadInt64(&totalRequests),
		Message:          "stats",
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

func resetHandler(w http.ResponseWriter, r *http.Request) {
	atomic.StoreInt64(&maxConcurrent, 0)
	atomic.StoreInt64(&totalRequests, 0)
	fmt.Fprintf(w, "Stats reset\n")
	log.Println("Stats reset")
}

func main() {
	http.HandleFunc("/test", handler)
	http.HandleFunc("/stats", statsHandler)
	http.HandleFunc("/reset", resetHandler)

	port := ":8080"  // Change to port 80 if needed (requires sudo)
	log.Printf("Server starting on %s", port)
	log.Printf("Endpoints:")
	log.Printf("  GET /test  - Test endpoint, returns current concurrency")
	log.Printf("  GET /stats - View statistics")
	log.Printf("  GET /reset - Reset statistics")

	// Print stats every 10 seconds
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		for range ticker.C {
			log.Printf("Current: %d, Max: %d, Total: %d",
				atomic.LoadInt64(&currentConcurrent),
				atomic.LoadInt64(&maxConcurrent),
				atomic.LoadInt64(&totalRequests))
		}
	}()

	log.Fatal(http.ListenAndServe(port, nil))
}

