// loadtest_v2.go
// Improved version: attempts to get real concurrency from server response with more precise measurements
package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

const (
	url         = "http://targetoptimizer-1570314305.ap-southeast-1.elb.amazonaws.com/test"
	concurrency = 2000  // Increased to 2000 to ensure we can saturate the 1000 limit
	duration    = 3 * time.Minute
)

// ServerResponse parses JSON response containing concurrency info from server
type ServerResponse struct {
	ServerConcurrent int64 `json:"server_concurrent"`
	MaxConcurrent    int64 `json:"max_concurrent"`
}

func main() {
	var (
		success       int64
		failed        int64
		timeout       int64
		connError     int64
		statusError   int64
		totalTime     int64
		minTime       int64 = int64(time.Hour)
		maxTime       int64
		activeReqs    int64 // Client active requests
		maxActiveReqs int64 // Client max concurrency

		// Server reported concurrency stats
		serverReportedMax   int64 // Max concurrency reported by server
		serverReportedTotal int64 // Sum of server reported concurrency (for average)
		serverReportedCount int64 // Number of server reports received

		// Time window stats
		windowSuccess int64 // Success count in current window
		windowStart   = time.Now()
	)

	statusCodes := &sync.Map{}

	// Record per-second concurrency data
	type SecondStats struct {
		Timestamp        time.Time
		ClientConcurrent int64
		ServerConcurrent int64
		RequestsInFlight int64
	}
	var statsHistory []SecondStats
	var statsMutex sync.Mutex

	startTime := time.Now()
	stopTime := startTime.Add(duration)

	fmt.Printf("=== Load Test Config (Improved) ===\n")
	fmt.Printf("Concurrent connections: %d\n", concurrency)
	fmt.Printf("Duration: %v\n", duration)
	fmt.Printf("Will run until: %v\n", stopTime.Format("15:04:05"))
	fmt.Printf("Note: This version reads real concurrency from server response\n\n")

	var wg sync.WaitGroup
	stopChan := make(chan struct{})

	// Start concurrent workers
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()

			transport := &http.Transport{
				DisableKeepAlives:   false,
				ForceAttemptHTTP2:   false,
				MaxIdleConns:        10,
				MaxIdleConnsPerHost: 10,
				IdleConnTimeout:     90 * time.Second,
			}
			client := &http.Client{
				Timeout:   30 * time.Second,
				Transport: transport,
			}

			for {
				select {
				case <-stopChan:
					return
				default:
					atomic.AddInt64(&activeReqs, 1)

					// Update client max concurrency
					for {
						current := atomic.LoadInt64(&activeReqs)
						max := atomic.LoadInt64(&maxActiveReqs)
						if current <= max {
							break
						}
						if atomic.CompareAndSwapInt64(&maxActiveReqs, max, current) {
							break
						}
					}

					reqStart := time.Now()
					resp, err := client.Get(url)
					reqDuration := time.Since(reqStart)
					atomic.AddInt64(&activeReqs, -1)

					if err != nil {
						atomic.AddInt64(&failed, 1)
						if reqDuration >= 30*time.Second {
							atomic.AddInt64(&timeout, 1)
						} else {
							atomic.AddInt64(&connError, 1)
						}
						continue
					}

					// Read response body
					body, _ := io.ReadAll(resp.Body)
					resp.Body.Close()

					if resp.StatusCode == 200 {
						atomic.AddInt64(&success, 1)
						atomic.AddInt64(&windowSuccess, 1)

						// Try to parse server returned concurrency
						var serverResp ServerResponse
						if err := json.Unmarshal(body, &serverResp); err == nil {
							if serverResp.ServerConcurrent > 0 {
								atomic.AddInt64(&serverReportedTotal, serverResp.ServerConcurrent)
								atomic.AddInt64(&serverReportedCount, 1)

								// Update server reported max concurrency
								for {
									max := atomic.LoadInt64(&serverReportedMax)
									if serverResp.ServerConcurrent <= max {
										break
									}
									if atomic.CompareAndSwapInt64(&serverReportedMax, max, serverResp.ServerConcurrent) {
										break
									}
								}
							}
						}
					} else {
						atomic.AddInt64(&failed, 1)
						atomic.AddInt64(&statusError, 1)
						val, _ := statusCodes.LoadOrStore(resp.StatusCode, new(int64))
						atomic.AddInt64(val.(*int64), 1)
					}

					atomic.AddInt64(&totalTime, int64(reqDuration))

					// Update min time
					for {
						old := atomic.LoadInt64(&minTime)
						if int64(reqDuration) >= old {
							break
						}
						if atomic.CompareAndSwapInt64(&minTime, old, int64(reqDuration)) {
							break
						}
					}

					// Update max time
					for {
						old := atomic.LoadInt64(&maxTime)
						if int64(reqDuration) <= old {
							break
						}
						if atomic.CompareAndSwapInt64(&maxTime, old, int64(reqDuration)) {
							break
						}
					}
				}
			}
		}(i)
	}

	// Sample every second
	go func() {
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				stats := SecondStats{
					Timestamp:        time.Now(),
					ClientConcurrent: atomic.LoadInt64(&activeReqs),
					ServerConcurrent: atomic.LoadInt64(&serverReportedMax),
					RequestsInFlight: atomic.LoadInt64(&activeReqs),
				}
				statsMutex.Lock()
				statsHistory = append(statsHistory, stats)
				statsMutex.Unlock()
			case <-stopChan:
				return
			}
		}
	}()

	// Real-time monitoring
	go func() {
		reportTicker := time.NewTicker(10 * time.Second)
		defer reportTicker.Stop()

		for {
			select {
			case <-reportTicker.C:
				s := atomic.LoadInt64(&success)
				f := atomic.LoadInt64(&failed)
				t := atomic.LoadInt64(&timeout)
				c := atomic.LoadInt64(&connError)
				st := atomic.LoadInt64(&statusError)
				active := atomic.LoadInt64(&activeReqs)
				maxActive := atomic.LoadInt64(&maxActiveReqs)
				serverMax := atomic.LoadInt64(&serverReportedMax)
				serverTotal := atomic.LoadInt64(&serverReportedTotal)
				serverCount := atomic.LoadInt64(&serverReportedCount)
				total := s + f
				elapsed := time.Since(startTime)
				remaining := duration - elapsed

				// Calculate QPS for this window
				windowElapsed := time.Since(windowStart)
				ws := atomic.SwapInt64(&windowSuccess, 0)
				windowQPS := float64(ws) / windowElapsed.Seconds()
				windowStart = time.Now()

				fmt.Printf("\n=== Real-time Report ===\n")
				fmt.Printf("Client configured concurrency: %d\n", concurrency)
				fmt.Printf("Client current active: %d\n", active)
				fmt.Printf("Client historical max: %d\n", maxActive)

				// Server reported concurrency (if available)
				if serverCount > 0 {
					avgServerConcurrent := float64(serverTotal) / float64(serverCount)
					fmt.Printf("\nServer reported concurrency:\n")
					fmt.Printf("   Max: %d\n", serverMax)
					fmt.Printf("   Avg: %.2f\n", avgServerConcurrent)
					if serverMax <= 1000 {
						fmt.Printf("   Server concurrency within 1000 limit\n")
					} else {
						fmt.Printf("   WARNING: Server concurrency exceeded 1000 limit!\n")
					}
				} else {
					fmt.Printf("\nWARNING: Server did not return concurrency info\n")
					fmt.Printf("   (Server needs to return JSON: {\"server_concurrent\": N})\n")
				}

				fmt.Printf("\nCompleted: %d requests\n", total)
				fmt.Printf("Success: %d, Failed: %d\n", s, f)

				if f > 0 {
					fmt.Printf("  Failure details:\n")
					fmt.Printf("    - Timeout: %d\n", t)
					fmt.Printf("    - Connection error: %d\n", c)
					fmt.Printf("    - Status code error: %d\n", st)
					if st > 0 {
						fmt.Printf("    Error status code distribution:\n")
						statusCodes.Range(func(key, value interface{}) bool {
							code := key.(int)
							count := atomic.LoadInt64(value.(*int64))
							if count > 0 {
								fmt.Printf("      HTTP %d: %d times\n", code, count)
							}
							return true
						})
					}
				}

				if total > 0 {
					fmt.Printf("Success rate: %.2f%%\n", float64(s)/float64(total)*100)
				}
				fmt.Printf("Elapsed: %v\n", elapsed.Round(time.Second))
				fmt.Printf("Remaining: %v\n", remaining.Round(time.Second))
				fmt.Printf("Overall QPS: %.2f\n", float64(total)/elapsed.Seconds())
				fmt.Printf("Last 10s QPS: %.2f\n\n", windowQPS)

			case <-stopChan:
				return
			}
		}
	}()

	time.Sleep(duration)
	close(stopChan)
	wg.Wait()
	totalDuration := time.Since(startTime)

	// Final report
	fmt.Printf("\n============================================================\n")
	fmt.Printf("=== Final Report ===\n")
	fmt.Printf("============================================================\n")
	fmt.Printf("URL: %s\n", url)
	fmt.Printf("\n--- Client Statistics ---\n")
	fmt.Printf("Configured concurrency: %d\n", concurrency)
	fmt.Printf("Historical max active requests: %d\n", atomic.LoadInt64(&maxActiveReqs))

	// Server reported concurrency
	serverMax := atomic.LoadInt64(&serverReportedMax)
	serverTotal := atomic.LoadInt64(&serverReportedTotal)
	serverCount := atomic.LoadInt64(&serverReportedCount)

	fmt.Printf("\n--- Server-side Concurrency Statistics ---\n")
	if serverCount > 0 {
		avgServerConcurrent := float64(serverTotal) / float64(serverCount)
		fmt.Printf("Server reported max concurrency: %d\n", serverMax)
		fmt.Printf("Server reported avg concurrency: %.2f\n", avgServerConcurrent)
		fmt.Printf("   (Based on %d responses)\n", serverCount)

		if serverMax <= 1000 {
			fmt.Printf("\nCONCLUSION: Server max concurrency %d <= 1000, rate limiting is working!\n", serverMax)
		} else {
			fmt.Printf("\nWARNING: Server max concurrency %d > 1000, rate limiting may not be working!\n", serverMax)
		}
	} else {
		fmt.Printf("WARNING: Server did not return concurrency info\n")
		fmt.Printf("   Cannot directly verify server-side concurrency limit\n")
		fmt.Printf("   Suggestions:\n")
		fmt.Printf("   1. Modify server to return current concurrency\n")
		fmt.Printf("   2. Or check ALB CloudWatch ActiveConnectionCount metric\n")
		fmt.Printf("   3. Or add logging/monitoring on server side\n")

		// Still provide client estimate (but mark as inaccurate)
		if success > 0 {
			avgTime := time.Duration(totalTime / success)
			successQPS := float64(success) / totalDuration.Seconds()
			estimatedServerConcurrency := successQPS * avgTime.Seconds()
			fmt.Printf("\n--- Client Estimate (for reference only, inaccurate) ---\n")
			fmt.Printf("Estimated concurrency: %.0f\n", estimatedServerConcurrency)
			fmt.Printf("Calculation: QPS(%.2f) x Avg response time(%.3fs)\n",
				successQPS, avgTime.Seconds())
			fmt.Printf("WARNING: This estimate includes queue time and will be inflated\n")
		}
	}

	fmt.Printf("\n--- Request Statistics ---\n")
	fmt.Printf("Total duration: %v\n", totalDuration)
	fmt.Printf("Total requests: %d\n", success+failed)
	fmt.Printf("Success: %d\n", success)
	fmt.Printf("Failed: %d\n", failed)

	if failed > 0 {
		fmt.Printf("  Failure details:\n")
		t := atomic.LoadInt64(&timeout)
		c := atomic.LoadInt64(&connError)
		st := atomic.LoadInt64(&statusError)
		fmt.Printf("    - Timeout: %d\n", t)
		fmt.Printf("    - Connection error: %d\n", c)
		fmt.Printf("    - Status code error: %d\n", st)
		if st > 0 {
			fmt.Printf("    Error status code distribution:\n")
			statusCodes.Range(func(key, value interface{}) bool {
				code := key.(int)
				count := atomic.LoadInt64(value.(*int64))
				if count > 0 {
					fmt.Printf("      HTTP %d: %d times\n", code, count)
				}
				return true
			})
		}
	}

	if success+failed > 0 {
		fmt.Printf("Success rate: %.2f%%\n", float64(success)/float64(success+failed)*100)
	}

	if success > 0 {
		avgTime := time.Duration(totalTime / success)
		fmt.Printf("\n--- Response Time Statistics ---\n")
		fmt.Printf("Avg response time: %v\n", avgTime)
		fmt.Printf("Min response time: %v\n", time.Duration(minTime))
		fmt.Printf("Max response time: %v\n", time.Duration(maxTime))
	}

	fmt.Printf("\n--- QPS Statistics ---\n")
	fmt.Printf("Avg QPS: %.2f\n", float64(success+failed)/totalDuration.Seconds())
	fmt.Printf("Success QPS: %.2f\n", float64(success)/totalDuration.Seconds())
}
