package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type benchResult struct {
	label        string
	totalReqs    int
	concurrency  int
	successCount int64
	failCount    int64
	newConns     int64
	reusedConns  int64
	totalTime    time.Duration
	avgLatency   time.Duration
	protoSample  string
	multiplexing bool
}

func main() {
	targetURL := flag.String("url", "http://localhost:8080/api/v1/protocol", "Target endpoint supporting HTTP/1.0 and HTTP/2.0 (h2c)")
	totalReqs := flag.Int("n", 40, "Total number of requests per protocol")
	concurrency := flag.Int("c", 10, "Concurrent workers")
	flag.Parse()

	parsed, err := url.Parse(*targetURL)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid url: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("Nocturnlearn HTTP/1.0 vs HTTP/2.0 (h2c) Comparison\n")
	fmt.Printf("Target: %s | Requests: %d | Concurrency: %d\n\n", *targetURL, *totalReqs, *concurrency)

	res10 := runHTTP10(parsed, *totalReqs, *concurrency)
	res20 := runHTTP20(parsed, *totalReqs, *concurrency)

	printReport(res10, res20)
}

func runHTTP10(target *url.URL, total, concurrency int) benchResult {
	addr := target.Host
	if !strings.Contains(addr, ":") {
		addr += ":80"
	}
	path := target.RequestURI()
	if path == "" {
		path = "/"
	}

	var okCount, failCount, newConns, totalLatNs atomic.Int64
	var sampleMu sync.Mutex
	var protoSample string
	var multiplexing bool

	jobs := make(chan struct{}, total)
	for i := 0; i < total; i++ {
		jobs <- struct{}{}
	}
	close(jobs)

	start := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range jobs {
				reqStart := time.Now()
				conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
				if err != nil {
					failCount.Add(1)
					continue
				}
				newConns.Add(1)

				rawReq := fmt.Sprintf("GET %s HTTP/1.0\r\nHost: %s\r\nConnection: close\r\nUser-Agent: nocturnlearn-http10-bench\r\n\r\n", path, target.Host)
				if _, err := io.WriteString(conn, rawReq); err != nil {
					_ = conn.Close()
					failCount.Add(1)
					continue
				}

				resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodGet})
				if err != nil {
					_ = conn.Close()
					failCount.Add(1)
					continue
				}
				body, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				_ = conn.Close()

				if resp.StatusCode >= 200 && resp.StatusCode < 300 {
					okCount.Add(1)
					totalLatNs.Add(time.Since(reqStart).Nanoseconds())

					sampleMu.Lock()
					if protoSample == "" {
						var info struct {
							Protocol     string `json:"protocol"`
							Multiplexing bool   `json:"multiplexing"`
						}
						if err := json.Unmarshal(body, &info); err == nil && info.Protocol != "" {
							protoSample = info.Protocol
							multiplexing = info.Multiplexing
						} else {
							protoSample = resp.Proto
						}
					}
					sampleMu.Unlock()
				} else {
					failCount.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)

	var avg time.Duration
	if ok := okCount.Load(); ok > 0 {
		avg = time.Duration(totalLatNs.Load() / ok)
	}

	return benchResult{
		label:        "HTTP/1.0 (non-persistent)",
		totalReqs:    total,
		concurrency:  concurrency,
		successCount: okCount.Load(),
		failCount:    failCount.Load(),
		newConns:     newConns.Load(),
		reusedConns:  0,
		totalTime:    elapsed,
		avgLatency:   avg,
		protoSample:  protoSample,
		multiplexing: multiplexing,
	}
}

func runHTTP20(target *url.URL, total, concurrency int) benchResult {
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)

	transport := &http.Transport{
		Protocols: protocols,
	}
	defer transport.CloseIdleConnections()

	client := &http.Client{
		Transport: transport,
		Timeout:   10 * time.Second,
	}

	var okCount, failCount, newConns, reusedConns, totalLatNs atomic.Int64
	var sampleMu sync.Mutex
	var protoSample string
	var multiplexing bool

	// Warm up 1 request so the single h2c TCP connection is established before concurrent multiplexing.
	warmupReq, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, target.String(), nil)
	if resp, err := client.Do(warmupReq); err == nil {
		_, _ = io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		newConns.Add(1)
	}

	jobs := make(chan struct{}, total)
	for i := 0; i < total; i++ {
		jobs <- struct{}{}
	}
	close(jobs)

	start := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range jobs {
				reqStart := time.Now()
				trace := &httptrace.ClientTrace{
					GotConn: func(info httptrace.GotConnInfo) {
						if info.Reused {
							reusedConns.Add(1)
						} else {
							newConns.Add(1)
						}
					},
				}
				ctx := httptrace.WithClientTrace(context.Background(), trace)
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
				if err != nil {
					failCount.Add(1)
					continue
				}

				resp, err := client.Do(req)
				if err != nil {
					failCount.Add(1)
					continue
				}
				body, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()

				if resp.StatusCode >= 200 && resp.StatusCode < 300 {
					okCount.Add(1)
					totalLatNs.Add(time.Since(reqStart).Nanoseconds())

					sampleMu.Lock()
					if protoSample == "" {
						var info struct {
							Protocol     string `json:"protocol"`
							Multiplexing bool   `json:"multiplexing"`
						}
						if err := json.Unmarshal(body, &info); err == nil && info.Protocol != "" {
							protoSample = info.Protocol
							multiplexing = info.Multiplexing
						} else {
							protoSample = resp.Proto
						}
					}
					sampleMu.Unlock()
				} else {
					failCount.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)

	var avg time.Duration
	if ok := okCount.Load(); ok > 0 {
		avg = time.Duration(totalLatNs.Load() / ok)
	}

	return benchResult{
		label:        "HTTP/2.0 (h2c multiplex)",
		totalReqs:    total,
		concurrency:  concurrency,
		successCount: okCount.Load(),
		failCount:    failCount.Load(),
		newConns:     newConns.Load(),
		reusedConns:  reusedConns.Load(),
		totalTime:    elapsed,
		avgLatency:   avg,
		protoSample:  protoSample,
		multiplexing: multiplexing,
	}
}

func printReport(r10, r20 benchResult) {
	fmt.Printf("%-26s | %-10s | %-10s | %-9s | %-12s | %-11s | %-12s\n",
		"Protocol Mode", "ServerProto", "Success", "New TCP", "Reused TCP", "Total Time", "Avg Latency")
	fmt.Println(strings.Repeat("-", 106))
	for _, r := range []benchResult{r10, r20} {
		fmt.Printf("%-26s | %-10s | %4d/%-5d | %-9d | %-12d | %-11s | %-12s\n",
			r.label,
			r.protoSample,
			r.successCount,
			r.totalReqs,
			r.newConns,
			r.reusedConns,
			r.totalTime.Round(time.Millisecond),
			r.avgLatency.Round(time.Microsecond),
		)
	}

	fmt.Println()
	if r20.totalTime > 0 && r10.totalTime > 0 {
		speedup := float64(r10.totalTime) / float64(r20.totalTime)
		fmt.Printf("Summary:\n")
		fmt.Printf("- HTTP/1.0 opened %d separate TCP connections (1 TCP handshake per request, non-persistent).\n", r10.newConns)
		fmt.Printf("- HTTP/2.0 (h2c) used %d new TCP connection(s) and multiplexed %d concurrent streams (multiplexing=%v).\n",
			r20.newConns, r20.reusedConns, r20.multiplexing)
		fmt.Printf("- Speedup (HTTP/1.0 vs HTTP/2.0): %.2fx\n", speedup)
	}
}
