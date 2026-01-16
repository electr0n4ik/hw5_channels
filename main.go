package main

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

type Job struct {
	ID  int
	URL string
}

type Result struct {
	Job      Job
	Status   string
	Duration time.Duration
}

func worker(jobs <-chan Job, results chan<- Result, wg *sync.WaitGroup) {
	defer wg.Done()
	for job := range jobs {
		start := time.Now()
		d := time.Duration(rand.Intn(400)+100) * time.Millisecond
		time.Sleep(d)
		results <- Result{
			Job:      job,
			Status:   "processed",
			Duration: time.Since(start),
		}
	}
}

func main() {
	rand.Seed(time.Now().UnixNano())

	urls := []string{
		"https://example.com",
		"https://golang.org",
		"https://news.ycombinator.com",
		"https://github.com",
		"https://stackoverflow.com",
		"https://openai.com",
		"https://pkg.go.dev",
		"https://go.dev/blog",
		"https://httpbin.org/get",
		"https://example.org",
	}

	const workers = 5
	jobs := make(chan Job)
	results := make(chan Result)

	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go worker(jobs, results, &wg)
	}

	go func() {
		wg.Wait()
		close(results)
	}()

	go func() {
		for i, url := range urls {
			jobs <- Job{ID: i + 1, URL: url}
		}
		close(jobs)
	}()

	var all []Result
	var total time.Duration
	for res := range results {
		all = append(all, res)
		total += res.Duration
	}

	fmt.Println("Report")
	for _, res := range all {
		fmt.Printf("%d %s %s %v\n", res.Job.ID, res.Job.URL, res.Status, res.Duration)
	}
	if len(all) > 0 {
		avg := total / time.Duration(len(all))
		fmt.Printf("Total: %d, Average: %v\n", len(all), avg)
	}
}
