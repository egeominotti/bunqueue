package main

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	bunqueue "github.com/egeominotti/bunqueue/sdk/go"
)

func queueFor(name string) *bunqueue.Queue {
	if queue, ok := queues[name]; ok {
		return queue
	}
	queue := bunqueue.NewQueue(name, connection)
	queues[name] = queue
	return queue
}

func lookup() *bunqueue.Queue { return queueFor("conf-lookup") }

func observeLockRenewalFailed(req map[string]any) (map[string]any, error) {
	queueName := str(req["queue"])
	lockTTLMs := int(num(req["lockTtlMs"], 120))
	hbMs := num(req["heartbeatIntervalMs"], 320)
	extraWait := time.Duration(num(req["extraWaitMs"], 450)) * time.Millisecond
	timeout := time.Duration(num(req["timeoutMs"], 15000)) * time.Millisecond

	release := make(chan struct{})
	gotEvent := make(chan struct{}, 1)
	var mu sync.Mutex
	var events [][]string

	processor := func(job *bunqueue.Job) (any, error) {
		<-release
		return "done", nil
	}
	worker := bunqueue.NewWorker(queueName, processor, bunqueue.WorkerOptions{
		Host:               connection.Host,
		Port:               connection.Port,
		Token:              connection.Token,
		Concurrency:        1,
		PollTimeoutMs:      300,
		LockTtlMs:          lockTTLMs,
		HeartbeatIntervalS: hbMs / 1000.0,
	})
	worker.On("error", func(...any) {})
	worker.On("failed", func(...any) {})
	worker.On("lockRenewalFailed", func(args ...any) {
		if len(args) == 0 {
			return
		}
		if ids, ok := args[0].([]string); ok {
			copied := append([]string(nil), ids...)
			mu.Lock()
			events = append(events, copied)
			mu.Unlock()
			select {
			case gotEvent <- struct{}{}:
			default:
			}
		}
	})
	done := make(chan struct{})
	go func() {
		_ = worker.Run()
		close(done)
	}()
	defer func() {
		close(release)
		worker.Close()
		<-done
	}()

	select {
	case <-gotEvent:
	case <-time.After(timeout):
		return nil, fmt.Errorf("lockRenewalFailed was not emitted before timeoutMs")
	}
	time.Sleep(extraWait)
	mu.Lock()
	snapshot := make([][]string, len(events))
	copy(snapshot, events)
	mu.Unlock()
	return map[string]any{"events": snapshot}, nil
}

func deepThrow(n int) {
	if n <= 0 {
		panic("BOOM-CONFORMANCE")
	}
	deepThrow(n - 1)
}

func jobView(job *bunqueue.Job) map[string]any {
	if job == nil {
		return nil
	}
	view := map[string]any{"id": job.ID(), "name": job.Name(), "data": job.Data()}
	if stack := job.Stacktrace(); stack != nil {
		view["stacktrace"] = stack
	}
	if weight := job.Weight(); weight > 1 {
		view["weight"] = weight
	}
	if processedBy := job.ProcessedBy(); processedBy != "" {
		view["processedBy"] = processedBy
	}
	return view
}

func processUntil(req map[string]any) error {
	queueName := str(req["queue"])
	queue := queueFor(queueName)
	behavior := str(req["behavior"])
	until, _ := req["until"].(map[string]any)
	timeout := time.Duration(num(req["timeoutMs"], 20000)) * time.Millisecond
	resultVal, hasResult := req["result"]
	streamChunks := sliceOf(req["streamChunks"])

	var mu sync.Mutex
	failedOnce := map[string]bool{}
	processor := func(job *bunqueue.Job) (any, error) {
		switch behavior {
		case "unrecoverable":
			return nil, bunqueue.NewUnrecoverableError("conformance poison")
		case "deepThrow":
			deepThrow(25)
		case "failOnce":
			mu.Lock()
			first := !failedOnce[job.ID()]
			failedOnce[job.ID()] = true
			mu.Unlock()
			if first {
				return nil, fmt.Errorf("conformance transient")
			}
		}
		for _, raw := range streamChunks {
			item := mapOf(raw)
			var err error
			if evRaw, ok := item["event"]; ok && evRaw != nil {
				_, err = job.Stream(item["data"], str(evRaw))
			} else {
				_, err = job.Stream(item["data"])
			}
			if err != nil {
				return nil, err
			}
		}
		if behavior == "returnProcessedBy" {
			return job.ProcessedBy(), nil
		}
		if hasResult {
			return resultVal, nil
		}
		return "ok", nil
	}

	workerOpts := bunqueue.WorkerOptions{
		Host:          connection.Host,
		Port:          connection.Port,
		Token:         connection.Token,
		PollTimeoutMs: 300,
	}
	if batch, ok := req["batchSize"]; ok {
		workerOpts.BatchSize = int(num(batch, 10)) // verbatim: the SDK must clamp
	}
	if v, ok := req["minWaitMs"]; ok {
		workerOpts.MinWaitMs = int(num(v, 0))
	}
	if v, ok := req["minWaiting"]; ok {
		workerOpts.MinWaiting = int(num(v, 0))
	}
	if rawVal, exists := req["workerName"]; exists && rawVal != nil {
		s, ok := rawVal.(string)
		if !ok {
			return fmt.Errorf("workerName must be a string")
		}
		workerOpts.Name = s
	}
	if rawVal, exists := req["tags"]; exists && rawVal != nil {
		rawTags, ok := rawVal.([]any)
		if !ok {
			return fmt.Errorf("tags must be an array of strings")
		}
		tags := make([]string, len(rawTags))
		for i, raw := range rawTags {
			s, ok := raw.(string)
			if !ok {
				return fmt.Errorf("tags[%d] must be a string", i)
			}
			tags[i] = s
		}
		workerOpts.Tags = tags
	}
	if rawVal, exists := req["removeOnComplete"]; exists && rawVal != nil {
		policy, err := parseKeepJobs(rawVal, "removeOnComplete")
		if err != nil {
			return err
		}
		workerOpts.RemoveOnComplete = policy
	}
	if rawVal, exists := req["removeOnFail"]; exists && rawVal != nil {
		policy, err := parseKeepJobs(rawVal, "removeOnFail")
		if err != nil {
			return err
		}
		workerOpts.RemoveOnFail = policy
	}
	if rawVal, exists := req["backoffStrategy"]; exists && rawVal != nil {
		name, ok := rawVal.(string)
		if !ok {
			return fmt.Errorf("backoffStrategy must be a string")
		}
		switch name {
		case "linear150":
			workerOpts.BackoffStrategy = func(attemptsMade int, _ string, _ error, _ *bunqueue.Job) int {
				return attemptsMade * 150
			}
		case "zero":
			workerOpts.BackoffStrategy = func(int, string, error, *bunqueue.Job) int {
				return 0
			}
		case "abort":
			workerOpts.BackoffStrategy = func(int, string, error, *bunqueue.Job) int {
				return -1
			}
		default:
			return fmt.Errorf("unknown backoffStrategy: %s", name)
		}
	}
	var processed atomic.Int64
	worker := bunqueue.NewWorker(queueName, processor, workerOpts)
	worker.On("error", func(...any) {})
	worker.On("completed", func(...any) { processed.Add(1) })
	worker.On("failed", func(...any) { processed.Add(1) })
	var runErr error
	done := make(chan struct{})
	go func() {
		runErr = worker.Run()
		close(done)
	}()
	defer func() {
		worker.Stop()
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			worker.Close()
		}
	}()

	reached := func() bool {
		if want, ok := until["processed"]; ok && processed.Load() < int64(num(want, 0)) {
			return false
		}
		_, needCompleted := until["completed"]
		_, needFailed := until["failed"]
		if needCompleted || needFailed {
			counts, err := queue.GetJobCounts()
			if err != nil {
				return false
			}
			if want, ok := until["completed"]; ok && counts["completed"] < int(num(want, 0)) {
				return false
			}
			if want, ok := until["failed"]; ok && counts["failed"] < int(num(want, 0)) {
				return false
			}
		}
		if want, ok := until["dlq"]; ok {
			entries, err := queue.GetDlq(0)
			if err != nil || len(entries) < int(num(want, 0)) {
				return false
			}
		}
		return true
	}

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		select {
		case <-done:
			if runErr != nil {
				return runErr
			}
		default:
		}
		if reached() {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("until condition not reached before timeoutMs")
}
