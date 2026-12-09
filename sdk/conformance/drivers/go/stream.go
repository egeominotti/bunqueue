package main

import (
	"context"
	"time"

	bunqueue "github.com/egeominotti/bunqueue/sdk/go"
)

func handleGetJobStream(req map[string]any) (map[string]any, error) {
	opts := bunqueue.GetJobStreamOptions{
		AfterSeq: int(num(req["afterSeq"], 0)),
		Limit:    int(num(req["limit"], 0)),
	}
	res, err := queueFor(str(req["queue"])).GetJobStream(str(req["jobId"]), opts)
	if err != nil {
		return nil, err
	}
	chunks := make([]map[string]any, 0, len(res.Chunks))
	for _, c := range res.Chunks {
		chunks = append(chunks, map[string]any{
			"seq":       c.Seq,
			"event":     c.Event,
			"data":      c.Data,
			"timestamp": c.Timestamp,
		})
	}
	out := map[string]any{
		"chunks":    chunks,
		"closed":    res.Closed,
		"truncated": res.Truncated,
	}
	if res.State != "" {
		out["state"] = res.State
	}
	if res.Result != nil {
		out["result"] = res.Result
	}
	if res.Error != "" {
		out["error"] = res.Error
	}
	return out, nil
}

func handleStreamJob(req map[string]any) (map[string]any, error) {
	timeout := time.Duration(num(req["timeoutMs"], 20000)) * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	opts := bunqueue.StreamJobOptions{
		AfterSeq: int(num(req["afterSeq"], 0)),
	}
	eventsCh, errCh := queueFor(str(req["queue"])).StreamJob(ctx, str(req["jobId"]), opts)
	events := make([]map[string]any, 0)
	for ev := range eventsCh {
		if ev.Type == "chunk" {
			events = append(events, map[string]any{
				"type":      "chunk",
				"seq":       ev.Seq,
				"event":     ev.Event,
				"data":      ev.Data,
				"timestamp": ev.Timestamp,
			})
			continue
		}
		item := map[string]any{
			"type":  ev.Type,
			"jobId": ev.JobID,
			"state": ev.State,
		}
		if ev.Result != nil {
			item["result"] = ev.Result
		}
		if ev.Error != "" {
			item["error"] = ev.Error
		}
		if ev.Truncated {
			item["truncated"] = true
		}
		events = append(events, item)
	}
	if err := <-errCh; err != nil {
		return nil, err
	}
	return map[string]any{"events": events}, nil
}
