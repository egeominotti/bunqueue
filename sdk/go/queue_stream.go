package bunqueue

import (
	"context"
	"fmt"
	"net"
	"sync"
	"time"
)

const (
	streamSubReqID     = "go-sub"
	streamUnsubReqID   = "go-unsub"
	streamEventBuffer  = 32
	streamUnsubTimeout = 250 * time.Millisecond
)

// GetJobStream fetches buffered stream chunks and closure metadata for jobID.
func (q *Queue) GetJobStream(jobID string, opts ...GetJobStreamOptions) (*JobStreamResult, error) {
	if q == nil || q.Connection == nil {
		return nil, fmt.Errorf("getJobStream: queue has no connection")
	}
	if err := validateStreamJobID(jobID); err != nil {
		return nil, err
	}
	if len(opts) > 1 {
		return nil, fmt.Errorf("at most one GetJobStreamOptions value may be provided")
	}
	var afterSeq, limit int
	if len(opts) == 1 {
		afterSeq = opts[0].AfterSeq
		limit = opts[0].Limit
	}
	afterSeq, limit, err := validateStreamCursor(afterSeq, limit)
	if err != nil {
		return nil, err
	}
	command := map[string]any{
		"cmd":      "GetJobStream",
		"id":       jobID,
		"afterSeq": afterSeq,
	}
	if limit > 0 {
		command["limit"] = limit
	}
	response, err := q.Connection.Call(command)
	if err != nil {
		return nil, err
	}
	return parseJobStreamResult(asMap(response["data"])), nil
}

// StreamJob opens a dedicated TCP subscription to jobID and streams chunk and
// terminal "done" events in strict monotonic seq order until completion or
// context cancellation. Both channels are closed when the stream terminates;
// the error channel is buffered(1) and receives nil on normal completion.
func (q *Queue) StreamJob(
	ctx context.Context,
	jobID string,
	opts ...StreamJobOptions,
) (<-chan JobStreamEvent, <-chan error) {
	eventsCh := make(chan JobStreamEvent, streamEventBuffer)
	errCh := make(chan error, 1)
	failSync := func(err error) (<-chan JobStreamEvent, <-chan error) {
		close(eventsCh)
		errCh <- err
		close(errCh)
		return eventsCh, errCh
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if q == nil || q.Connection == nil {
		return failSync(fmt.Errorf("streamJob: queue has no connection"))
	}
	if err := validateStreamJobID(jobID); err != nil {
		return failSync(err)
	}
	if len(opts) > 1 {
		return failSync(fmt.Errorf("at most one StreamJobOptions value may be provided"))
	}
	afterSeq := 0
	if len(opts) == 1 {
		afterSeq = opts[0].AfterSeq
	}
	afterSeq, _, err := validateStreamCursor(afterSeq, 0)
	if err != nil {
		return failSync(err)
	}
	if err := ctx.Err(); err != nil {
		return failSync(err)
	}
	go func() {
		streamErr := q.runJobStream(ctx, jobID, afterSeq, eventsCh)
		close(eventsCh)
		if streamErr != nil {
			errCh <- streamErr
		}
		close(errCh)
	}()
	return eventsCh, errCh
}

func (q *Queue) runJobStream(
	ctx context.Context,
	jobID string,
	afterSeq int,
	eventsCh chan<- JobStreamEvent,
) error {
	subConn := NewConnection(q.Connection.opts)
	stopCh := make(chan struct{})
	subConn.stopCh = stopCh

	var (
		cancelMu    sync.Mutex
		connecting  = true
		canceled    = false
		rawConn     net.Conn
		stopOnce    sync.Once
		done        = make(chan struct{})
		watcherDone = make(chan struct{})
	)
	stopWatcher := func() {
		stopOnce.Do(func() {
			close(done)
			<-watcherDone
		})
	}
	go func() {
		defer close(watcherDone)
		select {
		case <-ctx.Done():
			close(stopCh)
			cancelMu.Lock()
			canceled = true
			c := rawConn
			isConnecting := connecting
			cancelMu.Unlock()
			if isConnecting {
				subConn.interrupt()
			} else if c != nil {
				_ = c.SetReadDeadline(time.Now())
			}
		case <-done:
		}
	}()
	defer func() {
		stopWatcher()
		subConn.Close()
	}()

	if err := subConn.EnsureConnected(); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return err
	}
	cancelMu.Lock()
	if canceled || ctx.Err() != nil {
		cancelMu.Unlock()
		return ctx.Err()
	}
	connecting = false
	rawConn = subConn.conn
	cancelMu.Unlock()

	pending, err := subscribeJobStream(ctx, rawConn, &cancelMu, &canceled, jobID, afterSeq, subConn.opts.CommandTimeout)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			stopWatcher()
			bestEffortUnsubscribe(rawConn, jobID)
			return ctxErr
		}
		return err
	}

	lastSeenSeq := afterSeq
	shouldUnsub := true
	defer func() {
		stopWatcher()
		if shouldUnsub && rawConn != nil {
			bestEffortUnsubscribe(rawConn, jobID)
		}
	}()

	for _, frame := range pending {
		finished, emitErr := dispatchStreamFrame(ctx, jobID, frame, &lastSeenSeq, eventsCh)
		if finished {
			shouldUnsub = false
		}
		if emitErr != nil || finished {
			return emitErr
		}
	}
	for {
		frame, readErr := readStreamFrame(ctx, rawConn, &cancelMu, &canceled, time.Time{})
		if readErr != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			shouldUnsub = false
			return readErr
		}
		finished, emitErr := dispatchStreamFrame(ctx, jobID, frame, &lastSeenSeq, eventsCh)
		if finished {
			shouldUnsub = false
		}
		if emitErr != nil || finished {
			return emitErr
		}
	}
}

func dispatchStreamFrame(
	ctx context.Context,
	jobID string,
	frame map[string]any,
	lastSeenSeq *int,
	eventsCh chan<- JobStreamEvent,
) (bool, error) {
	switch asString(frame["type"]) {
	case "stream":
		if toIDString(frame["jobId"]) != jobID {
			return false, nil
		}
		chunk := asMap(frame["chunk"])
		seq := asInt(chunk["seq"])
		if seq <= *lastSeenSeq {
			return false, nil
		}
		*lastSeenSeq = seq
		ev := JobStreamEvent{
			Type:      "chunk",
			Seq:       seq,
			Event:     asString(chunk["event"]),
			Data:      chunk["data"],
			Timestamp: asInt64(chunk["timestamp"]),
		}
		select {
		case eventsCh <- ev:
			return false, nil
		case <-ctx.Done():
			return false, ctx.Err()
		}
	case "streamEnd":
		if toIDString(frame["jobId"]) != jobID {
			return false, nil
		}
		state := asString(frame["state"])
		if state == "" {
			state = "unknown"
		}
		ev := JobStreamEvent{
			Type:      "done",
			JobID:     jobID,
			State:     state,
			Result:    frame["result"],
			Error:     asString(frame["error"]),
			Truncated: asBool(frame["truncated"]),
		}
		select {
		case eventsCh <- ev:
			return true, nil
		case <-ctx.Done():
			return false, ctx.Err()
		}
	default:
		return false, nil
	}
}
