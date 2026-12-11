package bunqueue

import (
	"math"
	"math/rand"
	"os"
	"sync"
	"time"
)

// Processor handles one job; return a result to ACK or an error to FAIL.
// Return or panic with *UnrecoverableError to skip retries straight to the DLQ.
type Processor func(job *Job) (any, error)

// WorkerOptions configures a Worker (Concurrency > 1 uses a bounded goroutine pool).
type WorkerOptions struct {
	Host               string
	Port               int
	Token              string
	TLS                *TLSOptions
	Concurrency        int               // default 4
	BatchSize          int               // default 10, clamped to [1, 1000] (server PULLB cap)
	PollTimeoutMs      int               // default 5000, capped at 30000; negative = non-blocking pulls (see emptyPullDelay)
	LockTtlMs          int               // default 30000; zero or negative uses the default
	HeartbeatIntervalS float64           // positive seconds enable heartbeats (clamped to [1ms, max time.Duration]); zero/negative/non-finite disables
	DisableHeartbeat   bool              // explicit off, even when HeartbeatIntervalS is positive
	Name               string            // optional worker display name (trimmed, 1..256 UTF-16 units, no NUL; empty uses WorkerID)
	Group              *GroupPullOptions // optional broker-enforced per-group defaults
	MinWaitMs          int               // only claim jobs waiting at least N ms (0 = disabled, clamped to [0, 2^53-1])
	MinWaiting         int               // only claim when at least N ready jobs wait (0 = disabled, clamped to [0, 2^53-1])
	Tags               []string          // only claim jobs carrying every specified tag (ALL/@> containment; 1..64 entries, 1..256 chars, no NUL)
	RemoveOnComplete   *KeepJobsPolicy   // optional worker-level completed-job retention policy (nil or false = keep all)
	RemoveOnFail       *KeepJobsPolicy   // optional worker-level failed-job retention policy (nil or false = keep all)
	BackoffStrategy    BackoffStrategy   // optional custom backoff strategy for non-built-in backoff types
	OnEvent            TelemetryCallback
}

// Worker pulls jobs over TCP and runs a processor with bounded concurrency.
// All queue semantics (retry, backoff, DLQ, priorities) live in the server.
type Worker struct {
	Queue      string
	WorkerID   string
	Connection *Connection

	processor           Processor
	commandConnection   *Connection
	heartbeatConnection *Connection
	concurrency         int
	batchSize           int
	pollTimeoutMs       int
	lockTtlMs           int
	heartbeatIntervalS  float64
	name                string
	customName          string
	nameErr             error
	group               map[string]any
	minWaitMs           int
	minWaiting          int
	tags                []string
	tagsErr             error
	retention           workerRetention
	backoffStrategy     BackoffStrategy

	mu                   sync.Mutex
	active               map[uint64]activeDelivery // unique delivery seq -> (job id, lock token)
	nextDelivery         uint64
	listeners            map[string][]func(...any)
	running              bool
	stopped              bool
	closingEmitted       bool
	stopCh               chan struct{} // closed once by Stop/Close; wakes waitOrStop and pull socket
	stopOnce             sync.Once
	hbStopCh             chan struct{} // closed on final heartbeat teardown to unblock hung broker calls
	hbStopOnce           sync.Once
	wasBusy              bool
	registeredGeneration int
	lastPullGeneration   int
	processed            int
	failed               int
	ackEligible          int
	ackPending           []pendingAck
	ackFlushing          bool
	ackTimer             *time.Timer
	ackTimerSeq          uint64

	registerMu       sync.Mutex
	slots            chan struct{}
	loopWG           sync.WaitGroup
	inFlight         sync.WaitGroup
	ackFlushWG       sync.WaitGroup
	stopHb           chan struct{}
	heartbeatWG      sync.WaitGroup
	hbStarted        bool
	hbWatcherStarted bool
	activeChanged    chan struct{}
	slotChanged      chan struct{}
	closeOnce        sync.Once
}

var workerBackoff = []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second, 5 * time.Second}

// NewWorker builds a worker; call Run() to start the blocking pull loop.
func NewWorker(queue string, processor Processor, opts WorkerOptions) *Worker {
	concurrency := opts.Concurrency
	if concurrency < 1 {
		concurrency = 4
	}
	// The server rejects PULLB count > 1000: clamp, never wedge the loop.
	batchSize := opts.BatchSize
	if batchSize == 0 {
		batchSize = 10
	}
	batchSize = min(max(1, batchSize), 1000)
	pollTimeout := opts.PollTimeoutMs
	if pollTimeout < 0 {
		pollTimeout = 0
	} else if pollTimeout == 0 {
		pollTimeout = 5000
	}
	pollTimeout = min(pollTimeout, 30_000)
	lockTtl := opts.LockTtlMs
	if lockTtl <= 0 {
		lockTtl = 30_000 // the broker rejects lockTtl < 1 on every PULLB
	}
	heartbeat := opts.HeartbeatIntervalS
	if heartbeat <= 0 || math.IsNaN(heartbeat) || math.IsInf(heartbeat, 0) || opts.DisableHeartbeat {
		heartbeat = 0 // disabled: no ticker at all (never a 0-interval storm)
	} else {
		heartbeat = heartbeatPeriod(heartbeat).Seconds() // the effective, ticker-safe interval
	}
	hostname, _ := os.Hostname()
	workerID := defaultWorkerID(hostname, os.Getpid(), rand.Uint32())
	customName, nameErr := normalizeWorkerName(opts.Name)
	name := customName
	if name == "" {
		name = workerID
	}
	connectionOptions := Options{
		Host: opts.Host, Port: opts.Port, Token: opts.Token, TLS: opts.TLS, OnEvent: opts.OnEvent,
	}
	stopCh := make(chan struct{})
	hbStopCh := make(chan struct{})
	pullConn := NewConnection(connectionOptions)
	pullConn.stopCh = stopCh
	heartbeatConn := NewConnection(connectionOptions)
	heartbeatConn.stopCh = hbStopCh
	tags, tagsErr := normalizePullTags(opts.Tags)
	return &Worker{
		Queue:                queue,
		WorkerID:             workerID,
		Connection:           pullConn,
		commandConnection:    NewConnection(connectionOptions),
		heartbeatConnection:  heartbeatConn,
		processor:            processor,
		concurrency:          concurrency,
		batchSize:            batchSize,
		pollTimeoutMs:        pollTimeout,
		lockTtlMs:            lockTtl,
		heartbeatIntervalS:   heartbeat,
		name:                 name,
		customName:           customName,
		nameErr:              nameErr,
		group:                groupPullToWire(opts.Group),
		minWaitMs:            clampPullFilter(opts.MinWaitMs),
		minWaiting:           clampPullFilter(opts.MinWaiting),
		tags:                 tags,
		tagsErr:              tagsErr,
		retention:            initWorkerRetention(opts.RemoveOnComplete, opts.RemoveOnFail),
		backoffStrategy:      opts.BackoffStrategy,
		active:               map[uint64]activeDelivery{},
		listeners:            map[string][]func(...any){},
		stopCh:               stopCh,
		hbStopCh:             hbStopCh,
		registeredGeneration: -1,
		lastPullGeneration:   -1,
		slots:                make(chan struct{}, concurrency),
		activeChanged:        make(chan struct{}, 1),
		slotChanged:          make(chan struct{}, 1),
	}
}

// On registers an event callback: ready, active, completed, failed, error,
// drained, closed. Callbacks run on worker goroutines; a panicking callback
// never kills the loop.
func (w *Worker) On(event string, fn func(...any)) *Worker {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.listeners[event] = append(w.listeners[event], fn)
	return w
}

// Run blocks pulling and processing jobs until Stop() or Close() is called.
// Returns ErrWorkerAlreadyRunning if called concurrently while already running.
// If Stop() or Close() was already called before Run(), Run exits immediately.
func (w *Worker) Run() error {
	if err := w.validateStart(); err != nil {
		return err
	}
	w.mu.Lock()
	if w.running {
		w.mu.Unlock()
		return ErrWorkerAlreadyRunning
	}
	if w.stopped {
		w.mu.Unlock()
		w.Close()
		return nil
	}
	w.running = true
	w.loopWG.Add(1)
	w.mu.Unlock()

	if err := w.safeRegister(w.stopCh); err != nil && !w.isStopped() {
		w.emit("error", err)
	}
	w.startHeartbeat()
	if !w.isStopped() {
		w.emit("ready")
	}
	backoffIdx := 0
	for !w.isStopped() {
		if err := w.pollOnce(); err != nil {
			if w.isStopped() {
				break
			}
			w.emit("error", err)
			w.waitOrStop(jitteredDuration(workerBackoff[min(backoffIdx, len(workerBackoff)-1)]))
			backoffIdx++
			continue
		}
		backoffIdx = 0
	}
	w.mu.Lock()
	w.running = false
	w.mu.Unlock()
	w.loopWG.Done()
	w.Close()
	return nil
}

// Stop asks the pull loop to exit promptly and lets in-flight jobs drain.
func (w *Worker) Stop() {
	w.mu.Lock()
	w.signalStopLocked()
	var stopHb chan struct{}
	if w.hbStarted && !w.hbWatcherStarted {
		w.hbWatcherStarted = true
		stopHb = w.stopHb
		w.heartbeatWG.Add(1)
	}
	w.mu.Unlock()
	w.Connection.interrupt()
	w.heartbeatConnection.interruptIfStopped()
	if stopHb != nil {
		go w.watchIdleHeartbeatInterrupt(stopHb)
	}
}

// Close stops polling, drains in-flight jobs while keeping job heartbeats alive,
// stops heartbeats, unregisters, closes sockets, and emits "closed" once.
func (w *Worker) Close() {
	var emitClosing bool
	w.mu.Lock()
	if !w.closingEmitted {
		w.closingEmitted = true
		emitClosing = true
	}
	w.mu.Unlock()
	if emitClosing {
		w.emit("closing", "closing queue")
	}
	w.Stop()

	w.loopWG.Wait()
	w.inFlight.Wait()
	w.drainAckBatcher()
	w.stopHeartbeat()

	var shouldEmitClosed bool
	w.closeOnce.Do(func() {
		w.mu.Lock()
		registered := w.registeredGeneration >= 0
		w.registeredGeneration = -1
		w.mu.Unlock()
		if registered && w.heartbeatConnection.IsConnected() {
			_, _ = w.heartbeatConnection.CallTimeout(
				map[string]any{"cmd": "UnregisterWorker", "workerId": w.WorkerID},
				5*time.Second,
			)
		}
		w.Connection.Close()
		w.commandConnection.Close()
		w.heartbeatConnection.Close()
		shouldEmitClosed = true
	})
	if shouldEmitClosed {
		w.emit("closed")
	}
}
