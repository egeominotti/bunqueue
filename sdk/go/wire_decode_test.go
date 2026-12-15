package bunqueue

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"reflect"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/vmihailenco/msgpack/v5"
)

func mustEncodeTestFrame(t *testing.T, v any) []byte {
	t.Helper()
	b, err := encodeFrame(v)
	if err != nil {
		t.Fatalf("encodeFrame(%#v): %v", v, err)
	}
	return b
}

func TestWireDecodePushAndPushBatchParityAndValidation(t *testing.T) {
	t.Run("PUSH valid string and numeric ids and missing id", func(t *testing.T) {
		var r pushReply
		env, err := r.decode(mustEncodeTestFrame(t, map[string]any{"ok": true, "reqId": "go-1", "id": "job-42"}), "go-1")
		if err != nil || !env.ok || env.reqID != "go-1" || r.id != "job-42" {
			t.Fatalf("PUSH string id: env=%+v id=%q err=%v", env, r.id, err)
		}
		env, err = r.decode(mustEncodeTestFrame(t, map[string]any{"ok": true, "reqId": "go-2", "id": 98765}), "go-2")
		if err != nil || !env.ok || r.id != "98765" {
			t.Fatalf("PUSH numeric id: env=%+v id=%q err=%v", env, r.id, err)
		}
		// ext-0 id decodes as empty -> Queue.Add rejects missing id.
		var raw bytes.Buffer
		raw.WriteByte(0x83)
		raw.Write([]byte{0xa2, 'o', 'k', 0xc3})
		raw.Write([]byte{0xa5, 'r', 'e', 'q', 'I', 'd', 0xa4, 'g', 'o', '-', '3'})
		raw.Write([]byte{0xa2, 'i', 'd', 0xd4, 0x00, 0x00})
		env, err = r.decode(raw.Bytes(), "go-3")
		if err != nil || !env.ok || r.id != "" {
			t.Fatalf("PUSH ext-0 id: env=%+v id=%q err=%v", env, r.id, err)
		}
	})

	t.Run("PUSHB valid and malformed proxy replies", func(t *testing.T) {
		q := testQueue(t, "typed-pushb")
		ids, err := q.AddBulk([]BulkEntry{
			{Name: "a", Data: map[string]any{"k": 1}, Opts: JobOptions{"priority": 2, "debounce": map[string]any{"id": "d1"}}},
			{Name: "b", Data: nil, Opts: JobOptions{"jobId": "custom-typed-b"}},
		})
		if err != nil || len(ids) != 2 || ids[0] == "" || ids[1] == "" {
			t.Fatalf("AddBulk live broker = (%v, %v)", ids, err)
		}
		emptyIDs, err := q.AddBulk(nil)
		if err != nil || len(emptyIDs) != 0 {
			t.Fatalf("AddBulk(nil) = (%v, %v)", emptyIDs, err)
		}

		for _, tc := range []struct {
			name  string
			reply map[string]any
		}{
			{"missing ids", map[string]any{"ok": true}},
			{"non-array ids", map[string]any{"ok": true, "ids": "bad"}},
			{"empty id", map[string]any{"ok": true, "ids": []any{"ok-1", ""}}},
			{"count mismatch", map[string]any{"ok": true, "ids": []any{"only-one"}}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				proxy := startRealTCPProxy(t, shared.port, func(cmd string, _ map[string]any) proxyAction {
					if cmd == "PUSHB" {
						return proxyAction{kind: proxyReply, reply: tc.reply}
					}
					return proxyAction{kind: proxyForward}
				}, nil)
				pq := NewQueue(q.Name, Options{Host: "127.0.0.1", Port: proxy.port})
				defer pq.Close()
				if got, err := pq.AddBulk([]BulkEntry{{Name: "x"}, {Name: "y"}}); err == nil {
					t.Fatalf("expected error for %s, got ids=%v", tc.name, got)
				}
			})
		}
	})
}

func TestWireDecodeAckAndAckBatchParity(t *testing.T) {
	t.Run("terminalOutcomeReply matches terminalOutcomeApplied", func(t *testing.T) {
		cases := []struct {
			name    string
			body    []byte
			applied bool
			wantErr bool
		}{
			{"minimal ok", mustEncodeTestFrame(t, map[string]any{"ok": true, "reqId": "go-1"}), true, false},
			{"nil data", mustEncodeTestFrame(t, map[string]any{"ok": true, "reqId": "go-1", "data": nil}), true, false},
			{"already finalized", mustEncodeTestFrame(t, map[string]any{"ok": true, "reqId": "go-1", "data": map[string]any{"applied": false, "reason": "already-finalized"}}), false, false},
			{"malformed string data", mustEncodeTestFrame(t, map[string]any{"ok": true, "reqId": "go-1", "data": "bad"}), false, true},
			{"unknown reason", mustEncodeTestFrame(t, map[string]any{"ok": true, "reqId": "go-1", "data": map[string]any{"applied": false, "reason": "other"}}), false, true},
			{"applied true object", mustEncodeTestFrame(t, map[string]any{"ok": true, "reqId": "go-1", "data": map[string]any{"applied": true, "reason": "already-finalized"}}), false, true},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var rep terminalOutcomeReply
				env, frameErr := rep.decode(tc.body, "go-1")
				if frameErr != nil || !env.ok {
					t.Fatalf("frame decode failed: env=%+v err=%v", env, frameErr)
				}
				if (rep.err != nil) != tc.wantErr || rep.applied != tc.applied {
					t.Fatalf("got (applied=%v, err=%v), want (applied=%v, wantErr=%v)", rep.applied, rep.err, tc.applied, tc.wantErr)
				}
			})
		}
	})

	t.Run("ackBatchReply matches ackBatchIgnoredSet across all valid and invalid cases", func(t *testing.T) {
		uniqueBatch := []pendingAck{{id: "a"}, {id: "b"}}
		dupBatch := []pendingAck{{id: "same"}, {id: "same"}}

		valid := []struct {
			name  string
			batch []pendingAck
			resp  map[string]any
			want  []bool
		}{
			{"no data", uniqueBatch, map[string]any{"ok": true, "reqId": "go-1"}, []bool{false, false}},
			{"nil data", uniqueBatch, map[string]any{"ok": true, "reqId": "go-1", "data": nil}, []bool{false, false}},
			{"empty map", uniqueBatch, map[string]any{"ok": true, "reqId": "go-1", "data": map[string]any{}}, []bool{false, false}},
			{"positional dup ids", dupBatch, map[string]any{"ok": true, "reqId": "go-1", "data": map[string]any{"ignoredIndices": []any{1}, "ignoredIds": []any{"same"}}}, []bool{false, true}},
			{"nil indices + ids", uniqueBatch, map[string]any{"ok": true, "reqId": "go-1", "data": map[string]any{"ignoredIndices": nil, "ignoredIds": []any{"a"}}}, []bool{true, false}},
			{"indices + nil ids", uniqueBatch, map[string]any{"ok": true, "reqId": "go-1", "data": map[string]any{"ignoredIndices": []any{1}, "ignoredIds": nil}}, []bool{false, true}},
			{"float integer index", uniqueBatch, map[string]any{"ok": true, "reqId": "go-1", "data": map[string]any{"ignoredIndices": []any{float64(0)}}}, []bool{true, false}},
			{"unique ignoredIds", uniqueBatch, map[string]any{"ok": true, "reqId": "go-1", "data": map[string]any{"ignoredIds": []any{"b"}}}, []bool{false, true}},
		}
		for _, tc := range valid {
			t.Run("valid/"+tc.name, func(t *testing.T) {
				var rep ackBatchReply
				if _, err := rep.decode(mustEncodeTestFrame(t, tc.resp), "go-1"); err != nil {
					t.Fatalf("decode: %v", err)
				}
				got, err := rep.validate(tc.batch)
				if err != nil {
					t.Fatalf("validate: %v", err)
				}
				for i, want := range tc.want {
					gotVal := got != nil && got[i]
					if gotVal != want {
						t.Fatalf("ignored[%d] = %v, want %v", i, gotVal, want)
					}
				}
			})
		}

		invalid := []struct {
			name  string
			batch []pendingAck
			resp  map[string]any
		}{
			{"non-map data", uniqueBatch, map[string]any{"ok": true, "reqId": "go-1", "data": "bad"}},
			{"unexpected key", uniqueBatch, map[string]any{"ok": true, "reqId": "go-1", "data": map[string]any{"unexpected": true}}},
			{"single-ack shape", uniqueBatch, map[string]any{"ok": true, "reqId": "go-1", "data": map[string]any{"applied": false, "reason": "already-finalized"}}},
			{"extra unknown key", uniqueBatch, map[string]any{"ok": true, "reqId": "go-1", "data": map[string]any{"ignoredIndices": []any{0}, "extra": 1}}},
			{"duplicate index", uniqueBatch, map[string]any{"ok": true, "reqId": "go-1", "data": map[string]any{"ignoredIndices": []any{0, 0}}}},
			{"out-of-bounds index", uniqueBatch, map[string]any{"ok": true, "reqId": "go-1", "data": map[string]any{"ignoredIndices": []any{2}}}},
			{"negative index", uniqueBatch, map[string]any{"ok": true, "reqId": "go-1", "data": map[string]any{"ignoredIndices": []any{-1}}}},
			{"fractional index", uniqueBatch, map[string]any{"ok": true, "reqId": "go-1", "data": map[string]any{"ignoredIndices": []any{0.5}}}},
			{"mismatched id", uniqueBatch, map[string]any{"ok": true, "reqId": "go-1", "data": map[string]any{"ignoredIndices": []any{0}, "ignoredIds": []any{"b"}}}},
			{"non-string id with index", uniqueBatch, map[string]any{"ok": true, "reqId": "go-1", "data": map[string]any{"ignoredIndices": []any{0}, "ignoredIds": []any{123}}}},
			{"mismatched ids len", uniqueBatch, map[string]any{"ok": true, "reqId": "go-1", "data": map[string]any{"ignoredIndices": []any{0}, "ignoredIds": []any{}}}},
			{"only nil indices", uniqueBatch, map[string]any{"ok": true, "reqId": "go-1", "data": map[string]any{"ignoredIndices": nil}}},
			{"both nil", uniqueBatch, map[string]any{"ok": true, "reqId": "go-1", "data": map[string]any{"ignoredIndices": nil, "ignoredIds": nil}}},
			{"unknown id", uniqueBatch, map[string]any{"ok": true, "reqId": "go-1", "data": map[string]any{"ignoredIds": []any{"ghost"}}}},
			{"dup id", uniqueBatch, map[string]any{"ok": true, "reqId": "go-1", "data": map[string]any{"ignoredIds": []any{"a", "a"}}}},
			{"ambiguous dup batch", dupBatch, map[string]any{"ok": true, "reqId": "go-1", "data": map[string]any{"ignoredIds": []any{"same"}}}},
		}
		for _, tc := range invalid {
			t.Run("invalid/"+tc.name, func(t *testing.T) {
				var rep ackBatchReply
				if _, err := rep.decode(mustEncodeTestFrame(t, tc.resp), "go-1"); err != nil {
					t.Fatalf("decode: %v", err)
				}
				if got, err := rep.validate(tc.batch); err == nil {
					t.Fatalf("expected error for %s, got %v", tc.name, got)
				}
			})
		}
	})
}

func TestWireJobFullV7FieldsCustomKeysLegacyEnvelopeAndRawMap(t *testing.T) {
	ts := time.Date(2026, 12, 15, 1, 2, 3, 0, time.UTC)
	tsExtBytes, err := msgpack.Marshal(ts)
	if err != nil {
		t.Fatal(err)
	}
	// Verify non-zero ext (-1 timestamp) parity in readAny.
	rExt := mpReader{buf: tsExtBytes}
	decodedExt, err := rExt.readAny()
	if err != nil {
		t.Fatalf("readAny timestamp ext: %v", err)
	}
	gotTime, ok := decodedExt.(time.Time)
	if !ok || !gotTime.Equal(ts) {
		t.Fatalf("readAny timestamp ext = %T(%v), want %v", decodedExt, decodedExt, ts)
	}

	rawJob := map[string]any{
		"id":                            "job-v7-1",
		"queue":                         "v7-q",
		"name":                          "charge",
		"data":                          map[string]any{"bin": []byte{1, 2, 3, 4}, "nested": []any{"x", int64(7), true, nil}},
		"priority":                      5,
		"createdAt":                     int64(1776000000000),
		"lifo":                          true,
		"runAt":                         int64(1776000001000),
		"startedAt":                     int64(1776000002000),
		"completedAt":                   nil,
		"attempts":                      2,
		"maxAttempts":                   7,
		"backoff":                       1000,
		"backoffConfig":                 map[string]any{"type": "custom-linear", "delay": 250, "jitter": 0.25},
		"ttl":                           int64(60000),
		"timeout":                       int64(15000),
		"uniqueKey":                     "uk-1",
		"cronName":                      "nightly",
		"customId":                      "cid-1",
		"dependsOn":                     []any{"dep-1"},
		"parentId":                      "parent-1",
		"childrenIds":                   []any{"child-1", "child-2"},
		"childrenCompleted":             1,
		"tags":                          []any{"gpu:h100", "region:eu"},
		"groupId":                       "tenant-42",
		"progress":                      42.5,
		"progressMessage":               "halfway",
		"stacktrace":                    []any{"err line 1", "err line 2"},
		"removeOnComplete":              map[string]any{"count": 10},
		"removeOnFail":                  false,
		"repeat":                        map[string]any{"every": 5000, "count": 1},
		"lastHeartbeat":                 int64(1776000003000),
		"stallTimeout":                  int64(30000),
		"stallCount":                    1,
		"stackTraceLimit":               12,
		"keepLogs":                      50,
		"sizeLimit":                     4096,
		"failParentOnFailure":           true,
		"removeDependencyOnFailure":     false,
		"continueParentOnFailure":       true,
		"ignoreDependencyOnFailure":     false,
		"deduplicationTtl":              int64(5000),
		"deduplicationExtend":           true,
		"deduplicationReplace":          false,
		"deduplicationKeepLastIfActive": true,
		"deduplicationNextJob":          map[string]any{"name": "next", "data": 1},
		"debounceId":                    "db-1",
		"debounceTtl":                   int64(2000),
		"weight":                        8,
		"durable":                       true,
		"manuallyParked":                false,
		"dynamicChildStartedAt":         int64(1776000002500),
		"processedBy":                   "worker-alpha",
		"checkpointResult":              map[string]any{"step": 2},
		"telemetry":                     map[string]any{"traceparent": "00-abc"},
		"timeline": []any{
			map[string]any{"state": "waiting", "timestamp": int64(1776000000000)},
			map[string]any{"state": "active", "timestamp": int64(1776000002000), "worker": "worker-alpha", "attempt": 2},
			map[string]any{"state": "delayed", "timestamp": int64(1776000002100), "error": "retry"},
		},
		"state":        "active",
		"returnvalue":  "partial",
		"failedReason": "retry",
		"customFuture": map[string]any{"extra": "preserved"},
	}

	body := mustEncodeTestFrame(t, map[string]any{
		"ok": true, "reqId": "go-1", "jobs": []any{rawJob}, "tokens": []any{"tok-1"},
	})
	rep := pullBatchReply{expectedQueue: "v7-q", expectedWorker: "worker-alpha"}
	if _, err := rep.decode(body, "go-1"); err != nil {
		t.Fatalf("pullBatchReply.decode: %v", err)
	}
	batch, err := rep.validate()
	if err != nil || len(batch) != 1 {
		t.Fatalf("validate: batch=%d err=%v", len(batch), err)
	}
	job := newWireJob(batch[0].wire, nil, batch[0].token)
	if job.Raw != nil {
		t.Fatal("wire-decoded Job must not eagerly allocate Job.Raw")
	}
	if job.ID() != "job-v7-1" || job.Name() != "charge" || job.State() != "active" ||
		job.AttemptsMade() != 2 || job.Weight() != 8 || job.ProcessedBy() != "worker-alpha" {
		t.Fatalf("typed Job accessors mismatch: id=%q name=%q state=%q att=%d w=%d by=%q",
			job.ID(), job.Name(), job.State(), job.AttemptsMade(), job.Weight(), job.ProcessedBy())
	}
	if !reflect.DeepEqual(job.Tags(), []string{"gpu:h100", "region:eu"}) ||
		!reflect.DeepEqual(job.ChildrenIDs(), []string{"child-1", "child-2"}) ||
		!reflect.DeepEqual(job.Stacktrace(), []string{"err line 1", "err line 2"}) {
		t.Fatalf("typed slices mismatch: tags=%v children=%v stack=%v", job.Tags(), job.ChildrenIDs(), job.Stacktrace())
	}
	// Defensive copy check on Tags().
	tagsCopy := job.Tags()
	tagsCopy[0] = "mutated"
	if job.Tags()[0] != "gpu:h100" {
		t.Fatal("Job.Tags() did not return a defensive copy")
	}
	if bt, ok := job.customBackoffType(); !ok || bt != "custom-linear" {
		t.Fatalf("customBackoffType() = (%q, %v)", bt, ok)
	}
	if job.stackTraceLimit() != 12 || job.maxAttemptsOrDefault(3) != 7 {
		t.Fatalf("failJob helpers mismatch: stl=%d maxAtt=%d", job.stackTraceLimit(), job.maxAttemptsOrDefault(3))
	}

	// Mutating raw frame buffer after decode must NOT corrupt decoded []byte or strings.
	for i := range body {
		body[i] = 0xff
	}
	gotBin, ok := asMap(job.Data())["bin"].([]byte)
	if !ok || !bytes.Equal(gotBin, []byte{1, 2, 3, 4}) {
		t.Fatalf("decoded []byte aliased frame buffer: got %v", gotBin)
	}

	// RawMap() lazily materializes and caches the raw map once without mutating Job.Raw.
	rm := job.RawMap()
	if rm == nil || job.Raw != nil || reflect.ValueOf(job.RawMap()).Pointer() != reflect.ValueOf(rm).Pointer() ||
		asMap(rm["customFuture"])["extra"] != "preserved" {
		t.Fatalf("RawMap() missing customFuture or internal cache: %#v", rm["customFuture"])
	}
	if _, hasCompletedAt := rm["completedAt"]; !hasCompletedAt || rm["completedAt"] != nil {
		t.Fatalf("RawMap() did not preserve explicit nil completedAt: %#v", rm["completedAt"])
	}
	if tl := asSlice(rm["timeline"]); len(tl) != 3 || asString(asMap(tl[2])["error"]) != "retry" {
		t.Fatalf("RawMap() timeline mismatch: %#v", rm["timeline"])
	}

	// Legacy name-in-data envelope via wireJob.
	legacyBody := mustEncodeTestFrame(t, map[string]any{
		"ok": true, "reqId": "go-2",
		"jobs":   []any{map[string]any{"id": "leg-1", "data": map[string]any{"name": "legacy-op", "v": 9}}},
		"tokens": []any{"tok-leg"},
	})
	var legRep pullBatchReply
	if _, err := legRep.decode(legacyBody, "go-2"); err != nil {
		t.Fatal(err)
	}
	legBatch, err := legRep.validate()
	if err != nil || len(legBatch) != 1 {
		t.Fatalf("legacy validate: %v", err)
	}
	legJob := newWireJob(legBatch[0].wire, nil, legBatch[0].token)
	if legJob.Name() != "legacy-op" || asInt(asMap(legJob.Data())["v"]) != 9 {
		t.Fatalf("legacy wireJob decode failed: name=%q data=%#v", legJob.Name(), legJob.Data())
	}
	if _, hasName := asMap(legJob.Data())["name"]; hasName {
		t.Fatalf("legacy envelope did not strip name: %#v", legJob.Data())
	}
}

func TestGetJobsLiveTypedZeroRawAndReadBufNoAliasing(t *testing.T) {
	q := testQueue(t, "typed-getjobs")
	if _, err := q.Add("item", map[string]any{"raw": []byte("payload-one")}, JobOptions{
		"weight": 4, "tags": []string{"tier:gold"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := q.Add("item2", map[string]any{"raw": []byte("payload-two")}, nil); err != nil {
		t.Fatal(err)
	}
	var jobs []*Job
	if !waitUntil(t, 5*time.Second, func() bool {
		var err error
		jobs, err = q.GetJobs("waiting", 0, 10)
		return err == nil && len(jobs) == 2
	}) {
		t.Fatalf("GetJobs did not observe 2 waiting jobs (got %d)", len(jobs))
	}
	if jobs[0].Raw != nil {
		t.Fatal("GetJobs must keep Job.Raw nil until RawMap() is requested")
	}
	firstBytes := asMap(jobs[0].Data())["raw"].([]byte)
	// Second read reuses Connection.readBuf; must NOT corrupt firstBytes!
	jobs2, err := q.GetJobs("waiting", 0, 10)
	if err != nil || len(jobs2) != 2 {
		t.Fatalf("second GetJobs = (%d, %v)", len(jobs2), err)
	}
	if string(firstBytes) != "payload-one" {
		t.Fatalf("reused readBuf corrupted first decoded []byte: got %q", string(firstBytes))
	}
	if jobs[0].State() != "waiting" || jobs[0].Weight() != 4 || !reflect.DeepEqual(jobs[0].Tags(), []string{"tier:gold"}) {
		t.Fatalf("GetJobs typed fields mismatch: state=%q weight=%d tags=%v", jobs[0].State(), jobs[0].Weight(), jobs[0].Tags())
	}
	if asString(jobs[0].RawMap()["state"]) != "waiting" {
		t.Fatalf("GetJobs RawMap state = %#v", jobs[0].RawMap()["state"])
	}
}

func TestTypedPathValidateMsgpackDoSAndReqIDDesync(t *testing.T) {
	runTypedPipe := func(t *testing.T, frames ...[]byte) (error, bool, time.Duration) {
		t.Helper()
		clientConn, serverConn := net.Pipe()
		defer clientConn.Close()
		defer serverConn.Close()
		go func() {
			if err := readAndDiscardFrame(serverConn); err != nil {
				return
			}
			for _, f := range frames {
				writeRawMsgpackFrame(t, serverConn, f)
			}
			_, _ = io.Copy(io.Discard, serverConn)
		}()
		conn := &Connection{
			opts:         Options{CommandTimeout: 500 * time.Millisecond}.withDefaults(),
			conn:         clientConn,
			activeConn:   clientConn,
			hasConnected: true,
		}
		conn.connected.Store(true)
		conn.generation.Store(0)
		var rep pushReply
		started := time.Now()
		_, err := conn.callTypedWithGen(map[string]any{"cmd": "PUSH", "queue": "q", "name": "n", "data": nil}, 0, nil, rep.decode)
		return err, conn.IsConnected(), time.Since(started)
	}

	t.Run("skips event frames and correlates matching reqId", func(t *testing.T) {
		ev := mustEncodeTestFrame(t, map[string]any{"type": "event", "id": "ignored-event-id"})
		ok := mustEncodeTestFrame(t, map[string]any{"ok": true, "reqId": "go-1", "id": "real-id"})
		err, connected, _ := runTypedPipe(t, ev, ok)
		if err != nil || !connected {
			t.Fatalf("event skip on typed path failed: err=%v connected=%v", err, connected)
		}
	})

	t.Run("ok:false with ext-0 reqId returns CommandError immediately without closing", func(t *testing.T) {
		var buf bytes.Buffer
		buf.WriteByte(0x83)
		buf.Write([]byte{0xa2, 'o', 'k', 0xc2})
		msg := "Invalid command"
		buf.Write([]byte{0xa5, 'e', 'r', 'r', 'o', 'r', byte(0xa0 | len(msg))})
		buf.WriteString(msg)
		buf.Write([]byte{0xa5, 'r', 'e', 'q', 'I', 'd', 0xd4, 0x00, 0x00})
		err, connected, elapsed := runTypedPipe(t, buf.Bytes())
		var cmdErr *CommandError
		if !errors.As(err, &cmdErr) || cmdErr.Message != msg || !connected || elapsed > 250*time.Millisecond {
			t.Fatalf("got err=%T(%v) connected=%v elapsed=%v", err, err, connected, elapsed)
		}
	})

	for _, tc := range []struct {
		name string
		body []byte
	}{
		{"forged map32 OOM", []byte{0xdf, 0xff, 0xff, 0xff, 0xff}},
		{"reserved 0xc1", []byte{0xc1}},
		{"nil root 0xc0", []byte{0xc0}},
		{"array root", []byte{0x90}},
		{"trailing byte", append(mustEncodeTestFrame(t, map[string]any{"ok": true, "reqId": "go-1", "id": "1"}), 0x00)},
		{"ok:true missing reqId", mustEncodeTestFrame(t, map[string]any{"ok": true, "id": "1"})},
		{"ok:true nil reqId", mustEncodeTestFrame(t, map[string]any{"ok": true, "reqId": nil, "id": "1"})},
		{"mismatched reqId", mustEncodeTestFrame(t, map[string]any{"ok": true, "reqId": "go-999", "id": "1"})},
		{"non-string reqId", mustEncodeTestFrame(t, map[string]any{"ok": true, "reqId": 42, "id": "1"})},
	} {
		t.Run("rejects and closes/"+tc.name, func(t *testing.T) {
			err, connected, elapsed := runTypedPipe(t, tc.body)
			var connErr *ConnectionError
			if !errors.As(err, &connErr) || connected || elapsed > 250*time.Millisecond {
				t.Fatalf("%s: err=%T(%v) connected=%v elapsed=%v, want closed *ConnectionError", tc.name, err, err, connected, elapsed)
			}
		})
	}

	t.Run("typed path keeps incremental >64KiB read without upfront 64MiB alloc", func(t *testing.T) {
		var hdr [4]byte
		binary.BigEndian.PutUint32(hdr[:], MaxFrameSize)
		clientConn, serverConn := net.Pipe()
		defer clientConn.Close()
		defer serverConn.Close()
		go func() {
			defer serverConn.Close()
			if err := readAndDiscardFrame(serverConn); err == nil {
				_, _ = serverConn.Write(hdr[:])
			}
		}()
		conn := &Connection{
			opts:         Options{CommandTimeout: time.Second}.withDefaults(),
			conn:         clientConn,
			activeConn:   clientConn,
			hasConnected: true,
		}
		conn.connected.Store(true)
		conn.generation.Store(0)
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		var rep pushReply
		_, err := conn.callTypedWithGen(map[string]any{"cmd": "PUSH", "queue": "q", "name": "n", "data": nil}, 0, nil, rep.decode)
		runtime.ReadMemStats(&after)
		var connErr *ConnectionError
		if !errors.As(err, &connErr) {
			t.Fatalf("got %T(%v), want *ConnectionError", err, err)
		}
		if delta := after.TotalAlloc - before.TotalAlloc; delta > 2*1024*1024 {
			t.Fatalf("allocated %d bytes on truncated 64MiB header", delta)
		}
	})
}

func TestWireDecodeAllocationRegressions(t *testing.T) {
	// 1. normalizeIncoming: 0 allocs on nested map/slice without jsUndefined.
	nested := map[string]any{"a": []any{"x", int64(1), map[string]any{"b": true}}}
	if allocs := testing.AllocsPerRun(200, func() {
		if normalizeIncoming(nested) == nil {
			t.Fatal("nil")
		}
	}); allocs != 0 {
		t.Fatalf("normalizeIncoming allocated %.1f allocs/op, want 0", allocs)
	}

	// 2. jsSafe on []string: 0 allocs.
	strCmd := map[string]any{"cmd": "ACKB", "ids": []string{"j1", "j2"}, "tokens": []string{"t1", "t2"}}
	if allocs := testing.AllocsPerRun(200, func() {
		if _, err := jsSafe(strCmd); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("jsSafe([]string) allocated %.1f allocs/op, want 0", allocs)
	}

	// 3. Typed ACK and ACKB normal replies: 0 allocs/op!
	okFrame := mustEncodeTestFrame(t, map[string]any{"ok": true, "reqId": "go-42"})
	var termRep terminalOutcomeReply
	if allocs := testing.AllocsPerRun(200, func() {
		env, err := termRep.decode(okFrame, "go-42")
		if err != nil || !env.ok || !termRep.applied || termRep.err != nil {
			t.Fatalf("termRep decode failed: %+v %v", env, err)
		}
	}); allocs != 0 {
		t.Fatalf("terminalOutcomeReply.decode allocated %.1f allocs/op, want 0", allocs)
	}

	var ackbRep ackBatchReply
	batch := []pendingAck{{id: "a"}, {id: "b"}}
	if allocs := testing.AllocsPerRun(200, func() {
		env, err := ackbRep.decode(okFrame, "go-42")
		if err != nil || !env.ok {
			t.Fatalf("ackbRep decode failed: %v", err)
		}
		if ign, err := ackbRep.validate(batch); err != nil || ign != nil {
			t.Fatalf("ackbRep validate failed: %v %v", ign, err)
		}
	}); allocs != 0 {
		t.Fatalf("ackBatchReply.decode+validate allocated %.1f allocs/op, want 0", allocs)
	}

	// 4. Realistic 10-job server PULLB frame: typed decode allocates drastically less than untyped msgpack.Unmarshal!
	jobs := make([]any, 10)
	tokens := make([]any, 10)
	for i := range 10 {
		jobs[i] = map[string]any{
			"id": "job-00000001", "queue": "bench-q", "name": "work", "data": i,
			"priority": 0, "createdAt": int64(1776000000000), "lifo": false,
			"runAt": int64(1776000000000), "startedAt": int64(1776000000010), "completedAt": nil,
			"attempts": 0, "maxAttempts": 3, "backoff": 1000, "backoffConfig": nil,
			"ttl": nil, "timeout": nil, "uniqueKey": nil, "customId": nil,
			"dependsOn": []any{}, "parentId": nil, "childrenIds": []any{}, "childrenCompleted": 0,
			"tags": []any{}, "groupId": nil, "progress": 0, "progressMessage": nil,
			"stacktrace": nil, "removeOnComplete": false, "removeOnFail": false, "repeat": nil,
			"lastHeartbeat": int64(1776000000010), "stallTimeout": nil, "stallCount": 0,
			"stackTraceLimit": 10, "keepLogs": nil, "sizeLimit": nil,
			"failParentOnFailure": false, "removeDependencyOnFailure": false,
			"continueParentOnFailure": false, "ignoreDependencyOnFailure": false,
			"deduplicationTtl": nil, "deduplicationExtend": false, "deduplicationReplace": false,
			"debounceId": nil, "debounceTtl": nil, "durable": false,
			"processedBy": "worker-1",
			"timeline":    []any{map[string]any{"state": "waiting", "timestamp": int64(1776000000000)}},
		}
		tokens[i] = "tok-00000001"
	}
	pullFrame := mustEncodeTestFrame(t, map[string]any{
		"ok": true, "reqId": "go-99", "jobs": jobs, "tokens": tokens,
	})

	untypedAllocs := testing.AllocsPerRun(50, func() {
		var m map[string]any
		if err := msgpack.Unmarshal(pullFrame, &m); err != nil {
			t.Fatal(err)
		}
		_ = normalizeIncoming(m)
	})
	var pRep pullBatchReply
	pRep.expectedQueue = "bench-q"
	pRep.expectedWorker = "worker-1"
	typedAllocs := testing.AllocsPerRun(50, func() {
		if _, err := pRep.decode(pullFrame, "go-99"); err != nil {
			t.Fatal(err)
		}
		if _, err := pRep.validate(); err != nil {
			t.Fatal(err)
		}
	})
	t.Logf("10-job PULLB decode allocs/op: untyped=%.1f typed=%.1f (%.1fx reduction)",
		untypedAllocs, typedAllocs, untypedAllocs/typedAllocs)
	if typedAllocs*5 >= untypedAllocs {
		t.Fatalf("expected >=5x allocation reduction on 10-job PULLB: untyped=%.1f typed=%.1f", untypedAllocs, typedAllocs)
	}
}

type rawMPBytes []byte

type mpKV struct {
	key string
	val any
}

func marshalRawMPValue(t *testing.T, v any) []byte {
	t.Helper()
	if raw, ok := v.(rawMPBytes); ok {
		return raw
	}
	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)
	enc.UseCompactInts(true)
	if err := enc.Encode(v); err != nil {
		t.Fatalf("marshalRawMPValue(%#v): %v", v, err)
	}
	return buf.Bytes()
}

func encodeRawMPMap(t *testing.T, pairs ...mpKV) rawMPBytes {
	t.Helper()
	var buf bytes.Buffer
	n := len(pairs)
	switch {
	case n <= 15:
		buf.WriteByte(0x80 | byte(n))
	case n <= 0xffff:
		buf.WriteByte(0xde)
		buf.WriteByte(byte(n >> 8))
		buf.WriteByte(byte(n))
	default:
		t.Fatalf("encodeRawMPMap: too many pairs (%d)", n)
	}
	for _, kv := range pairs {
		buf.Write(marshalRawMPValue(t, kv.key))
		buf.Write(marshalRawMPValue(t, kv.val))
	}
	return rawMPBytes(buf.Bytes())
}

func encodeRawMPArray(t *testing.T, items ...any) rawMPBytes {
	t.Helper()
	var buf bytes.Buffer
	n := len(items)
	if n <= 15 {
		buf.WriteByte(0x90 | byte(n))
	} else {
		buf.WriteByte(0xdc)
		buf.WriteByte(byte(n >> 8))
		buf.WriteByte(byte(n))
	}
	for _, item := range items {
		buf.Write(marshalRawMPValue(t, item))
	}
	return rawMPBytes(buf.Bytes())
}

func decodeReferenceMap(t *testing.T, body []byte) map[string]any {
	t.Helper()
	if err := validateMsgpackFrame(body); err != nil {
		t.Fatalf("validateMsgpackFrame: %v", err)
	}
	var m map[string]any
	if err := msgpack.Unmarshal(body, &m); err != nil {
		t.Fatalf("msgpack.Unmarshal: %v", err)
	}
	return normalizeIncoming(m).(map[string]any)
}

func assertWireJobParity(t *testing.T, jobBytes []byte) (*Job, *Job) {
	t.Helper()
	refMap := decodeReferenceMap(t, jobBytes)
	refJob := newJob(refMap, nil, "")
	r := mpReader{buf: jobBytes}
	wj, ok, err := decodeWireJob(&r, "", "")
	if err != nil || !ok {
		t.Fatalf("decodeWireJob failed: ok=%v err=%v", ok, err)
	}
	if r.pos != len(jobBytes) {
		t.Fatalf("decodeWireJob cursor pos=%d, want %d", r.pos, len(jobBytes))
	}
	wireJobObj := newWireJob(wj, nil, "")
	if wireJobObj.ID() != refJob.ID() {
		t.Fatalf("ID mismatch: wire=%q ref=%q", wireJobObj.ID(), refJob.ID())
	}
	if wireJobObj.Name() != refJob.Name() {
		t.Fatalf("Name mismatch: wire=%q ref=%q", wireJobObj.Name(), refJob.Name())
	}
	if !reflect.DeepEqual(wireJobObj.Data(), refJob.Data()) {
		t.Fatalf("Data mismatch: wire=%#v ref=%#v", wireJobObj.Data(), refJob.Data())
	}
	if wireJobObj.State() != refJob.State() {
		t.Fatalf("State mismatch: wire=%q ref=%q", wireJobObj.State(), refJob.State())
	}
	if wireJobObj.AttemptsMade() != refJob.AttemptsMade() {
		t.Fatalf("AttemptsMade mismatch: wire=%d ref=%d", wireJobObj.AttemptsMade(), refJob.AttemptsMade())
	}
	if wireJobObj.Weight() != refJob.Weight() {
		t.Fatalf("Weight mismatch: wire=%d ref=%d", wireJobObj.Weight(), refJob.Weight())
	}
	if !reflect.DeepEqual(wireJobObj.Tags(), refJob.Tags()) {
		t.Fatalf("Tags mismatch: wire=%#v ref=%#v", wireJobObj.Tags(), refJob.Tags())
	}
	if !reflect.DeepEqual(wireJobObj.ChildrenIDs(), refJob.ChildrenIDs()) {
		t.Fatalf("ChildrenIDs mismatch: wire=%#v ref=%#v", wireJobObj.ChildrenIDs(), refJob.ChildrenIDs())
	}
	if !reflect.DeepEqual(wireJobObj.Stacktrace(), refJob.Stacktrace()) {
		t.Fatalf("Stacktrace mismatch: wire=%#v ref=%#v", wireJobObj.Stacktrace(), refJob.Stacktrace())
	}
	if wireJobObj.ProcessedBy() != refJob.ProcessedBy() {
		t.Fatalf("ProcessedBy mismatch: wire=%q ref=%q", wireJobObj.ProcessedBy(), refJob.ProcessedBy())
	}
	if wireJobObj.stackTraceLimit() != refJob.stackTraceLimit() {
		t.Fatalf("stackTraceLimit mismatch: wire=%d ref=%d", wireJobObj.stackTraceLimit(), refJob.stackTraceLimit())
	}
	if wireJobObj.maxAttemptsOrDefault(17) != refJob.maxAttemptsOrDefault(17) {
		t.Fatalf("maxAttemptsOrDefault mismatch: wire=%d ref=%d", wireJobObj.maxAttemptsOrDefault(17), refJob.maxAttemptsOrDefault(17))
	}
	wt, wok := wireJobObj.customBackoffType()
	rt, rok := refJob.customBackoffType()
	if wt != rt || wok != rok {
		t.Fatalf("customBackoffType mismatch: wire=(%q,%v) ref=(%q,%v)", wt, wok, rt, rok)
	}
	wireMap := wireJobObj.RawMap()
	if len(wireMap) != len(refMap) {
		t.Fatalf("RawMap len mismatch: wire=%#v ref=%#v", wireMap, refMap)
	}
	for k, rv := range refMap {
		wv, exists := wireMap[k]
		if !exists {
			t.Fatalf("RawMap missing key %q (ref=%#v)", k, rv)
		}
		if !rawValuesEquivalent(wv, rv) {
			t.Fatalf("RawMap[%q] mismatch: wire=%T(%#v) ref=%T(%#v)", k, wv, wv, rv, rv)
		}
	}
	return wireJobObj, refJob
}

func rawValuesEquivalent(a, b any) bool {
	if reflect.DeepEqual(a, b) {
		return true
	}
	ai, aok := asInt64Exact(a)
	bi, bok := asInt64Exact(b)
	if aok && bok {
		return ai == bi
	}
	am, aok := a.(map[string]any)
	bm, bok := b.(map[string]any)
	if aok && bok {
		if len(am) != len(bm) {
			return false
		}
		for k, av := range am {
			bv, ok := bm[k]
			if !ok || !rawValuesEquivalent(av, bv) {
				return false
			}
		}
		return true
	}
	as, aok := a.([]any)
	bs, bok := b.([]any)
	if aok && bok {
		if len(as) != len(bs) {
			return false
		}
		for i := range as {
			if !rawValuesEquivalent(as[i], bs[i]) {
				return false
			}
		}
		return true
	}
	return false
}

func asInt64Exact(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int8:
		return int64(n), true
	case int16:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	case uint8:
		return int64(n), true
	case uint16:
		return int64(n), true
	case uint32:
		return int64(n), true
	default:
		return 0, false
	}
}

func TestWireJobOutOfRangeWeightDoesNotCorruptCursor(t *testing.T) {
	cases := []struct {
		name   string
		weight any
	}{
		{"zero", 0},
		{"negative", -5},
		{"float-zero", float64(0)},
		{"float-negative", float64(-1)},
		{"above-max-safe-int", int64(maxSafeInt + 1)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			jobRaw := encodeRawMPMap(t,
				mpKV{"id", "w-job-1"},
				mpKV{"weight", tc.weight},
				mpKV{"state", "active"},
				mpKV{"name", "after-weight"},
			)
			body := encodeRawMPMap(t,
				mpKV{"ok", true},
				mpKV{"reqId", "go-1"},
				mpKV{"jobs", encodeRawMPArray(t, jobRaw)},
				mpKV{"tokens", encodeRawMPArray(t, "tok-1")},
			)
			var rep pullBatchReply
			if _, err := rep.decode(body, "go-1"); err != nil {
				t.Fatalf("pullBatchReply.decode failed: %v", err)
			}
			batch, err := rep.validate()
			if err != nil || len(batch) != 1 {
				t.Fatalf("validate failed: batch=%d err=%v", len(batch), err)
			}
			job := newWireJob(batch[0].wire, nil, batch[0].token)
			if job.Weight() != 1 || job.State() != "active" || job.Name() != "after-weight" {
				t.Fatalf("got weight=%d state=%q name=%q, want 1 / active / after-weight",
					job.Weight(), job.State(), job.Name())
			}
			assertWireJobParity(t, jobRaw)
		})
	}
}

func TestWireDecodeDuplicateMapKeyParity(t *testing.T) {
	t.Run("pullBatchReply duplicate jobs and tokens", func(t *testing.T) {
		validJob := encodeRawMPMap(t, mpKV{"id", "j1"}, mpKV{"name", "n1"})
		cases := []struct {
			name    string
			body    rawMPBytes
			wantLen int
			wantErr bool
		}{
			{
				name: "jobs bad then valid",
				body: encodeRawMPMap(t,
					mpKV{"ok", true}, mpKV{"reqId", "go-1"},
					mpKV{"jobs", "bad"},
					mpKV{"jobs", encodeRawMPArray(t, validJob)},
					mpKV{"tokens", encodeRawMPArray(t, "tok-1")},
				),
				wantLen: 1,
			},
			{
				name: "jobs valid then bad",
				body: encodeRawMPMap(t,
					mpKV{"ok", true}, mpKV{"reqId", "go-1"},
					mpKV{"jobs", encodeRawMPArray(t, validJob)},
					mpKV{"jobs", "bad"},
					mpKV{"tokens", encodeRawMPArray(t, "tok-1")},
				),
				wantErr: true,
			},
			{
				name: "jobs non-empty then empty",
				body: encodeRawMPMap(t,
					mpKV{"ok", true}, mpKV{"reqId", "go-1"},
					mpKV{"jobs", encodeRawMPArray(t, validJob)},
					mpKV{"jobs", encodeRawMPArray(t)},
					mpKV{"tokens", nil},
				),
				wantLen: 0,
			},
			{
				name: "tokens nil then valid",
				body: encodeRawMPMap(t,
					mpKV{"ok", true}, mpKV{"reqId", "go-1"},
					mpKV{"jobs", encodeRawMPArray(t, validJob)},
					mpKV{"tokens", nil},
					mpKV{"tokens", encodeRawMPArray(t, "tok-1")},
				),
				wantLen: 1,
			},
			{
				name: "tokens bad then valid",
				body: encodeRawMPMap(t,
					mpKV{"ok", true}, mpKV{"reqId", "go-1"},
					mpKV{"jobs", encodeRawMPArray(t, validJob)},
					mpKV{"tokens", "bad"},
					mpKV{"tokens", encodeRawMPArray(t, "tok-1")},
				),
				wantLen: 1,
			},
			{
				name: "tokens valid then nil",
				body: encodeRawMPMap(t,
					mpKV{"ok", true}, mpKV{"reqId", "go-1"},
					mpKV{"jobs", encodeRawMPArray(t, validJob)},
					mpKV{"tokens", encodeRawMPArray(t, "tok-1")},
					mpKV{"tokens", nil},
				),
				wantErr: true,
			},
			{
				name: "tokens valid then bad",
				body: encodeRawMPMap(t,
					mpKV{"ok", true}, mpKV{"reqId", "go-1"},
					mpKV{"jobs", encodeRawMPArray(t, validJob)},
					mpKV{"tokens", encodeRawMPArray(t, "tok-1")},
					mpKV{"tokens", "bad"},
				),
				wantErr: true,
			},
			{
				name: "tokens valid then empty",
				body: encodeRawMPMap(t,
					mpKV{"ok", true}, mpKV{"reqId", "go-1"},
					mpKV{"jobs", encodeRawMPArray(t, validJob)},
					mpKV{"tokens", encodeRawMPArray(t, "tok-1")},
					mpKV{"tokens", encodeRawMPArray(t)},
				),
				wantErr: true,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var rep pullBatchReply
				if _, err := rep.decode(tc.body, "go-1"); err != nil {
					t.Fatalf("decode: %v", err)
				}
				batch, err := rep.validate()
				if (err != nil) != tc.wantErr {
					t.Fatalf("validate err=%v, wantErr=%v (batch=%d)", err, tc.wantErr, len(batch))
				}
				if !tc.wantErr && len(batch) != tc.wantLen {
					t.Fatalf("batch len=%d, want %d", len(batch), tc.wantLen)
				}
			})
		}
	})

	t.Run("getJobsReply duplicate jobs", func(t *testing.T) {
		validJob := encodeRawMPMap(t, mpKV{"id", "j1"})
		bodyValidThenBad := encodeRawMPMap(t,
			mpKV{"ok", true}, mpKV{"reqId", "go-1"},
			mpKV{"jobs", encodeRawMPArray(t, validJob)},
			mpKV{"jobs", "not-array"},
		)
		var g getJobsReply
		if _, err := g.decode(bodyValidThenBad, "go-1"); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if len(g.jobs) != 0 {
			t.Fatalf("getJobsReply retained %d jobs after non-array duplicate", len(g.jobs))
		}
	})

	t.Run("pushBatchReply duplicate ids", func(t *testing.T) {
		bodyBadThenGood := encodeRawMPMap(t,
			mpKV{"ok", true}, mpKV{"reqId", "go-1"},
			mpKV{"ids", "bad"},
			mpKV{"ids", encodeRawMPArray(t, "a", "b")},
		)
		var rep pushBatchReply
		if _, err := rep.decode(bodyBadThenGood, "go-1"); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if !rep.hasIDs || rep.invalidIDs || rep.emptyID || !reflect.DeepEqual(rep.ids, []string{"a", "b"}) {
			t.Fatalf("bad-then-good mismatch: %+v", rep)
		}

		bodyEmptyThenGood := encodeRawMPMap(t,
			mpKV{"ok", true}, mpKV{"reqId", "go-1"},
			mpKV{"ids", encodeRawMPArray(t, "a", "")},
			mpKV{"ids", encodeRawMPArray(t, "a", "b")},
		)
		if _, err := rep.decode(bodyEmptyThenGood, "go-1"); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if !rep.hasIDs || rep.invalidIDs || rep.emptyID || !reflect.DeepEqual(rep.ids, []string{"a", "b"}) {
			t.Fatalf("empty-then-good mismatch: %+v", rep)
		}

		bodyGoodThenBad := encodeRawMPMap(t,
			mpKV{"ok", true}, mpKV{"reqId", "go-1"},
			mpKV{"ids", encodeRawMPArray(t, "a")},
			mpKV{"ids", "bad"},
		)
		if _, err := rep.decode(bodyGoodThenBad, "go-1"); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if rep.hasIDs || !rep.invalidIDs || len(rep.ids) != 0 {
			t.Fatalf("good-then-bad mismatch: %+v", rep)
		}
	})

	t.Run("terminalOutcomeReply duplicate data and inner fields", func(t *testing.T) {
		cases := []struct {
			name string
			body rawMPBytes
		}{
			{
				name: "data bad then nil",
				body: encodeRawMPMap(t, mpKV{"ok", true}, mpKV{"reqId", "go-1"}, mpKV{"data", "bad"}, mpKV{"data", nil}),
			},
			{
				name: "data valid then bad",
				body: encodeRawMPMap(t,
					mpKV{"ok", true}, mpKV{"reqId", "go-1"},
					mpKV{"data", encodeRawMPMap(t, mpKV{"applied", false}, mpKV{"reason", "already-finalized"})},
					mpKV{"data", "bad"},
				),
			},
			{
				name: "inner applied false then non-bool",
				body: encodeRawMPMap(t,
					mpKV{"ok", true}, mpKV{"reqId", "go-1"},
					mpKV{"data", encodeRawMPMap(t, mpKV{"applied", false}, mpKV{"applied", "bad"}, mpKV{"reason", "already-finalized"})},
				),
			},
			{
				name: "inner applied non-bool then false",
				body: encodeRawMPMap(t,
					mpKV{"ok", true}, mpKV{"reqId", "go-1"},
					mpKV{"data", encodeRawMPMap(t, mpKV{"applied", "bad"}, mpKV{"applied", false}, mpKV{"reason", "already-finalized"})},
				),
			},
			{
				name: "inner reason valid then non-string",
				body: encodeRawMPMap(t,
					mpKV{"ok", true}, mpKV{"reqId", "go-1"},
					mpKV{"data", encodeRawMPMap(t, mpKV{"applied", false}, mpKV{"reason", "already-finalized"}, mpKV{"reason", 123})},
				),
			},
			{
				name: "inner reason non-string then valid",
				body: encodeRawMPMap(t,
					mpKV{"ok", true}, mpKV{"reqId", "go-1"},
					mpKV{"data", encodeRawMPMap(t, mpKV{"applied", false}, mpKV{"reason", 123}, mpKV{"reason", "already-finalized"})},
				),
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				refApplied, refErr := terminalOutcomeApplied(decodeReferenceMap(t, tc.body))
				var rep terminalOutcomeReply
				if _, err := rep.decode(tc.body, "go-1"); err != nil {
					t.Fatalf("decode: %v", err)
				}
				if rep.applied != refApplied || (rep.err != nil) != (refErr != nil) {
					t.Fatalf("typed=(%v, %v), ref=(%v, %v)", rep.applied, rep.err, refApplied, refErr)
				}
			})
		}
	})

	t.Run("ackBatchReply duplicate data and inner fields", func(t *testing.T) {
		batch := []pendingAck{{id: "a"}, {id: "b"}}
		cases := []struct {
			name string
			body rawMPBytes
		}{
			{
				name: "data bad then nil",
				body: encodeRawMPMap(t, mpKV{"ok", true}, mpKV{"reqId", "go-1"}, mpKV{"data", "bad"}, mpKV{"data", nil}),
			},
			{
				name: "data bad then valid indices",
				body: encodeRawMPMap(t,
					mpKV{"ok", true}, mpKV{"reqId", "go-1"},
					mpKV{"data", "bad"},
					mpKV{"data", encodeRawMPMap(t, mpKV{"ignoredIndices", encodeRawMPArray(t, 0)})},
				),
			},
			{
				name: "data unknown key then valid indices",
				body: encodeRawMPMap(t,
					mpKV{"ok", true}, mpKV{"reqId", "go-1"},
					mpKV{"data", encodeRawMPMap(t, mpKV{"unknown", true})},
					mpKV{"data", encodeRawMPMap(t, mpKV{"ignoredIndices", encodeRawMPArray(t, 0)})},
				),
			},
			{
				name: "data valid indices then empty map",
				body: encodeRawMPMap(t,
					mpKV{"ok", true}, mpKV{"reqId", "go-1"},
					mpKV{"data", encodeRawMPMap(t, mpKV{"ignoredIndices", encodeRawMPArray(t, 0)})},
					mpKV{"data", encodeRawMPMap(t)},
				),
			},
			{
				name: "data valid indices then nil",
				body: encodeRawMPMap(t,
					mpKV{"ok", true}, mpKV{"reqId", "go-1"},
					mpKV{"data", encodeRawMPMap(t, mpKV{"ignoredIndices", encodeRawMPArray(t, 0)})},
					mpKV{"data", nil},
				),
			},
			{
				name: "data valid then unknown key",
				body: encodeRawMPMap(t,
					mpKV{"ok", true}, mpKV{"reqId", "go-1"},
					mpKV{"data", encodeRawMPMap(t, mpKV{"ignoredIndices", encodeRawMPArray(t, 0)})},
					mpKV{"data", encodeRawMPMap(t, mpKV{"unknown", 1})},
				),
			},
			{
				name: "inner ignoredIndices bad then valid",
				body: encodeRawMPMap(t,
					mpKV{"ok", true}, mpKV{"reqId", "go-1"},
					mpKV{"data", encodeRawMPMap(t,
						mpKV{"ignoredIndices", "bad"},
						mpKV{"ignoredIndices", encodeRawMPArray(t, 1)},
					)},
				),
			},
			{
				name: "inner ignoredIndices valid then nil with ignoredIds",
				body: encodeRawMPMap(t,
					mpKV{"ok", true}, mpKV{"reqId", "go-1"},
					mpKV{"data", encodeRawMPMap(t,
						mpKV{"ignoredIndices", encodeRawMPArray(t, 1)},
						mpKV{"ignoredIndices", nil},
						mpKV{"ignoredIds", encodeRawMPArray(t, "a")},
					)},
				),
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				refIgn, refErr := ackBatchIgnoredSet(decodeReferenceMap(t, tc.body), batch)
				var rep ackBatchReply
				if _, err := rep.decode(tc.body, "go-1"); err != nil {
					t.Fatalf("decode: %v", err)
				}
				gotIgn, gotErr := rep.validate(batch)
				if (gotErr != nil) != (refErr != nil) {
					t.Fatalf("err mismatch: typed=%v ref=%v", gotErr, refErr)
				}
				if refErr == nil {
					for i, want := range refIgn {
						gotVal := gotIgn != nil && gotIgn[i]
						if gotVal != want {
							t.Fatalf("ignored[%d]=%v, want %v", i, gotVal, want)
						}
					}
				}
			})
		}
	})

	t.Run("wireJob duplicate keys all transitions", func(t *testing.T) {
		cases := []struct {
			name  string
			pairs []mpKV
		}{
			{"id str then nil", []mpKV{{"id", "j1"}, {"id", nil}}},
			{"id str then int", []mpKV{{"id", "j1"}, {"id", 42}}},
			{"id int then str", []mpKV{{"id", 42}, {"id", "j1"}}},
			{"id nil then str", []mpKV{{"id", nil}, {"id", "j1"}}},
			{"name str then non-str with legacy data", []mpKV{
				{"id", "j1"}, {"data", encodeRawMPMap(t, mpKV{"name", "leg"}, mpKV{"v", 1})},
				{"name", "top"}, {"name", 99},
			}},
			{"name non-str then str", []mpKV{
				{"id", "j1"}, {"data", encodeRawMPMap(t, mpKV{"name", "leg"}, mpKV{"v", 1})},
				{"name", 99}, {"name", "top"},
			}},
			{"name str then nil", []mpKV{
				{"id", "j1"}, {"data", encodeRawMPMap(t, mpKV{"name", "leg"}, mpKV{"v", 1})},
				{"name", "top"}, {"name", nil},
			}},
			{"state str then nil", []mpKV{{"id", "j1"}, {"state", "active"}, {"state", nil}}},
			{"state str then int", []mpKV{{"id", "j1"}, {"state", "active"}, {"state", 7}}},
			{"state int then str", []mpKV{{"id", "j1"}, {"state", 7}, {"state", "failed"}}},
			{"attempts int then nil", []mpKV{{"id", "j1"}, {"attempts", 4}, {"attempts", nil}}},
			{"attempts int then str", []mpKV{{"id", "j1"}, {"attempts", 4}, {"attempts", "bad"}}},
			{"attempts str then int", []mpKV{{"id", "j1"}, {"attempts", "bad"}, {"attempts", 2}}},
			{"maxAttempts int then str", []mpKV{{"id", "j1"}, {"maxAttempts", 5}, {"maxAttempts", "bad"}}},
			{"maxAttempts int then nil", []mpKV{{"id", "j1"}, {"maxAttempts", 5}, {"maxAttempts", nil}}},
			{"maxAttempts str then int", []mpKV{{"id", "j1"}, {"maxAttempts", "bad"}, {"maxAttempts", 7}}},
			{"maxAttempts int then float", []mpKV{{"id", "j1"}, {"maxAttempts", 5}, {"maxAttempts", 3.7}}},
			{"weight valid then zero", []mpKV{{"id", "j1"}, {"weight", 8}, {"weight", 0}}},
			{"weight valid then nil", []mpKV{{"id", "j1"}, {"weight", 8}, {"weight", nil}}},
			{"weight zero then valid", []mpKV{{"id", "j1"}, {"weight", 0}, {"weight", 6}}},
			{"weight str then valid", []mpKV{{"id", "j1"}, {"weight", "heavy"}, {"weight", 6}}},
			{"tags mixed then clean strings", []mpKV{
				{"id", "j1"},
				{"tags", encodeRawMPArray(t, "a", 123)},
				{"tags", encodeRawMPArray(t, "b")},
			}},
			{"tags strings then nil", []mpKV{{"id", "j1"}, {"tags", encodeRawMPArray(t, "a")}, {"tags", nil}}},
			{"tags strings then non-array", []mpKV{{"id", "j1"}, {"tags", encodeRawMPArray(t, "a")}, {"tags", "bad"}}},
			{"tags non-array then strings", []mpKV{{"id", "j1"}, {"tags", "bad"}, {"tags", encodeRawMPArray(t, "c")}}},
			{"childrenIds array then nil", []mpKV{{"id", "j1"}, {"childrenIds", encodeRawMPArray(t, "c1")}, {"childrenIds", nil}}},
			{"childrenIds array then non-array", []mpKV{{"id", "j1"}, {"childrenIds", encodeRawMPArray(t, "c1")}, {"childrenIds", "bad"}}},
			{"childrenIds non-array then array", []mpKV{{"id", "j1"}, {"childrenIds", "bad"}, {"childrenIds", encodeRawMPArray(t, "c2")}}},
			{"stacktrace array then nil", []mpKV{{"id", "j1"}, {"stacktrace", encodeRawMPArray(t, "e1")}, {"stacktrace", nil}}},
			{"stacktrace array then non-array", []mpKV{{"id", "j1"}, {"stacktrace", encodeRawMPArray(t, "e1")}, {"stacktrace", "bad"}}},
			{"stacktrace non-array then array", []mpKV{{"id", "j1"}, {"stacktrace", "bad"}, {"stacktrace", encodeRawMPArray(t, "e2")}}},
			{"processedBy str then nil", []mpKV{{"id", "j1"}, {"processedBy", "w1"}, {"processedBy", nil}}},
			{"processedBy str then int", []mpKV{{"id", "j1"}, {"processedBy", "w1"}, {"processedBy", 5}}},
			{"processedBy int then str", []mpKV{{"id", "j1"}, {"processedBy", 5}, {"processedBy", "w2"}}},
			{"stackTraceLimit int then nil", []mpKV{{"id", "j1"}, {"stackTraceLimit", 12}, {"stackTraceLimit", nil}}},
			{"stackTraceLimit int then str", []mpKV{{"id", "j1"}, {"stackTraceLimit", 12}, {"stackTraceLimit", "bad"}}},
			{"stackTraceLimit str then int", []mpKV{{"id", "j1"}, {"stackTraceLimit", "bad"}, {"stackTraceLimit", 4}}},
			{"backoffConfig map then nil", []mpKV{{"id", "j1"}, {"backoffConfig", encodeRawMPMap(t, mpKV{"type", "custom"})}, {"backoffConfig", nil}}},
			{"backoffConfig nil then map", []mpKV{{"id", "j1"}, {"backoffConfig", nil}, {"backoffConfig", encodeRawMPMap(t, mpKV{"type", "custom"})}}},
			{"timeline valid then nil", []mpKV{
				{"id", "j1"},
				{"timeline", encodeRawMPArray(t, encodeRawMPMap(t, mpKV{"state", "waiting"}, mpKV{"timestamp", int64(1)}))},
				{"timeline", nil},
			}},
			{"timeline valid then non-array", []mpKV{
				{"id", "j1"},
				{"timeline", encodeRawMPArray(t, encodeRawMPMap(t, mpKV{"state", "waiting"}, mpKV{"timestamp", int64(1)}))},
				{"timeline", "bad"},
			}},
			{"timeline non-array then valid", []mpKV{
				{"id", "j1"},
				{"timeline", "bad"},
				{"timeline", encodeRawMPArray(t, encodeRawMPMap(t, mpKV{"state", "active"}, mpKV{"timestamp", int64(2)}))},
			}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				jobRaw := encodeRawMPMap(t, tc.pairs...)
				assertWireJobParity(t, jobRaw)
			})
		}
	})

	t.Run("pullBatchReply rejects job whose duplicate id becomes nil or non-string", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			pairs []mpKV
		}{
			{"str then nil", []mpKV{{"id", "j1"}, {"id", nil}}},
			{"str then int", []mpKV{{"id", "j1"}, {"id", 42}}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				body := encodeRawMPMap(t,
					mpKV{"ok", true}, mpKV{"reqId", "go-1"},
					mpKV{"jobs", encodeRawMPArray(t, encodeRawMPMap(t, tc.pairs...))},
					mpKV{"tokens", encodeRawMPArray(t, "tok-1")},
				)
				var rep pullBatchReply
				if _, err := rep.decode(body, "go-1"); err != nil {
					t.Fatalf("decode: %v", err)
				}
				if batch, err := rep.validate(); err == nil {
					t.Fatalf("expected validate error for %s, got %+v", tc.name, batch)
				}
			})
		}
	})
}

func TestWireJobRawMapConcurrentRaceFree(t *testing.T) {
	jobRaw := encodeRawMPMap(t,
		mpKV{"id", "race-job-1"},
		mpKV{"name", "compute"},
		mpKV{"data", map[string]any{"n": 42}},
		mpKV{"state", "active"},
		mpKV{"attempts", 3},
		mpKV{"weight", 5},
		mpKV{"tags", []any{"gpu:h100"}},
		mpKV{"processedBy", "worker-1"},
		mpKV{"childrenIds", []any{"c1"}},
		mpKV{"stacktrace", []any{"line1"}},
	)
	r := mpReader{buf: jobRaw}
	wj, ok, err := decodeWireJob(&r, "", "")
	if err != nil || !ok {
		t.Fatalf("decodeWireJob: ok=%v err=%v", ok, err)
	}
	job := newWireJob(wj, nil, "tok-1")

	const goroutines = 16
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for range goroutines {
		go func() {
			defer wg.Done()
			<-start
			rm := job.RawMap()
			if rm == nil || rm["id"] != "race-job-1" {
				t.Errorf("RawMap mismatch: %#v", rm)
			}
			if job.ID() != "race-job-1" || job.Name() != "compute" || job.State() != "active" ||
				job.Weight() != 5 || job.AttemptsMade() != 3 || job.ProcessedBy() != "worker-1" {
				t.Errorf("accessor mismatch")
			}
			_ = job.Data()
			_ = job.Tags()
			_ = job.ChildrenIDs()
			_ = job.Stacktrace()
		}()
	}
	close(start)
	wg.Wait()
}

func TestWireJobTimelineMissingFieldsAndDuplicateKeys(t *testing.T) {
	cases := []struct {
		name     string
		timeline rawMPBytes
	}{
		{
			name:     "missing state",
			timeline: encodeRawMPArray(t, encodeRawMPMap(t, mpKV{"timestamp", int64(1776000000000)})),
		},
		{
			name:     "missing timestamp",
			timeline: encodeRawMPArray(t, encodeRawMPMap(t, mpKV{"state", "waiting"})),
		},
		{
			name:     "duplicate state key",
			timeline: encodeRawMPArray(t, encodeRawMPMap(t, mpKV{"state", "waiting"}, mpKV{"state", "active"}, mpKV{"timestamp", int64(100)})),
		},
		{
			name:     "duplicate worker key",
			timeline: encodeRawMPArray(t, encodeRawMPMap(t, mpKV{"state", "active"}, mpKV{"timestamp", int64(100)}, mpKV{"worker", "w1"}, mpKV{"worker", "w2"})),
		},
		{
			name:     "duplicate worker str then nil",
			timeline: encodeRawMPArray(t, encodeRawMPMap(t, mpKV{"state", "active"}, mpKV{"timestamp", int64(100)}, mpKV{"worker", "w1"}, mpKV{"worker", nil})),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			jobRaw := encodeRawMPMap(t, mpKV{"id", "tl-1"}, mpKV{"timeline", tc.timeline})
			assertWireJobParity(t, jobRaw)
		})
	}
}

func TestWireJobMaxAttemptsParityWithAsIntDefault(t *testing.T) {
	cases := []struct {
		name string
		val  any
	}{
		{"float64-fractional", 3.7},
		{"float32-fractional", float32(4.9)},
		{"string", "5"},
		{"nil", nil},
		{"zero", 0},
		{"int", 7},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			jobRaw := encodeRawMPMap(t, mpKV{"id", "ma-1"}, mpKV{"maxAttempts", tc.val})
			assertWireJobParity(t, jobRaw)
		})
	}
}
