package bunqueue

import (
	"strings"
	"testing"

	"pgregory.net/rapid"
)

func TestFlowProducerRejectsOwnedTopologyBeforeIOProperty(t *testing.T) {
	proxy := startRealTCPProxy(t, shared.port, nil, nil)
	producer := NewFlowProducer(Options{Port: proxy.port})
	t.Cleanup(producer.Close)

	rapid.Check(t, func(rt *rapid.T) {
		option := rapid.SampledFrom([]string{
			"parentId", "dependsOn", "childrenIds",
		}).Draw(rt, "option")
		nullValue := rapid.Bool().Draw(rt, "null-value")
		chain := rapid.Bool().Draw(rt, "chain")
		var value any = []string{"user-link"}
		if nullValue {
			value = nil
		}
		var err error
		if chain {
			_, err = producer.AddChain([]ChainStep{{
				Name: "step", QueueName: "queue", Opts: JobOptions{option: value},
			}})
		} else {
			_, err = producer.Add(FlowJob{
				Name: "job", QueueName: "queue", Opts: JobOptions{option: value},
			})
		}
		if err == nil || !strings.Contains(err.Error(), "owned by FlowProducer") {
			rt.Fatalf("owned topology option %q was accepted: %v", option, err)
		}
		if n := len(proxy.Commands()); n != 0 {
			rt.Fatalf("invalid topology performed %d broker calls", n)
		}
	})
}

func TestFlowProducerRejectsInvalidQueueBeforeIO(t *testing.T) {
	proxy := startRealTCPProxy(t, shared.port, nil, nil)
	producer := NewFlowProducer(Options{Port: proxy.port})
	t.Cleanup(producer.Close)

	for _, queue := range []string{"", "has space", "has/slash", strings.Repeat("q", 257), "queüe"} {
		_, err := producer.Add(FlowJob{Name: "job", QueueName: queue})
		if err == nil || !strings.Contains(err.Error(), "queueName is invalid") {
			t.Fatalf("invalid queue %q was accepted: %v", queue, err)
		}
		if n := len(proxy.Commands()); n != 0 {
			t.Fatalf("invalid queue performed %d broker calls", n)
		}
	}
}

func TestFlowCommitRejectsSnapshotFromAnotherQueue(t *testing.T) {
	queueName := uniqueName("expected-queue")
	proxy := startRealTCPProxy(t, shared.port, nil, func(resp map[string]any) proxyAction {
		data, _ := resp["data"].(map[string]any)
		jobs, _ := data["jobs"].([]any)
		if len(jobs) > 0 {
			if first, ok := jobs[0].(map[string]any); ok {
				first["queue"] = "wrong-queue"
			}
		}
		return proxyAction{kind: proxyReply, reply: resp}
	})
	producer := NewFlowProducer(Options{Port: proxy.port})
	t.Cleanup(func() {
		producer.Close()
		q := NewQueue(queueName, Options{Port: shared.port})
		_ = q.Obliterate()
		q.Close()
	})

	_, err := producer.Add(FlowJob{Name: "job", QueueName: queueName})
	if err == nil || !strings.Contains(err.Error(), "do not match") {
		t.Fatalf("snapshot with wrong queue was accepted: %v", err)
	}
	if n := len(proxy.Commands()); n != 1 {
		t.Fatalf("commit used %d broker calls, want one", n)
	}
}
