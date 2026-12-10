package bunqueue

import "testing"

func TestTerminalOutcomeApplied(t *testing.T) {
	tests := []struct {
		name     string
		response map[string]any
		applied  bool
		wantErr  bool
	}{
		{name: "historical response", response: map[string]any{}, applied: true},
		{
			name: "already finalized",
			response: map[string]any{"data": map[string]any{
				"applied": false, "reason": "already-finalized",
			}},
		},
		{name: "malformed payload", response: map[string]any{"data": "invalid"}, wantErr: true},
		{
			name: "unknown reason",
			response: map[string]any{"data": map[string]any{
				"applied": false, "reason": "unknown",
			}},
			wantErr: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			applied, err := terminalOutcomeApplied(test.response)
			if (err != nil) != test.wantErr {
				t.Fatalf("error = %v, wantErr %v", err, test.wantErr)
			}
			if applied != test.applied {
				t.Fatalf("applied = %v, want %v", applied, test.applied)
			}
		})
	}
}

func TestAckBatchIgnoredSetValidation(t *testing.T) {
	uniqueBatch := []pendingAck{{id: "a"}, {id: "b"}}
	dupBatch := []pendingAck{{id: "same"}, {id: "same"}}

	valid := []struct {
		name  string
		batch []pendingAck
		resp  map[string]any
		want  []bool
	}{
		{name: "no data", batch: uniqueBatch, resp: map[string]any{"ok": true}, want: []bool{false, false}},
		{name: "nil data", batch: uniqueBatch, resp: map[string]any{"ok": true, "data": nil}, want: []bool{false, false}},
		{name: "empty map", batch: uniqueBatch, resp: map[string]any{"ok": true, "data": map[string]any{}}, want: []bool{false, false}},
		{
			name:  "positional with duplicate ids",
			batch: dupBatch,
			resp: map[string]any{"ok": true, "data": map[string]any{
				"ignoredIndices": []any{1},
				"ignoredIds":     []any{"same"},
			}},
			want: []bool{false, true},
		},
		{
			name:  "nil ignoredIndices alongside non-empty ignoredIds",
			batch: uniqueBatch,
			resp: map[string]any{"ok": true, "data": map[string]any{
				"ignoredIndices": nil,
				"ignoredIds":     []any{"a"},
			}},
			want: []bool{true, false},
		},
		{
			name:  "valid ignoredIndices alongside nil ignoredIds",
			batch: uniqueBatch,
			resp: map[string]any{"ok": true, "data": map[string]any{
				"ignoredIndices": []any{1},
				"ignoredIds":     nil,
			}},
			want: []bool{false, true},
		},
		{
			name:  "unique ignoredIds only",
			batch: uniqueBatch,
			resp: map[string]any{"ok": true, "data": map[string]any{
				"ignoredIds": []any{"b"},
			}},
			want: []bool{false, true},
		},
	}
	for _, tc := range valid {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			got, err := ackBatchIgnoredSet(tc.resp, tc.batch)
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("len = %d, want %d", len(got), len(tc.want))
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Fatalf("ignored[%d] = %v, want %v (full=%v)", i, got[i], tc.want[i], got)
				}
			}
		})
	}

	invalid := []struct {
		name  string
		batch []pendingAck
		resp  map[string]any
	}{
		{name: "non-map data", batch: uniqueBatch, resp: map[string]any{"data": "bad"}},
		{name: "unexpected key only", batch: uniqueBatch, resp: map[string]any{"data": map[string]any{"unexpected": true}}},
		{name: "single-ack shape on ACKB", batch: uniqueBatch, resp: map[string]any{"data": map[string]any{"applied": false, "reason": "already-finalized"}}},
		{name: "extra unknown key", batch: uniqueBatch, resp: map[string]any{"data": map[string]any{"ignoredIndices": []any{0}, "extra": 1}}},
		{name: "duplicate index", batch: uniqueBatch, resp: map[string]any{"data": map[string]any{"ignoredIndices": []any{0, 0}}}},
		{name: "out-of-bounds index", batch: uniqueBatch, resp: map[string]any{"data": map[string]any{"ignoredIndices": []any{2}}}},
		{name: "negative index", batch: uniqueBatch, resp: map[string]any{"data": map[string]any{"ignoredIndices": []any{-1}}}},
		{name: "mismatched id at index", batch: uniqueBatch, resp: map[string]any{"data": map[string]any{"ignoredIndices": []any{0}, "ignoredIds": []any{"b"}}}},
		{name: "mismatched ids length", batch: uniqueBatch, resp: map[string]any{"data": map[string]any{"ignoredIndices": []any{0}, "ignoredIds": []any{}}}},
		{name: "only nil ignoredIndices", batch: uniqueBatch, resp: map[string]any{"data": map[string]any{"ignoredIndices": nil}}},
		{name: "both keys nil", batch: uniqueBatch, resp: map[string]any{"data": map[string]any{"ignoredIndices": nil, "ignoredIds": nil}}},
		{name: "unknown id in ignoredIds", batch: uniqueBatch, resp: map[string]any{"data": map[string]any{"ignoredIds": []any{"ghost"}}}},
		{name: "duplicate entry in ignoredIds", batch: uniqueBatch, resp: map[string]any{"data": map[string]any{"ignoredIds": []any{"a", "a"}}}},
		{name: "ambiguous ignoredIds on duplicate batch", batch: dupBatch, resp: map[string]any{"data": map[string]any{"ignoredIds": []any{"same"}}}},
		{name: "ambiguous nil indices + ignoredIds on duplicate batch", batch: dupBatch, resp: map[string]any{"data": map[string]any{"ignoredIndices": nil, "ignoredIds": []any{"same"}}}},
	}
	for _, tc := range invalid {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			if got, err := ackBatchIgnoredSet(tc.resp, tc.batch); err == nil {
				t.Fatalf("expected error for %s, got ignored=%v", tc.name, got)
			}
		})
	}
}
