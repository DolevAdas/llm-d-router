/*
Copyright 2026 The llm-d Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package latencyobserver

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"

	fwkrequest "github.com/llm-d/llm-d-router/pkg/epp/framework/common/request"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrconcurrency "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/concurrency"
)

const testProfile = "default"

// newSchedEndpoint builds a scheduling endpoint named id, optionally carrying a
// live in-flight load attribute.
func newSchedEndpoint(id string, inflight *int64) fwksched.Endpoint {
	attr := fwkdl.NewAttributes()
	if inflight != nil {
		attr.Put(attrconcurrency.InFlightLoadDataKey, &attrconcurrency.InFlightLoad{Requests: *inflight})
	}
	meta := &fwkdl.EndpointMetadata{ID: types.NamespacedName{Name: id, Namespace: "default"}}
	return fwksched.NewEndpoint(meta, nil, attr)
}

func inflightPtr(v int64) *int64 { return &v }

func newRequest() *fwksched.InferenceRequest {
	return &fwksched.InferenceRequest{RequestID: "req-1"}
}

func resultFor(endpoint fwksched.Endpoint) *fwksched.SchedulingResult {
	return &fwksched.SchedulingResult{
		PrimaryProfileName: testProfile,
		ProfileResults: map[string]*fwksched.ProfileRunResult{
			testProfile: {TargetEndpoints: []fwksched.Endpoint{endpoint}},
		},
	}
}

func TestProduces(t *testing.T) {
	p := newObserver(t)

	produced := p.Produces()
	assert.Contains(t, produced, p.percentilesDataKey)
	assert.Contains(t, produced, p.tpotPercentilesDataKey, "the scorer's TPOT half reads this key")
}

func TestProduce(t *testing.T) {
	ctx := context.Background()

	t.Run("captures every candidate's live in-flight load", func(t *testing.T) {
		p := newObserver(t)
		endpoints := []fwksched.Endpoint{newSchedEndpoint("a", inflightPtr(7)), newSchedEndpoint("b", nil)}

		require.NoError(t, p.Produce(ctx, newRequest(), endpoints))

		assert.Equal(t, int64(7), p.pinnedInflight("req-1", "default/a"))
		assert.Zero(t, p.pinnedInflight("req-1", "default/b"), "a missing attribute reads as zero")
	})

	// The reading rides in PluginState, not on the endpoint, so it survives a
	// profile handler that rebuilds endpoints with empty attribute maps -- which
	// data-parallel and disaggregated both do.
	t.Run("the pin survives a rebuilt endpoint", func(t *testing.T) {
		p := newObserver(t)
		require.NoError(t, p.Produce(ctx, newRequest(), []fwksched.Endpoint{newSchedEndpoint("a", inflightPtr(5))}))

		rebuilt := newSchedEndpoint("a", nil) // same ID, no attributes
		require.NoError(t, p.PreRequest(ctx, newRequest(), resultFor(rebuilt)))

		dispatch, err := fwkplugin.ReadPluginStateKey[*dispatchInfo](p.PluginState, "req-1", dispatchStateKey)
		require.NoError(t, err)
		assert.Equal(t, int64(5), dispatch.inflight)
	})

	t.Run("tolerates nil endpoints and requests", func(t *testing.T) {
		p := newObserver(t)
		require.NoError(t, p.Produce(ctx, newRequest(), []fwksched.Endpoint{nil}))
		require.NoError(t, p.Produce(ctx, nil, []fwksched.Endpoint{newSchedEndpoint("a", inflightPtr(1))}))
	})
}

func TestPreRequest(t *testing.T) {
	ctx := context.Background()

	t.Run("records only the winning endpoint", func(t *testing.T) {
		p := newObserver(t)
		winner, loser := newSchedEndpoint("winner", inflightPtr(4)), newSchedEndpoint("loser", inflightPtr(11))

		require.NoError(t, p.Produce(ctx, newRequest(), []fwksched.Endpoint{winner, loser}))
		require.NoError(t, p.PreRequest(ctx, newRequest(), resultFor(winner)))

		dispatch, err := fwkplugin.ReadPluginStateKey[*dispatchInfo](p.PluginState, "req-1", dispatchStateKey)
		require.NoError(t, err)
		assert.Equal(t, "default/winner", dispatch.endpointID)
		assert.Equal(t, int64(4), dispatch.inflight)
		assert.False(t, dispatch.dispatchedAt.IsZero())
	})

	t.Run("writes nothing when there is no usable dispatch", func(t *testing.T) {
		tests := map[string]*fwksched.SchedulingResult{
			"nil result":                 nil,
			"primary picked no endpoint": {PrimaryProfileName: testProfile, ProfileResults: map[string]*fwksched.ProfileRunResult{testProfile: {}}},
		}
		for name, result := range tests {
			t.Run(name, func(t *testing.T) {
				p := newObserver(t)
				// Never an error: a rejected request is worse than a lost
				// observation, so PreRequest reports nothing upstream.
				require.NoError(t, p.PreRequest(ctx, newRequest(), result))

				_, err := fwkplugin.ReadPluginStateKey[*dispatchInfo](p.PluginState, "req-1", dispatchStateKey)
				assert.Error(t, err)
			})
		}
	})
}

// TestRequestAbandoned covers a request that passes Produce and then leaves
// HandleRequest before PreRequest (an Admitter denial, a scheduler error, or a
// prepareRequest failure). The director releases producer state through
// fwkrh.RequestAbandoned; without it, the pin waits for the staleness janitor.
func TestRequestAbandoned(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name    string
		produce bool
	}{
		{name: "releases the pin written by Produce", produce: true},
		{name: "is safe when Produce never ran", produce: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := newObserver(t)
			req := newRequest()
			if tt.produce {
				endpoints := []fwksched.Endpoint{newSchedEndpoint("a", inflightPtr(3)), newSchedEndpoint("b", inflightPtr(5))}
				require.NoError(t, p.Produce(ctx, req, endpoints))
			}

			// Same assertion the director's releaseProducerState makes.
			var plugin any = p
			abandoner, ok := plugin.(fwkrh.RequestAbandoned)
			require.True(t, ok, "Observer must implement fwkrh.RequestAbandoned to release its Produce state")
			abandoner.RequestAbandoned(ctx, req)
			abandoner.RequestAbandoned(ctx, req) // may be called more than once

			_, found := p.PluginState.LastAccessTime(req.RequestID)
			assert.False(t, found, "PluginState entry must be released, not left for the janitor")
		})
	}

	t.Run("tolerates a nil request", func(t *testing.T) {
		var plugin any = newObserver(t)
		abandoner, ok := plugin.(fwkrh.RequestAbandoned)
		require.True(t, ok)
		abandoner.RequestAbandoned(ctx, nil)
	})
}

func TestResponseBody(t *testing.T) {
	ctx := context.Background()

	// dispatch primes a request as if Produce and PreRequest had run, on an
	// endpoint the observer knows.
	dispatch := func(p *Observer, at time.Time) {
		p.stateFor(testEndpointID)
		p.PluginState.Write("req-1", dispatchStateKey, &dispatchInfo{
			endpointID: testEndpointID, inflight: 6, dispatchedAt: at,
		})
	}

	t.Run("the first chunk of a stream becomes a TTFT observation", func(t *testing.T) {
		p := newObserver(t)
		dispatch(p, time.Now().Add(-250*time.Millisecond))

		p.ResponseBody(ctx, newRequest(), &fwkrh.Response{StartOfStream: true}, nil)

		state := p.stateFor(testEndpointID)
		state.mu.Lock()
		defer state.mu.Unlock()
		assert.Equal(t, int64(1), state.observations)
		assert.Equal(t, int64(6), state.lastInflightAtDispatch)
		assert.InDelta(t, 0.25, state.lastTTFT, 0.15)
	})

	// StartOfStream and EndOfStream together: the whole body arrived at once, so
	// its latency is end-to-end, not a TTFT. Recording it would push both the
	// floor and the load anchors far above the truth.
	t.Run("a single-chunk response is discarded", func(t *testing.T) {
		p := newObserver(t)
		dispatch(p, time.Now().Add(-2*time.Second))

		p.ResponseBody(ctx, newRequest(), &fwkrh.Response{StartOfStream: true, EndOfStream: true}, nil)

		state := p.stateFor(testEndpointID)
		state.mu.Lock()
		defer state.mu.Unlock()
		assert.Zero(t, state.observations, "e2e latency must not be recorded as a TTFT")
	})

	// The endpoint is deleted while the request is in flight: its first chunk
	// must not bring the endpoint's state back.
	t.Run("a first chunk after the endpoint was deleted is dropped", func(t *testing.T) {
		p := newObserver(t)
		dispatch(p, time.Now().Add(-250*time.Millisecond))
		endpoint := newDataEndpoint()
		require.NoError(t, p.Extract(ctx, fwkdl.EndpointEvent{Type: fwkdl.EventDelete, Endpoint: endpoint}))

		p.ResponseBody(ctx, newRequest(), &fwkrh.Response{StartOfStream: true}, nil)
		require.NoError(t, p.Dispatch(ctx, endpoint))

		assert.Empty(t, p.snapshotDebugState().Endpoints, "the deleted endpoint must stay gone")
	})

	t.Run("middle chunks are ignored and end of stream releases the record", func(t *testing.T) {
		p := newObserver(t)
		dispatch(p, time.Now())

		p.ResponseBody(ctx, newRequest(), &fwkrh.Response{}, nil)
		assert.Zero(t, p.stateFor(testEndpointID).observations)

		p.ResponseBody(ctx, newRequest(), &fwkrh.Response{StartOfStream: true}, nil)
		p.ResponseBody(ctx, newRequest(), &fwkrh.Response{EndOfStream: true}, nil)

		_, err := fwkplugin.ReadPluginStateKey[*dispatchInfo](p.PluginState, "req-1", dispatchStateKey)
		assert.Error(t, err, "dispatch record must not outlive the request")
	})
}

// TestObserveTokenAverage covers the exact-denominator value recorded once per
// completed request from the usage block. It is deliberately separate from the
// per-event observations, so the tests check both the value and the exclusions.
func TestObserveTokenAverage(t *testing.T) {
	ctx := context.Background()

	first, complete := time.Now(), time.Now().Add(2*time.Second)
	completeResponse := func(streaming bool, tokens int) *fwkrh.Response {
		return &fwkrh.Response{
			EndOfStream:         true,
			Streaming:           streaming,
			Usage:               fwkrequest.Usage{CompletionTokens: tokens},
			FirstTokenTimestamp: first,
			CompleteTimestamp:   complete,
		}
	}

	t.Run("records the decode span per reported token", func(t *testing.T) {
		p := newObserver(t)
		p.stateFor(testEndpointID)
		p.PluginState.Write("req-1", dispatchStateKey, &dispatchInfo{
			endpointID: testEndpointID, inflight: 4, dispatchedAt: first,
		})

		// 2s of decode over 4 tokens is 3 gaps, so 2/3 s per token.
		p.ResponseBody(ctx, newRequest(), completeResponse(true, 4), nil)

		state := p.stateFor(testEndpointID)
		state.mu.Lock()
		defer state.mu.Unlock()
		exact := state.tpotTokenTracker.window(time.Now(), time.Hour, 0)
		require.Len(t, exact, 1)
		assert.InDelta(t, 2.0/3.0, exact[0].value, 1e-6)
		assert.Equal(t, int64(4), exact[0].inflight, "carries the load pinned at dispatch")
		assert.Zero(t, state.tpotObservations, "the exact value must not enter the per-event window")
	})

	t.Run("publishes the mean of the exact values", func(t *testing.T) {
		p := newObserverWithConfig(t, flushConfig())
		now := time.Now()
		p.stateFor(testEndpointID)
		p.recordTpotToken(testEndpointID, 0.10, 1, now)
		p.recordTpotToken(testEndpointID, 0.20, 1, now)

		flushAt(p, now.Add(time.Second))

		s := p.stateFor(testEndpointID).tpotPublished.Load()
		require.NotNil(t, s)
		assert.Equal(t, 2, s.TokenAverageCount)
		assert.InDelta(t, 0.15, s.TokenAverageTPOT, 1e-9)
	})

	tests := map[string]*fwkrh.Response{
		"no usage block":        completeResponse(true, 0),
		"a single output token": completeResponse(true, 1),
		"not streamed upstream": func() *fwkrh.Response { r := completeResponse(true, 5); r.Streaming = false; return r }(),
		"no first-token stamp": func() *fwkrh.Response {
			r := completeResponse(true, 5)
			r.FirstTokenTimestamp = time.Time{}
			return r
		}(),
		"completion not after first token": func() *fwkrh.Response {
			r := completeResponse(true, 5)
			r.CompleteTimestamp = first
			return r
		}(),
	}
	for name, response := range tests {
		t.Run("records nothing for "+name, func(t *testing.T) {
			p := newObserver(t)
			p.stateFor(testEndpointID)
			p.PluginState.Write("req-1", dispatchStateKey, &dispatchInfo{
				endpointID: testEndpointID, inflight: 4, dispatchedAt: first,
			})

			p.observeTokenAverage(ctx, "req-1", response)

			state := p.stateFor(testEndpointID)
			state.mu.Lock()
			defer state.mu.Unlock()
			assert.Zero(t, len(state.tpotTokenTracker.window(time.Now(), time.Hour, 0)))
		})
	}
}

// TestResponseBodyTPOT covers the per-token-gap observations the scorer's TPOT
// half reads. The gaps are timed between hook calls, so the tests seed the
// stream progress at a controlled instant, exactly as the TTFT tests seed the
// dispatch time.
func TestResponseBodyTPOT(t *testing.T) {
	ctx := context.Background()

	// seedProgress primes a request as if its first chunk had been seen at at,
	// carrying events stream events so far.
	seedProgress := func(p *Observer, at time.Time, events int) {
		p.stateFor(testEndpointID)
		p.PluginState.Write("req-1", streamProgressStateKey, &streamProgress{
			endpointID: testEndpointID, inflight: 6, lastEventAt: at, lastEvents: events,
		})
	}

	t.Run("a later chunk records the per-token gap", func(t *testing.T) {
		p := newObserver(t)
		seedProgress(p, time.Now().Add(-250*time.Millisecond), 1)

		p.ResponseBody(ctx, newRequest(), &fwkrh.Response{StreamedEvents: 2}, nil)

		state := p.stateFor(testEndpointID)
		state.mu.Lock()
		defer state.mu.Unlock()
		assert.Equal(t, int64(1), state.tpotObservations)
		assert.InDelta(t, 0.25, state.lastTPOT, 0.15)
	})

	t.Run("a chunk carrying several events normalizes the gap", func(t *testing.T) {
		p := newObserver(t)
		seedProgress(p, time.Now().Add(-400*time.Millisecond), 1)

		p.ResponseBody(ctx, newRequest(), &fwkrh.Response{StreamedEvents: 5}, nil)

		state := p.stateFor(testEndpointID)
		state.mu.Lock()
		defer state.mu.Unlock()
		assert.Equal(t, int64(1), state.tpotObservations)
		assert.InDelta(t, 0.1, state.lastTPOT, 0.05, "400ms over 4 new events is 100ms per token")
	})

	t.Run("a chunk with no new events records nothing and keeps the baseline", func(t *testing.T) {
		p := newObserver(t)
		at := time.Now().Add(-250 * time.Millisecond)
		seedProgress(p, at, 3)

		p.ResponseBody(ctx, newRequest(), &fwkrh.Response{StreamedEvents: 3}, nil)

		assert.Zero(t, p.stateFor(testEndpointID).tpotObservations)
		progress, err := fwkplugin.ReadPluginStateKey[*streamProgress](p.PluginState, "req-1", streamProgressStateKey)
		require.NoError(t, err)
		assert.Equal(t, at, progress.lastEventAt, "the baseline must be untouched")
	})

	t.Run("a stream whose first chunk was never seen records nothing", func(t *testing.T) {
		p := newObserver(t)
		p.stateFor(testEndpointID)

		p.ResponseBody(ctx, newRequest(), &fwkrh.Response{StreamedEvents: 2}, nil)

		assert.Zero(t, p.stateFor(testEndpointID).tpotObservations)
	})

	t.Run("the first chunk seeds the progress from the dispatch record", func(t *testing.T) {
		p := newObserver(t)
		p.stateFor(testEndpointID)
		p.PluginState.Write("req-1", dispatchStateKey, &dispatchInfo{
			endpointID: testEndpointID, inflight: 6, dispatchedAt: time.Now(),
		})

		p.ResponseBody(ctx, newRequest(), &fwkrh.Response{StartOfStream: true, StreamedEvents: 1}, nil)

		progress, err := fwkplugin.ReadPluginStateKey[*streamProgress](p.PluginState, "req-1", streamProgressStateKey)
		require.NoError(t, err)
		assert.Equal(t, testEndpointID, progress.endpointID)
		assert.Equal(t, int64(6), progress.inflight)
		assert.Equal(t, 1, progress.lastEvents)
		assert.Zero(t, p.stateFor(testEndpointID).tpotObservations, "the first chunk is the TTFT, not a token gap")
	})

	t.Run("end of stream releases the progress record", func(t *testing.T) {
		p := newObserver(t)
		seedProgress(p, time.Now(), 1)

		p.ResponseBody(ctx, newRequest(), &fwkrh.Response{EndOfStream: true, StreamedEvents: 2}, nil)

		_, err := fwkplugin.ReadPluginStateKey[*streamProgress](p.PluginState, "req-1", streamProgressStateKey)
		assert.Error(t, err, "progress record must not outlive the request")
	})

	// The last chunk's gap is a real decode interval, so it must be recorded even
	// though the same call then releases the state. Guards the order of those two.
	t.Run("the end-of-stream chunk's own gap is recorded", func(t *testing.T) {
		p := newObserver(t)
		seedProgress(p, time.Now().Add(-200*time.Millisecond), 4)

		p.ResponseBody(ctx, newRequest(), &fwkrh.Response{EndOfStream: true, StreamedEvents: 5}, nil)

		state := p.stateFor(testEndpointID)
		state.mu.Lock()
		defer state.mu.Unlock()
		assert.Equal(t, int64(1), state.tpotObservations)
		assert.InDelta(t, 0.2, state.lastTPOT, 0.1)
	})

	// A response delivered in one piece has no gap between chunks, and its first
	// chunk is also its last, so nothing is seeded and nothing is recorded.
	t.Run("a single-chunk response produces no token gap", func(t *testing.T) {
		p := newObserver(t)
		p.stateFor(testEndpointID)
		p.PluginState.Write("req-1", dispatchStateKey, &dispatchInfo{
			endpointID: testEndpointID, inflight: 6, dispatchedAt: time.Now(),
		})

		p.ResponseBody(ctx, newRequest(), &fwkrh.Response{StartOfStream: true, EndOfStream: true, StreamedEvents: 1}, nil)

		state := p.stateFor(testEndpointID)
		state.mu.Lock()
		defer state.mu.Unlock()
		assert.Zero(t, state.tpotObservations)
	})
}
