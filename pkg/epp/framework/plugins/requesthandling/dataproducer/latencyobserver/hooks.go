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
	"maps"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/log"

	logutil "github.com/llm-d/llm-d-router/pkg/common/observability/logging"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	fwkrh "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/requesthandling"
	fwksched "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/scheduling"
	attrconcurrency "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/concurrency"
	attrlatency "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/latency"
)

var (
	_ fwkrh.DataProducer          = &Observer{}
	_ fwkrh.PreRequest            = &Observer{}
	_ fwkrh.RequestAbandoned      = &Observer{}
	_ fwkrh.ResponseBodyProcessor = &Observer{}
)

// dispatchInfo links a dispatch to the response that answers it.
type dispatchInfo struct {
	endpointID   string
	inflight     int64
	dispatchedAt time.Time
}

// Clone implements [fwkplugin.StateData].
func (d *dispatchInfo) Clone() fwkplugin.StateData {
	if d == nil {
		return nil
	}
	cp := *d
	return &cp
}

// inflightAtDispatch is what each candidate was carrying when Produce ran, keyed
// by endpoint ID. It lives in PluginState, not on the endpoint: the data-parallel
// and disaggregated profile handlers rebuild endpoints with empty attribute maps.
type inflightAtDispatch map[string]int64

// Clone implements [fwkplugin.StateData].
func (m inflightAtDispatch) Clone() fwkplugin.StateData {
	cp := make(inflightAtDispatch, len(m))
	maps.Copy(cp, m)
	return cp
}

// Produces declares the percentile snapshots this producer publishes.
func (p *Observer) Produces() map[fwkplugin.DataKey]any {
	return map[fwkplugin.DataKey]any{
		p.percentilesDataKey:     attrlatency.TTFTPercentiles{},
		p.tpotPercentilesDataKey: attrlatency.TPOTPercentiles{},
	}
}

// Consumes declares the in-flight load as Required, so the DAG runs
// inflight-load-producer first and auto-creates it when the config omits it.
func (p *Observer) Consumes() fwkplugin.DataDependencies {
	return fwkplugin.DataDependencies{
		Required: map[fwkplugin.DataKey]any{p.inFlightLoadDataKey: attrconcurrency.InFlightLoad{}},
	}
}

// Produce pins every candidate's in-flight load, so PreRequest sees the load
// carried before this request landed. Reading it there instead would race:
// inflight-load-producer increments its counters in its own PreRequest, and hook
// order between plugins is undefined. Produce is DAG-ordered.
func (p *Observer) Produce(_ context.Context, request *fwksched.InferenceRequest, endpoints []fwksched.Endpoint) error {
	if request == nil || request.RequestID == "" || p.PluginState == nil {
		return nil
	}
	pinned := make(inflightAtDispatch, len(endpoints))
	for _, endpoint := range endpoints {
		if endpoint == nil || endpoint.GetMetadata() == nil {
			continue
		}
		pinned[endpoint.GetMetadata().ID.String()] = readInFlightRequests(endpoint, p.inFlightLoadDataKey)
	}
	p.PluginState.Write(request.RequestID, inflightStateKey, pinned)
	return nil
}

// RequestAbandoned releases the pin Produce wrote for a request that leaves
// before PreRequest, for example when an Admitter denies it or scheduling fails.
func (p *Observer) RequestAbandoned(_ context.Context, request *fwksched.InferenceRequest) {
	if request == nil || request.RequestID == "" || p.PluginState == nil {
		return
	}
	p.PluginState.Delete(request.RequestID)
}

// readInFlightRequests returns the endpoint's request count under key, or zero
// when the attribute is absent or malformed.
func readInFlightRequests(endpoint fwksched.Endpoint, key fwkplugin.DataKey) int64 {
	if raw, ok := endpoint.Get(key); ok {
		if load, ok := raw.(*attrconcurrency.InFlightLoad); ok && load != nil {
			return load.Requests
		}
	}
	return 0
}

// PreRequest records which endpoint won, what it was carrying, and when the
// request left, for ResponseBody to turn into a TTFT.
//
// Always returns nil: a returned error fails the request, and failing to record
// an observation is never a reason to reject one.
func (p *Observer) PreRequest(ctx context.Context, request *fwksched.InferenceRequest, result *fwksched.SchedulingResult) error {
	// TTFT belongs to whichever endpoint produced the first token: the primary target.
	var md *fwkdl.EndpointMetadata
	if endpoint := result.PrimaryEndpoint(); endpoint != nil {
		md = endpoint.GetMetadata()
	}
	if request == nil || request.RequestID == "" || md == nil {
		log.FromContext(ctx).V(logutil.DEBUG).Info("Skipping TTFT tracking: no request ID, no primary target, or no target metadata")
		return nil
	}
	endpointID := md.ID.String()
	p.PluginState.Write(request.RequestID, dispatchStateKey, &dispatchInfo{
		endpointID:   endpointID,
		inflight:     p.pinnedInflight(request.RequestID, endpointID),
		dispatchedAt: time.Now(),
	})
	return nil
}

// pinnedInflight returns what Produce recorded, or zero if it never ran.
func (p *Observer) pinnedInflight(requestID, endpointID string) int64 {
	pinned, err := fwkplugin.ReadPluginStateKey[inflightAtDispatch](p.PluginState, requestID, inflightStateKey)
	if err != nil {
		return 0
	}
	return pinned[endpointID]
}

// streamProgress tracks where a response stream stands, so each chunk after
// the first can be turned into a per-token-gap observation. It lives in
// PluginState beside the dispatch record and is rewritten on every chunk.
type streamProgress struct {
	endpointID  string
	inflight    int64
	lastEventAt time.Time
	lastEvents  int
}

// Clone implements [fwkplugin.StateData].
func (s *streamProgress) Clone() fwkplugin.StateData {
	if s == nil {
		return nil
	}
	cp := *s
	return &cp
}

// ResponseBody turns the first response chunk into a TTFT observation, the
// gaps between later chunks into per-token-gap observations, and releases the
// per-request state when the stream ends. The first chunk of a stream is not
// the final chunk, so this runs on the director's async response-body queue
// rather than in front of Envoy.
func (p *Observer) ResponseBody(ctx context.Context, request *fwksched.InferenceRequest,
	response *fwkrh.Response, _ *fwkdl.EndpointMetadata) {
	if request == nil || response == nil || request.RequestID == "" || p.PluginState == nil {
		return
	}
	if response.StartOfStream {
		// One timestamp for both measurements, so the TTFT and the token-gap
		// baseline cannot disagree about when the first chunk landed.
		if at, recorded := p.observeFirstChunk(ctx, request.RequestID, response.EndOfStream); recorded {
			p.startStreamProgress(request.RequestID, response.StreamedEvents, at)
		}
	}
	if !response.StartOfStream {
		p.observeTokenGap(ctx, request.RequestID, response.StreamedEvents)
	}
	if response.EndOfStream {
		p.observeTokenAverage(ctx, request.RequestID, response)
		p.PluginState.Delete(request.RequestID)
	}
}

// startStreamProgress seeds the per-stream record once the TTFT chunk is seen.
// A stream whose first chunk is also its last seeds nothing: it has no token
// gap to measure. at is the instant the first chunk was observed.
func (p *Observer) startStreamProgress(requestID string, events int, at time.Time) {
	dispatch, err := fwkplugin.ReadPluginStateKey[*dispatchInfo](p.PluginState, requestID, dispatchStateKey)
	if err != nil {
		return
	}
	p.PluginState.Write(requestID, streamProgressStateKey, &streamProgress{
		endpointID:  dispatch.endpointID,
		inflight:    dispatch.inflight,
		lastEventAt: at,
		lastEvents:  events,
	})
}

// observeTokenGap records the per-token gap covered by this chunk: the time
// since the previous chunk divided by how many stream events arrived in it.
// Events approximate tokens rather than counting them, so the gap is normalized
// the same way the normalized-time-per-output-token metric is; see README.md.
// Chunks that carry no new events advance nothing and record nothing, and the
// final chunk's gap is kept, since the tokens it carries were decoded at the
// endpoint's current rate.
func (p *Observer) observeTokenGap(ctx context.Context, requestID string, events int) {
	progress, err := fwkplugin.ReadPluginStateKey[*streamProgress](p.PluginState, requestID, streamProgressStateKey)
	if err != nil {
		// The stream's first chunk was never seen, so there is no baseline.
		return
	}
	now := time.Now()
	delta := events - progress.lastEvents
	if delta <= 0 {
		return
	}
	tpot := now.Sub(progress.lastEventAt).Seconds() / float64(delta)

	// The next chunk must read this chunk's baseline; Write replaces the record
	// rather than mutating the struct the map still holds.
	p.PluginState.Write(requestID, streamProgressStateKey, &streamProgress{
		endpointID:  progress.endpointID,
		inflight:    progress.inflight,
		lastEventAt: now,
		lastEvents:  events,
	})

	if tpot <= 0 {
		return
	}
	recorded := p.recordTpot(progress.endpointID, tpot, progress.inflight, now)
	if debugLogger := log.FromContext(ctx).V(logutil.DEBUG); debugLogger.Enabled() {
		if !recorded {
			debugLogger.Info("Dropped TPOT observation for a deleted endpoint", "requestID", requestID,
				"endpoint", progress.endpointID)
			return
		}
		debugLogger.Info("tpot-observation", "requestID", requestID, "endpoint", progress.endpointID,
			"tpotSeconds", tpot, "events", delta, "inflightAtDispatch", progress.inflight)
	}
}

// observeTokenAverage records one completed request's per-token latency under
// the exact denominator the response reported, so the snapshot carries a value
// comparable with the request TPOT metric alongside the per-event anchors.
//
// The formula matches that metric: the decode span is the completion time less
// the first token time, since the wait before the first token is TTFT and not
// decode. A response without a usage block has no exact count and is skipped;
// so is one whose reported count or timestamps cannot describe a decode span.
func (p *Observer) observeTokenAverage(ctx context.Context, requestID string, response *fwkrh.Response) {
	tokens := response.Usage.CompletionTokens
	if !response.Streaming || tokens <= 1 {
		return
	}
	first, complete := response.FirstTokenTimestamp, response.CompleteTimestamp
	if first.IsZero() || !complete.After(first) {
		return
	}
	dispatch, err := fwkplugin.ReadPluginStateKey[*dispatchInfo](p.PluginState, requestID, dispatchStateKey)
	if err != nil {
		return
	}

	tpot := complete.Sub(first).Seconds() / float64(tokens-1)
	if !p.recordTpotToken(dispatch.endpointID, tpot, dispatch.inflight, complete) {
		if debugLogger := log.FromContext(ctx).V(logutil.DEBUG); debugLogger.Enabled() {
			debugLogger.Info("Dropped exact TPOT observation for a deleted endpoint", "requestID", requestID,
				"endpoint", dispatch.endpointID)
		}
		return
	}

	if debugLogger := log.FromContext(ctx).V(logutil.DEBUG); debugLogger.Enabled() {
		debugLogger.Info("tpot-token-average", "requestID", requestID, "endpoint", dispatch.endpointID,
			"tpotSeconds", tpot, "outputTokens", tokens, "inflightAtDispatch", dispatch.inflight)
	}
}

// observeFirstChunk records the TTFT for the request's dispatch record and
// returns the instant it observed, plus whether the token-gap baseline should be
// seeded from it.
//
// A response whose first chunk is also its last is discarded: its latency is
// end-to-end, which includes decode and sits far above the real TTFT, so
// recording it would corrupt both the floor and the load anchors. Such a
// response also has no token gap to measure, so it seeds nothing.
func (p *Observer) observeFirstChunk(ctx context.Context, requestID string, endOfStream bool) (at time.Time, observed bool) {
	if endOfStream {
		return time.Time{}, false
	}
	dispatch, err := fwkplugin.ReadPluginStateKey[*dispatchInfo](p.PluginState, requestID, dispatchStateKey)
	if err != nil {
		// PreRequest was skipped, or the janitor already reaped the request.
		return time.Time{}, false
	}

	now := time.Now()
	ttft := now.Sub(dispatch.dispatchedAt).Seconds()
	recorded := p.record(dispatch.endpointID, ttft, dispatch.inflight, now)

	if debugLogger := log.FromContext(ctx).V(logutil.DEBUG); debugLogger.Enabled() {
		if !recorded {
			debugLogger.Info("Dropped TTFT observation for a deleted endpoint", "requestID", requestID,
				"endpoint", dispatch.endpointID)
			return now, false
		}
		debugLogger.Info("ttft-observation", "requestID", requestID, "endpoint", dispatch.endpointID,
			"ttftSeconds", ttft, "inflightAtDispatch", dispatch.inflight)
	}
	return now, recorded
}
