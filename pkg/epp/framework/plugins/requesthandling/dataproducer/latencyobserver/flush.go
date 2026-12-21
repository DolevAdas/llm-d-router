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
	"errors"
	"sort"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/log"

	logutil "github.com/llm-d/llm-d-router/pkg/common/observability/logging"
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	fwkplugin "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	attrlatency "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/datalayer/attribute/latency"
)

// Interval is the cadence at which the datalayer calls Dispatch.
func (p *Observer) Interval() time.Duration { return p.cfg.interval }

// AppendExtractor rejects extractors: this dispatcher publishes its own state
// rather than sourcing data for others. The caller adds the plugin names.
func (p *Observer) AppendExtractor(fwkplugin.Plugin) error {
	return errors.New("latency observer does not accept extractors")
}

// Dispatch recomputes and publishes one endpoint's snapshot; the datalayer's
// collector calls it once per Interval. An endpoint with no recent traffic is
// still visited, so its window ages out rather than freezing.
func (p *Observer) Dispatch(ctx context.Context, ep fwkdl.Endpoint) error {
	if ep == nil || ep.GetMetadata() == nil {
		return nil
	}
	id := ep.GetMetadata().ID.String()
	state, ok := p.lookup(id)
	if !ok {
		return nil
	}
	p.publish(ctx, id, state, time.Now())
	return nil
}

// publish recomputes one endpoint's snapshot and swaps it in. The log is the
// only view of the anchors in file-discovery mode, which serves no StateDumper.
func (p *Observer) publish(ctx context.Context, id string, state *endpointState, now time.Time) {
	snapshot := state.flush(now, p.cfg)
	state.published.Store(snapshot)
	tpotSnapshot := state.flushTpot(now, p.cfg)
	state.tpotPublished.Store(tpotSnapshot)

	if debugLogger := log.FromContext(ctx).V(logutil.DEBUG); debugLogger.Enabled() {
		debugLogger.Info("ttft-percentiles published",
			"endpoint", id,
			"floorSeconds", snapshot.Floor(),
			"longTermFloorSeconds", snapshot.FloorTTFT,
			"lowLoadSeconds", snapshot.LowLoadTTFT,
			"typicalLoadSeconds", snapshot.TypicalLoadTTFT,
			"inflightAtLowLoad", snapshot.InflightAtLowLoad,
			"inflightAtTypicalLoad", snapshot.InflightAtTypicalLoad,
			"recentRequestCount", snapshot.RecentRequestCount,
			"observations", snapshot.Observations,
			"calibrationThreshold", snapshot.CalibrationThreshold)
		debugLogger.Info("tpot-percentiles published",
			"endpoint", id,
			"floorSecondsPerToken", tpotSnapshot.Floor(),
			"longTermFloorSecondsPerToken", tpotSnapshot.FloorTPOT,
			"lowLoadSecondsPerToken", tpotSnapshot.LowLoadTPOT,
			"typicalLoadSecondsPerToken", tpotSnapshot.TypicalLoadTPOT,
			"inflightAtLowLoad", tpotSnapshot.InflightAtLowLoad,
			"inflightAtTypicalLoad", tpotSnapshot.InflightAtTypicalLoad,
			"recentObservationCount", tpotSnapshot.RecentObservationCount,
			"observations", tpotSnapshot.Observations,
			"calibrationThreshold", tpotSnapshot.CalibrationThreshold)
	}
}

// flush recomputes one endpoint's snapshot from two windows. The short one is
// capped and age-bounded, so its load anchors track current behaviour. The
// bucket history spans busy and quiet buckets, so a low percentile of it locks
// onto the quiet ones, the queue-free floor, rather than drifting up with load.
func (s *endpointState) flush(now time.Time, cfg resolvedConfig) *attrlatency.TTFTPercentiles {
	s.mu.Lock()
	defer s.mu.Unlock()

	short := s.tracker.window(now, cfg.maxObservationAge, cfg.maxRequests)
	snapshot := &attrlatency.TTFTPercentiles{
		RecentRequestCount:   len(short),
		Observations:         s.observations,
		CalibrationThreshold: cfg.minRequests,
	}
	if len(short) > 0 {
		snapshot.WindowFloorTTFT = percentileOf(short, 0.10)
		snapshot.LowLoadTTFT = percentileOf(short, cfg.lowPercentile)
		snapshot.TypicalLoadTTFT = percentileOf(short, cfg.typicalPercentile)
		snapshot.InflightAtLowLoad = bandInflight(short, cfg.lowPercentile)
		snapshot.InflightAtTypicalLoad = bandInflight(short, cfg.typicalPercentile)
	}

	s.rollBucket(now, cfg)
	snapshot.FloorTTFT = s.floor
	return snapshot
}

// rollBucket closes the current floor bucket if it has elapsed, folding its P10
// into the history and recomputing the floor. Caller must hold s.mu.
func (s *endpointState) rollBucket(now time.Time, cfg resolvedConfig) {
	if s.bucketStart.IsZero() {
		s.bucketStart = now
		return
	}
	if now.Sub(s.bucketStart) < cfg.bucketDuration {
		return
	}

	if bucket := s.tracker.window(now, cfg.bucketDuration, 0); len(bucket) > 0 {
		s.bucketP10s = append(s.bucketP10s, percentileOf(bucket, 0.10))
		// Sorted here because the percentile needs it anyway, which also puts
		// the slowest bucket at the end for dropMax.
		sort.Float64s(s.bucketP10s)
		if len(s.bucketP10s) > cfg.bucketHistorySize {
			s.bucketP10s = dropMax(s.bucketP10s)
		}
		s.floor = percentileFloat64(s.bucketP10s, 0.10)
	}
	s.bucketStart = now
}

// flushTpot recomputes one endpoint's TPOT snapshot from the token-gap window,
// mirroring flush: the same short window, anchors and floor machinery, over
// per-token-gap observations rather than per-request TTFTs.
func (s *endpointState) flushTpot(now time.Time, cfg resolvedConfig) *attrlatency.TPOTPercentiles {
	s.mu.Lock()
	defer s.mu.Unlock()

	short := s.tpotTracker.window(now, cfg.maxObservationAge, cfg.maxRequests)
	snapshot := &attrlatency.TPOTPercentiles{
		RecentObservationCount: len(short),
		Observations:           s.tpotObservations,
		CalibrationThreshold:   cfg.minRequests,
	}
	if len(short) > 0 {
		snapshot.WindowFloorTPOT = percentileOf(short, 0.10)
		snapshot.LowLoadTPOT = percentileOf(short, cfg.lowPercentile)
		snapshot.TypicalLoadTPOT = percentileOf(short, cfg.typicalPercentile)
		snapshot.InflightAtLowLoad = bandInflight(short, cfg.lowPercentile)
		snapshot.InflightAtTypicalLoad = bandInflight(short, cfg.typicalPercentile)
	}

	s.rollTpotBucket(now, cfg)
	snapshot.FloorTPOT = s.tpotFloor

	// Exact-denominator values stay out of the anchors above: the two windows
	// count different things, so only the mean is published from this one.
	if exact := s.tpotTokenTracker.window(now, cfg.maxObservationAge, cfg.maxRequests); len(exact) > 0 {
		var sum float64
		for _, o := range exact {
			sum += o.value
		}
		snapshot.TokenAverageTPOT = sum / float64(len(exact))
		snapshot.TokenAverageCount = len(exact)
	}
	return snapshot
}

// rollTpotBucket is rollBucket over the token-gap window. Caller must hold s.mu.
func (s *endpointState) rollTpotBucket(now time.Time, cfg resolvedConfig) {
	if s.tpotBucketStart.IsZero() {
		s.tpotBucketStart = now
		return
	}
	if now.Sub(s.tpotBucketStart) < cfg.bucketDuration {
		return
	}

	if bucket := s.tpotTracker.window(now, cfg.bucketDuration, 0); len(bucket) > 0 {
		s.tpotBucketP10s = append(s.tpotBucketP10s, percentileOf(bucket, 0.10))
		sort.Float64s(s.tpotBucketP10s)
		if len(s.tpotBucketP10s) > cfg.bucketHistorySize {
			s.tpotBucketP10s = dropMax(s.tpotBucketP10s)
		}
		s.tpotFloor = percentileFloat64(s.tpotBucketP10s, 0.10)
	}
	s.tpotBucketStart = now
}
