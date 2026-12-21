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

package latency

import (
	fwkdl "github.com/llm-d/llm-d-router/pkg/epp/framework/interface/datalayer"
	"github.com/llm-d/llm-d-router/pkg/epp/framework/interface/plugin"
	observerconstants "github.com/llm-d/llm-d-router/pkg/epp/framework/plugins/requesthandling/dataproducer/latencyobserver/constants"
)

// TPOTPercentilesDataKey carries the per-endpoint time-per-output-token summary
// the latency-observation-scorer-hub reads, published by the latency-observer-producer-hub.
var TPOTPercentilesDataKey = plugin.NewDataKey("TPOTPercentilesDataKey", observerconstants.LatencyObserverProducerType)

// TPOTPercentiles summarises an endpoint's recent time-per-output-token
// distribution. Values are seconds per stream event: the response body is not
// parsed here, so a token gap is measured in the events a chunk carried, which
// approximate tokens rather than counting them. See README.md.
//
// The current in-flight count is deliberately not a field: the scorer reads it
// live from the InFlightLoad attribute, so its prediction reflects the load
// right now rather than the load when this snapshot was computed.
type TPOTPercentiles struct {
	// Load-invariant service floor: a low percentile over a history of
	// per-bucket low percentiles. See Floor.
	FloorTPOT float64
	// Short-window P10, used as the floor before the bucket history fills.
	WindowFloorTPOT float64

	// TPOT at the low-load and typical-load percentiles, default P25 and P50.
	LowLoadTPOT     float64
	TypicalLoadTPOT float64
	// Average in-flight-at-dispatch in the bands around them. A band rather
	// than a single observation stabilises the estimate.
	InflightAtLowLoad     float64
	InflightAtTypicalLoad float64

	// Token-gap observations in the short window; gates whether the load
	// anchors are trusted. Named for observations rather than requests because
	// one streaming response contributes several.
	RecentObservationCount int
	// Cumulative count feeding the floor, so an endpoint that has already
	// calibrated does not read cold again after going briefly idle.
	Observations int64
	// Threshold copied from the producer's minRequests, so consumers need no
	// separate parameter to interpret RecentObservationCount and Observations.
	CalibrationThreshold int

	// TokenAverageTPOT is the mean over the same window of each completed
	// request's per-token latency, measured with the exact output-token count the
	// response reported: (complete - firstToken) / (outputTokens - 1).
	//
	// The fields above are per stream event and cover every streaming request;
	// this one is per token and only covers requests whose response carried a
	// usage block. Keeping the two apart matters: they answer different questions
	// and mixing them in one distribution would make both percentiles meaningless.
	// Compare this value with the request TPOT metric, which divides by the same
	// token count; the event-based value will differ from it by roughly the ratio
	// of stream events to tokens.
	TokenAverageTPOT float64
	// TokenAverageCount is how many completed requests fed TokenAverageTPOT.
	TokenAverageCount int
}

// Floor returns the service floor, or zero when the endpoint is cold.
//
// Fewer observations than CalibrationThreshold also reads as cold: a percentile
// over a handful of gaps is noise, and returning it would let a barely-observed
// endpoint compete on a value that happens to look good.
func (m *TPOTPercentiles) Floor() float64 {
	if m == nil || m.Observations < int64(m.CalibrationThreshold) {
		return 0
	}
	if m.FloorTPOT > 0 {
		return m.FloorTPOT
	}
	return m.WindowFloorTPOT
}

// Clone returns an independent copy.
func (m *TPOTPercentiles) Clone() fwkdl.Cloneable {
	if m == nil {
		return nil
	}
	cp := *m
	return &cp
}
