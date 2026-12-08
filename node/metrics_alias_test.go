// Copyright (C) 2019-2024, Ava Labs, Inc. All rights reserved.
// See the file LICENSE for licensing terms.

package node

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	dto "github.com/prometheus/client_model/go"
)

func TestBareAliasName(t *testing.T) {
	for name, want := range map[string]string{
		"vm_eth_chain_head_block":   "chain_head_block",
		"vm_eth_pipeline_block_num": "pipeline_block_num",
		"vm_eth_pipeline_node_info": "pipeline_node_info",
		"vm_eth_eth_protocols":      "",
		"chain_cache_len":           "",
		"vm_eth_chainless":          "",
	} {
		bare, ok := bareAliasName(name)
		if want == "" {
			require.False(t, ok, "name %q must not be aliased", name)
			continue
		}
		require.True(t, ok, "name %q must be aliased", name)
		require.Equal(t, want, bare)
	}
}

func TestPipelineMetricAliaser(t *testing.T) {
	require := require.New(t)
	source := prometheus.NewRegistry()

	headBlock := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{Name: "vm_eth_chain_head_block"},
		[]string{"chain"},
	)
	headBlock.WithLabelValues("3USa").Set(103542)
	source.MustRegister(headBlock)

	nodeInfo := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{Name: "vm_eth_pipeline_node_info"},
		[]string{"chain", "chain_id", "role"},
	)
	nodeInfo.WithLabelValues("3USa", "2786", "writer").Set(1)
	source.MustRegister(nodeInfo)

	retries := prometheus.NewCounterVec(
		prometheus.CounterOpts{Name: "vm_eth_pipeline_s3_upload_retry"},
		[]string{"chain"},
	)
	retries.WithLabelValues("3USa").Add(3)
	source.MustRegister(retries)

	blockPush := prometheus.NewSummaryVec(
		prometheus.SummaryOpts{
			Name:       "vm_eth_pipeline_block_push",
			Objectives: map[float64]float64{0.5: 0.05},
		},
		[]string{"chain"},
	)
	blockPush.WithLabelValues("3USa").Observe(2)
	blockPush.WithLabelValues("3USa").Observe(4)
	source.MustRegister(blockPush)

	other := prometheus.NewGauge(prometheus.GaugeOpts{Name: "vm_eth_eth_protocols"})
	other.Set(1)
	source.MustRegister(other)

	aliases := prometheus.NewRegistry()
	aliases.MustRegister(newPipelineMetricAliaser(source))
	families, err := (prometheus.Gatherers{source, aliases}).Gather()
	require.NoError(err)
	byName := make(map[string]*dto.MetricFamily, len(families))
	for _, family := range families {
		byName[family.GetName()] = family
	}

	// The originals remain available alongside their aliases.
	require.Contains(byName, "vm_eth_chain_head_block")
	require.Contains(byName, "vm_eth_pipeline_node_info")
	require.Contains(byName, "vm_eth_pipeline_s3_upload_retry")
	require.Contains(byName, "vm_eth_pipeline_block_push")

	head := byName["chain_head_block"]
	require.NotNil(head)
	require.Equal(float64(103542), head.GetMetric()[0].GetGauge().GetValue())
	require.Equal("3USa", head.GetMetric()[0].GetLabel()[0].GetValue())

	info := byName["pipeline_node_info"]
	require.NotNil(info)
	require.Equal(float64(1), info.GetMetric()[0].GetGauge().GetValue())
	labels := make(map[string]string)
	for _, label := range info.GetMetric()[0].GetLabel() {
		labels[label.GetName()] = label.GetValue()
	}
	require.Equal(map[string]string{"chain": "3USa", "chain_id": "2786", "role": "writer"}, labels)

	retry := byName["pipeline_s3_upload_retry"]
	require.NotNil(retry)
	require.Equal(float64(3), retry.GetMetric()[0].GetCounter().GetValue())

	push := byName["pipeline_block_push"]
	require.NotNil(push)
	summary := push.GetMetric()[0].GetSummary()
	require.Equal(uint64(2), summary.GetSampleCount())
	require.Equal(float64(6), summary.GetSampleSum())
	require.NotEmpty(summary.GetQuantile())
	require.NotContains(byName, "eth_protocols")
}
