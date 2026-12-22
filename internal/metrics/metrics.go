// Package metrics declares the Prometheus metrics of the service.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	Requests = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "wr_http_request_seconds", Help: "Request latency by route and status.",
		Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5},
	}, []string{"route", "code"})
	ReplicationLag = promauto.NewCounter(prometheus.CounterOpts{
		Name: "wr_replication_unacked_batches_total", Help: "Ticket batches returned before a replica had them."})
	SnapshotErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "wr_snapshot_errors_total", Help: "Failed event snapshot refreshes; clients see old data."})

	Leader = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "wr_controller_leader", Help: "1 while this process leads."})
	TickErrors = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "wr_controller_tick_errors_total", Help: "Failed controller ticks."}, []string{"event"})
	Recoveries = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "wr_queue_recoveries_total", Help: "Ranges installed after a Redis change."}, []string{"event"})
	Serving = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "wr_serving_number", Help: "Highest number called."}, []string{"event"})
	Waiting = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "wr_waiting", Help: "Numbers issued but not called, without gaps."}, []string{"event"})
	Headroom = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "wr_reserved_numbers_left", Help: "Numbers that can be issued without Postgres."}, []string{"event"})
	Slots = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "wr_slots", Help: "Slots by state."}, []string{"event", "state"})
)
