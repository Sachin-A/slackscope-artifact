package main

import (
	"io/ioutil"
	"os"
	"path/filepath"
	"testing"
)

func testTempDir(t *testing.T) string {
	dir, err := ioutil.TempDir("", "trace-collector-test-")
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

func testSpan(id string) spanRecord {
	return spanRecord{
		RequestID: id, SpanID: "span-" + id, Service: "svc",
		NodeName: "node-a", PodName: "pod-a", PodUID: "uid-a",
	}
}

func TestCollectorBoundsMemoryAndPersistentStore(t *testing.T) {
	dir := testTempDir(t)
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "spans.ndjson")
	c := newCollector(path, 3, 1<<20)
	for _, id := range []string{"1", "2", "3", "4", "5"} {
		if err := c.append(testSpan(id)); err != nil {
			t.Fatal(err)
		}
	}
	got := c.list("")
	if len(got) != 3 || got[0].RequestID != "3" || got[2].RequestID != "5" {
		t.Fatalf("unexpected retained spans: %#v", got)
	}
	if c.stats().DroppedSpans != 2 {
		t.Fatalf("dropped=%d, want 2", c.stats().DroppedSpans)
	}

	reloaded := newCollector(path, 3, 1<<20)
	got = reloaded.list("")
	if len(got) != 3 || got[0].RequestID != "3" || got[2].RequestID != "5" {
		t.Fatalf("unexpected reloaded spans: %#v", got)
	}
}

func TestCollectorClearResetsRetention(t *testing.T) {
	dir := testTempDir(t)
	defer os.RemoveAll(dir)
	c := newCollector(filepath.Join(dir, "spans.ndjson"), 1, 1<<20)
	if err := c.append(testSpan("1")); err != nil {
		t.Fatal(err)
	}
	if err := c.append(testSpan("2")); err != nil {
		t.Fatal(err)
	}
	if err := c.clear(); err != nil {
		t.Fatal(err)
	}
	stats := c.stats()
	if stats.StoredSpans != 0 || stats.DroppedSpans != 0 || stats.StoreBytes != 0 {
		t.Fatalf("unexpected stats after clear: %#v", stats)
	}
}

func TestTrafficByEndpointCountsSpansAndUniqueRequests(t *testing.T) {
	c := newCollector("", 10, 0)
	for _, rec := range []spanRecord{
		{RequestID: "r1", SpanID: "s1", Service: "svc", NodeName: "n1", PodName: "p1", PodUID: "u1"},
		{RequestID: "r1", SpanID: "s2", Service: "svc", NodeName: "n1", PodName: "p1", PodUID: "u1"},
		{RequestID: "r2", SpanID: "s3", Service: "svc", NodeName: "n2", PodName: "p2", PodUID: "u2"},
	} {
		if err := c.append(rec); err != nil {
			t.Fatal(err)
		}
	}
	got := c.trafficByEndpoint()
	if len(got) != 2 {
		t.Fatalf("endpoints=%d, want 2: %#v", len(got), got)
	}
	if got[0].PodUID != "u1" || got[0].Spans != 2 || got[0].UniqueRequests != 1 {
		t.Fatalf("unexpected first endpoint: %#v", got[0])
	}
	if got[1].PodUID != "u2" || got[1].Spans != 1 || got[1].UniqueRequests != 1 {
		t.Fatalf("unexpected second endpoint: %#v", got[1])
	}
}

func TestServiceTimeEstimatorUsesBoundedRecentLocalElapsedSamples(t *testing.T) {
	c := newCollectorWithEstimator("", 20, 0, 3)
	for index, elapsed := range []float64{1, 2, 3, 10} {
		rec := testSpan(string(rune('a' + index)))
		rec.RequestType = "class-0"
		rec.StageKey = "svc@/work"
		rec.Path = "/work"
		rec.ElapsedMs = elapsed
		rec.SampledWorkMs = 999
		rec.StatusCode = 200
		if err := c.append(rec); err != nil {
			t.Fatal(err)
		}
	}
	snapshot := c.serviceTimeSnapshot()
	if snapshot.WindowSize != 3 || len(snapshot.Estimates) != 1 {
		t.Fatalf("unexpected snapshot: %#v", snapshot)
	}
	got := snapshot.Estimates[0]
	if got.WindowCount != 3 || got.TotalCount != 4 || got.MeanMs != 5 || got.P50Ms != 3 || got.P95Ms < 9.2 || got.P95Ms > 9.4 {
		t.Fatalf("unexpected estimate: %#v", got)
	}
}

func TestServiceTimeEstimatorIgnoresFailedSpansAndClears(t *testing.T) {
	c := newCollector("", 20, 0)
	for _, rec := range []spanRecord{
		{RequestID: "ok", SpanID: "s1", Service: "svc", Path: "/work", RequestType: "class-0", ElapsedMs: 4, StatusCode: 200},
		{RequestID: "failed", SpanID: "s2", Service: "svc", Path: "/work", RequestType: "class-0", ElapsedMs: 20, StatusCode: 500},
		{RequestID: "errored", SpanID: "s3", Service: "svc", Path: "/work", RequestType: "class-0", ElapsedMs: 20, Error: "boom"},
	} {
		if err := c.append(rec); err != nil {
			t.Fatal(err)
		}
	}
	snapshot := c.serviceTimeSnapshot()
	if len(snapshot.Estimates) != 1 || snapshot.Estimates[0].MeanMs != 4 {
		t.Fatalf("unexpected estimate: %#v", snapshot)
	}
	if err := c.clear(); err != nil {
		t.Fatal(err)
	}
	if got := c.serviceTimeSnapshot(); len(got.Estimates) != 0 {
		t.Fatalf("estimator was not cleared: %#v", got)
	}
}
