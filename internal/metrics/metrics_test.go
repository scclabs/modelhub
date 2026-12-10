/*
Copyright 2026 Taizeng Wu.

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

package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestPoolAndWebhookMetrics(t *testing.T) {
	PoolProjectedNamespaces.WithLabelValues("test-pool").Set(3)
	PoolFailedNamespaces.WithLabelValues("test-pool").Set(1)
	PoolReady.WithLabelValues("test-pool").Set(1)
	if got := testutil.ToFloat64(PoolProjectedNamespaces.WithLabelValues("test-pool")); got != 3 {
		t.Fatalf("PoolProjectedNamespaces=%v, want 3", got)
	}
	DeletePoolMetrics("test-pool")

	WebhookRequestsTotal.WithLabelValues("pod-mutator", "allowed", "ok").Inc()
	if got := testutil.ToFloat64(WebhookRequestsTotal.WithLabelValues("pod-mutator", "allowed", "ok")); got < 1 {
		t.Fatalf("WebhookRequestsTotal=%v, want >= 1", got)
	}
}
