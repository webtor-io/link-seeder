package services

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestRootAnswers200(t *testing.T) {
	data := t.TempDir()
	s := NewLinkSeeder(testContext(t, data), testTouchMap(t, data))
	rec := serve(s, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != 200 || rec.Body.String() != "link-seeder\n" {
		t.Errorf("GET /: %d %q", rec.Code, rec.Body.String())
	}
	if rec := serve(s, httptest.NewRequest(http.MethodHead, "/", nil)); rec.Code != 200 {
		t.Errorf("HEAD /: %d", rec.Code)
	}
}

func TestRecoverMiddlewareCounts(t *testing.T) {
	quietLog(t)
	before := testutil.ToFloat64(promRecoveredPanics)
	h := RecoverMiddleware(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("boom") }))
	if rec := serve(h, httptest.NewRequest(http.MethodGet, "/", nil)); rec.Code != 500 {
		t.Errorf("status %d", rec.Code)
	}
	if got := testutil.ToFloat64(promRecoveredPanics); got != before+1 {
		t.Errorf("counter %v, want %v", got, before+1)
	}
}
