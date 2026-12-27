package app

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/devops-sprint/opsboard/internal/store"
)

func newTestHandler() http.Handler {
	st := store.NewMemoryStore("pod-test-a")
	srv := NewServer(Config{
		PodName:     "pod-test-a",
		Version:     "v1.2.3-test",
		Environment: "test",
	}, st)
	return srv.Handler()
}

func TestHealthzAndStatus(t *testing.T) {
	h := newTestHandler()

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("/healthz status = %d, want 200", rec.Code)
	}
	if got := rec.Header().Get("X-Served-By"); got != "pod-test-a" {
		t.Fatalf("X-Served-By = %q, want pod-test-a", got)
	}

	req2 := httptest.NewRequest(http.MethodGet, "/api/v1/status", nil)
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("/api/v1/status = %d, want 200", rec2.Code)
	}
	if !strings.Contains(rec2.Body.String(), `"db_up":true`) {
		t.Fatalf("expected db_up:true in body: %s", rec2.Body.String())
	}
}

func TestIndexEmbeddedHTML(t *testing.T) {
	h := newTestHandler()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET / status = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "Catatan Tugas") {
		t.Fatalf("expected Catatan Tugas HTML title in response")
	}
}

func TestItemsCRUDAndPrometheusMetrics(t *testing.T) {
	h := newTestHandler()

	// 1. Create a to-do item
	body := bytes.NewBufferString(`{"title":"Revisi laporan bab 4","severity":"warning"}`)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/items", body)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST /api/v1/items = %d (%s), want 201", rec.Code, rec.Body.String())
	}

	var created store.Item
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatalf("unmarshal created item: %v", err)
	}
	if created.Title != "Revisi laporan bab 4" || created.Severity != "warning" || created.Done {
		t.Fatalf("unexpected created item: %+v", created)
	}

	// 2. Mark item done via PATCH /api/v1/items/{id}
	idPath := "/api/v1/items/" + strconv.FormatInt(created.ID, 10)
	patchReq := httptest.NewRequest(http.MethodPatch, idPath, bytes.NewBufferString(`{"done":true}`))
	patchReq.Header.Set("Content-Type", "application/json")
	patchRec := httptest.NewRecorder()
	h.ServeHTTP(patchRec, patchReq)
	if patchRec.Code != http.StatusOK {
		t.Fatalf("PATCH %s = %d (%s), want 200", idPath, patchRec.Code, patchRec.Body.String())
	}
	var toggled store.Item
	if err := json.Unmarshal(patchRec.Body.Bytes(), &toggled); err != nil {
		t.Fatalf("unmarshal toggled item: %v", err)
	}
	if !toggled.Done {
		t.Fatalf("expected item.Done == true after PATCH, got %+v", toggled)
	}

	// 3. List items
	listReq := httptest.NewRequest(http.MethodGet, "/api/v1/items", nil)
	listRec := httptest.NewRecorder()
	h.ServeHTTP(listRec, listReq)
	if listRec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/items = %d, want 200", listRec.Code)
	}

	// 4. Delete created item
	delReq := httptest.NewRequest(http.MethodDelete, idPath, nil)
	delRec := httptest.NewRecorder()
	h.ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusNoContent {
		t.Fatalf("DELETE %s = %d, want 204", idPath, delRec.Code)
	}

	// 5. Trigger simulated 500 error for RED error metric check
	errReq := httptest.NewRequest(http.MethodGet, "/api/v1/simulate/error", nil)
	errRec := httptest.NewRecorder()
	h.ServeHTTP(errRec, errReq)
	if errRec.Code != http.StatusInternalServerError {
		t.Fatalf("simulate/error = %d, want 500", errRec.Code)
	}

	// 6. Scrape /metrics and verify valid cumulative histogram & RED counters
	mReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	mRec := httptest.NewRecorder()
	h.ServeHTTP(mRec, mReq)
	if mRec.Code != http.StatusOK {
		t.Fatalf("GET /metrics = %d, want 200", mRec.Code)
	}
	out := mRec.Body.String()
	for _, wantSub := range []string{
		`app_db_up 1`,
		`app_items_created_total 1`,
		`http_requests_total{method="POST",route="/api/v1/items",status="201"} 1`,
		`http_requests_total{method="PATCH",route="/api/v1/items/{id}",status="200"} 1`,
		`http_requests_total{method="DELETE",route="/api/v1/items/{id}",status="204"} 1`,
		`http_requests_total{method="GET",route="/api/v1/simulate/error",status="500"} 1`,
		`http_request_duration_seconds_bucket{route="/api/v1/items",le="+Inf"} 2`,
		`go_goroutines `,
	} {
		if !strings.Contains(out, wantSub) {
			t.Fatalf("/metrics missing expected metric %q\nFull output:\n%s", wantSub, out)
		}
	}
}
