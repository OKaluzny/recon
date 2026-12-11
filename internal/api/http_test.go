package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/OKaluzny/recon/internal/adapter/memory"
	"github.com/OKaluzny/recon/internal/domain"
	"github.com/OKaluzny/recon/internal/port"
)

func TestAPI(t *testing.T) {
	store := memory.NewStore()
	err := store.WithTx(context.Background(), func(ctx context.Context, tx port.Tx) error {
		return tx.SaveBreak(ctx, domain.Break{ID: "missing:chain:x", Kind: domain.BreakMissingCounterpart,
			EventIDs: []string{"chain:x"}, Asset: "USDT", Diff: domain.NewAmount(7), DetectedAt: time.Unix(1, 0).UTC()})
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(NewHandler(store, store, nil))
	defer srv.Close()

	get := func(path string, into any) int {
		t.Helper()
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if into != nil {
			if err := json.NewDecoder(resp.Body).Decode(into); err != nil {
				t.Fatal(err)
			}
		}
		return resp.StatusCode
	}

	if code := get("/healthz", nil); code != http.StatusOK {
		t.Errorf("healthz = %d", code)
	}
	var list struct {
		Breaks []domain.Break `json:"breaks"`
	}
	if code := get("/v1/breaks", &list); code != http.StatusOK || len(list.Breaks) != 1 || list.Breaks[0].Diff.String() != "7" {
		t.Errorf("breaks = %d %+v", code, list)
	}
	if code := get("/v1/breaks?status=resolved", &list); code != http.StatusOK || len(list.Breaks) != 0 {
		t.Errorf("resolved = %d %+v", code, list)
	}
	for _, bad := range []string{"/v1/breaks?status=x", "/v1/breaks?limit=0", "/v1/breaks?limit=5000"} {
		if code := get(bad, nil); code != http.StatusBadRequest {
			t.Errorf("%s = %d", bad, code)
		}
	}
	var st domain.Stats
	if code := get("/v1/stats", &st); code != http.StatusOK || st.OpenBreaks[domain.BreakMissingCounterpart] != 1 {
		t.Errorf("stats = %d %+v", code, st)
	}
	resp, err := http.Post(srv.URL+"/v1/breaks", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("POST = %d", resp.StatusCode)
	}
}

func TestBalancesAPI(t *testing.T) {
	store := memory.NewStore()
	srv := httptest.NewServer(NewHandler(store, store, nil))
	defer srv.Close()
	get := func(path string) (int, map[string][]map[string]any) {
		t.Helper()
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var body map[string][]map[string]any
		if resp.StatusCode == http.StatusOK {
			if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
		}
		return resp.StatusCode, body
	}

	// An empty list is [], not null.
	if code, body := get("/v1/balances"); code != http.StatusOK || body["snapshots"] == nil || len(body["snapshots"]) != 0 {
		t.Errorf("empty store: %d %v", code, body)
	}

	asOf := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	for _, asset := range []string{"USDT", "UAH"} {
		snap := domain.BalanceSnapshot{ID: domain.SnapshotID(asset, asOf), Asset: asset, AsOf: asOf,
			Holdings: domain.NewAmount(90), Liabilities: domain.NewAmount(100), Diff: domain.NewAmount(-10),
			Status: domain.SnapshotMismatch, CreatedAt: asOf}
		if _, err := store.SaveSnapshot(context.Background(), snap, nil); err != nil {
			t.Fatal(err)
		}
	}
	code, body := get("/v1/balances?asset=USDT")
	if code != http.StatusOK || len(body["snapshots"]) != 1 {
		t.Fatalf("asset filter: %d %v", code, body)
	}
	snap := body["snapshots"][0]
	// Amounts are strings, a shortfall keeps its sign, components are a list.
	if snap["id"] != "USDT:2026-12-08" || snap["diff"] != "-10" || snap["holdings"] != "90" || snap["status"] != "mismatch" {
		t.Errorf("snapshot = %v", snap)
	}
	if c, ok := snap["components"].([]any); !ok || len(c) != 0 {
		t.Errorf("components = %#v, want an empty list", snap["components"])
	}
	if code, body := get("/v1/balances?limit=1"); code != http.StatusOK || len(body["snapshots"]) != 1 {
		t.Errorf("limit: %d %v", code, body)
	}
	for _, bad := range []string{"0", "1001", "x"} {
		if code, _ := get("/v1/balances?limit=" + bad); code != http.StatusBadRequest {
			t.Errorf("limit=%s: status %d, want 400", bad, code)
		}
	}
}
