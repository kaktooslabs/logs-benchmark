package systems

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/VictoriaMetrics/logs-benchmark/internal/source/synthetic"
)

// drillo: ingest at the gate (addr, POST /v1/logs NDJSON), queries and row count at the API
// (DRILLO_API_ADDR, POST /api/v1/search). Tokens: DRILLO_INGEST_TOKEN, DRILLO_API_TOKEN.
// ponytail: raw CQL queries also make the API run count/histogram/facet side queries
// (docs/hub/api.md); that cost is part of Drillo's measured latency and must be disclosed.
type drillo struct {
	addr string // gate, e.g. http://drillo-gate:4318
}

func (s *drillo) api() string { return os.Getenv("DRILLO_API_ADDR") }

// WaitReady: the writer's addr is the gate (/health), the querier's addr is the API (/healthz).
// Both clients get the same `drillo` type, so probe whichever answers.
func (s *drillo) WaitReady() error {
	return waitHTTP(s.addr+"/healthz", func(r *http.Response, b []byte) error {
		if r.StatusCode == 404 || r.StatusCode == 401 { // gate: /healthz is unauthenticated-404/401, use /health
			return waitHTTP(s.addr+"/health", status2xx)
		}
		return status2xx(r, b)
	})
}

// PrepareBatch: one NDJSON event per line {ts(ms),level,service,host,msg,attrs{}}. The harness
// fields beyond those go into attrs so every engine stores the same information.
func (s *drillo) PrepareBatch(entries []LogEntry) (Batch, error) {
	buf := make([]byte, 0, len(entries)*1100)
	for _, e := range entries {
		r := e.Rec
		buf = append(buf, `{"ts":`...)
		buf = strconv.AppendInt(buf, e.Ts.UnixMilli(), 10)
		buf = append(buf, `,"level":`...)
		buf = synthetic.AppendJSONString(buf, r.Level)
		buf = append(buf, `,"service":`...)
		buf = synthetic.AppendJSONString(buf, r.App.Name)
		buf = append(buf, `,"host":`...)
		buf = synthetic.AppendJSONString(buf, r.Host.Name)
		buf = append(buf, `,"msg":`...)
		buf = synthetic.AppendJSONString(buf, r.Message)
		buf = append(buf, `,"attrs":{"src":"bench"`...) // const/line fields all start with ','
		buf = append(buf, r.Host.ConstJSON...)
		buf = append(buf, r.App.ConstJSON...)
		buf = synthetic.AppendLineFields(buf, r)
		buf = append(buf, "}}\n"...)
	}
	return Batch{Body: buf, Lines: len(entries)}, nil
}

func (s *drillo) Send(ctx context.Context, b Batch) (int, error) {
	ctx = withBearer(ctx, os.Getenv("DRILLO_INGEST_TOKEN"))
	_, _, retries, err := doReq(ctx, "POST", s.addr+"/v1/logs", "application/x-ndjson", b.Body)
	return retries, err
}

func (s *drillo) Queries(p QueryParams) []Query {
	return []Query{
		{Name: "recent_errors", Window: 5 * time.Minute, Do: s.cql(`level=error | limit 100`), Check: checkRows(0)},
		{Name: "errors_by_app", Window: time.Hour, Do: s.cql(`level=error | stats count() by service`), Check: checkRows(1)},
		{Name: "app_errors", Window: time.Hour, Do: s.cql(fmt.Sprintf(`service=%q level=error | stats count()`, p.App)), Check: checkRows(1)},
		{Name: "needle", Window: 24 * time.Hour, Do: s.cql(`"7f3c9a2e-bench-needle" | limit 10`), Check: checkRows(0)},
		{Name: "common_token", Window: time.Hour, Do: s.cql(`"program" | limit 100`), Check: checkRows(1)},
		{Name: "time_buckets", Window: time.Hour, Do: s.cql(`level!=zzz | timechart span=1m count()`), Check: checkRows(1)},
	}
}

func (s *drillo) cql(q string) func(ctx context.Context, start, end time.Time) ([]byte, error) {
	return func(ctx context.Context, start, end time.Time) ([]byte, error) {
		body, err := json.Marshal(map[string]string{
			"q":    q,
			"from": start.UTC().Format(time.RFC3339),
			"to":   end.UTC().Format(time.RFC3339),
		})
		if err != nil {
			return nil, err
		}
		return doQuery(withBearer(ctx, os.Getenv("DRILLO_API_TOKEN")), "POST", s.api()+"/api/v1/search", "application/json", body)
	}
}

// StoredRows: `level!=zzz | stats count()` (CQL has no bare match-all; this matches every event with a level) over storedRowsWindow (the engine stats endpoint has bytes, not rows).
func (s *drillo) StoredRows(ctx context.Context) (*int64, error) {
	end := time.Now()
	body, err := s.cql(`level!=zzz | stats count()`)(ctx, end.Add(-storedRowsWindow), end)
	if err != nil {
		return nil, err
	}
	var r struct {
		Rows []map[string]json.RawMessage `json:"rows"`
	}
	if err := json.Unmarshal(body, &r); err != nil {
		return nil, fmt.Errorf("parse count response: %w: %s", err, truncate(string(body), 200))
	}
	if len(r.Rows) == 0 {
		var z int64
		return &z, nil // no rows yet
	}
	raw, ok := r.Rows[0]["count"]
	if !ok {
		return nil, fmt.Errorf("count response missing count: %s", truncate(string(body), 200))
	}
	n, err := jsonInt(raw)
	if err != nil {
		return nil, err
	}
	return &n, nil
}

// checkRows: valid JSON {"rows":[...]} with at least min rows.
func checkRows(min int) func([]byte) error {
	return func(body []byte) error {
		var r struct {
			Rows []json.RawMessage `json:"rows"`
		}
		if err := json.Unmarshal(body, &r); err != nil {
			return fmt.Errorf("response is not valid JSON: %w", err)
		}
		if len(r.Rows) < min {
			return fmt.Errorf("response has %d rows; want at least %d", len(r.Rows), min)
		}
		return nil
	}
}
