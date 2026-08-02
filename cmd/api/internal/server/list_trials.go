package server

import (
	"encoding/json"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
)

// listTrialsQuery is what the SPA sends when it wants a paginated,
// filtered, sorted view of the trial store.  All fields are optional;
// missing values fall back to a sensible default.
type listTrialsQuery struct {
	state    string // filter by trial state (accepted/running/completed/failed)
	trigger  string // filter by trigger source = target_scheduler
	gate     string // filter by gate_state (draft/statistician_signed/ops_signed/approved)
	minScore *float64
	maxScore *float64
	sortKey  string // "started_at" | "updated_at" | "best_score" | "trial_id"
	sortDir  string // "asc" | "desc"
	limit    int    // 1..200, default 50
	offset   int    // >=0, default 0
}

// listTrialsResponse is the JSON envelope the SPA consumes.  The fields
// are deliberately tiny so the SPA can hold hundreds of rows without
// burning the JSON budget.
type listTrialsResponse struct {
	Total   int            `json:"total"`
	Limit   int            `json:"limit"`
	Offset  int            `json:"offset"`
	Filters map[string]any `json:"filters"`
	Trials  []*TrialRecord `json:"trials"`
}

// handleListTrials powers the TrialList page.  It accepts filter +
// sort + pagination query parameters, applies them in-memory against
// the trial store, and returns the paginated slice plus the total
// count for the active filter set.
//
// Filters (all optional):
//
//	state      exact match on trial.state
//	trigger    exact match on trial.target_scheduler (case-insensitive)
//	gate       exact match on trial.gate_state
//	min_score  numeric, includes best_score >= value
//	max_score  numeric, includes best_score <= value
//
// Sort:
//
//	sort = started_at | updated_at | best_score | trial_id   (default started_at)
//	dir  = asc | desc                                         (default desc)
//
// Pagination:
//
//	limit  1..200, default 50
//	offset >=0,    default 0
//
// The endpoint intentionally avoids auth — the API Key middleware
// (T23) will gate the SPA in production.  T22 swaps the in-memory
// store for SQLite (WAL) without changing this surface.
func (s *Server) handleListTrials(w http.ResponseWriter, r *http.Request) {
	q, err := parseListTrialsQuery(r.URL.Query())
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}

	records := s.store.snapshot()

	// Apply filters first so the sort + paginate step operates on the
	// minimum slice we have to expose.
	filtered := make([]*TrialRecord, 0, len(records))
	for _, rec := range records {
		if q.state != "" && rec.State != q.state {
			continue
		}
		if q.trigger != "" && !strings.EqualFold(rec.Target, q.trigger) {
			continue
		}
		if q.gate != "" && rec.GateState != q.gate {
			continue
		}
		if q.minScore != nil && (rec.BestScore == nil || *rec.BestScore < *q.minScore) {
			continue
		}
		if q.maxScore != nil && (rec.BestScore == nil || *rec.BestScore > *q.maxScore) {
			continue
		}
		filtered = append(filtered, rec)
	}

	sortListTrials(filtered, q.sortKey, q.sortDir)

	total := len(filtered)
	start := q.offset
	if start > total {
		start = total
	}
	end := start + q.limit
	if end > total {
		end = total
	}

	page := filtered[start:end]
	if page == nil {
		page = []*TrialRecord{}
	}

	writeJSON(w, http.StatusOK, listTrialsResponse{
		Total:   total,
		Limit:   q.limit,
		Offset:  q.offset,
		Filters: queryFilters(q),
		Trials:  page,
	})
}

func parseListTrialsQuery(values map[string][]string) (listTrialsQuery, error) {
	q := listTrialsQuery{
		sortKey: "started_at",
		sortDir: "desc",
		limit:   50,
		offset:  0,
	}
	if v := firstValue(values, "state"); v != "" {
		switch v {
		case TrialStateAccepted, TrialStateRunning, TrialStateCompleted, TrialStateFailed:
			q.state = v
		default:
			return q, &badQuery{msg: "state must be one of accepted|running|completed|failed"}
		}
	}
	if v := firstValue(values, "trigger"); v != "" {
		q.trigger = strings.TrimSpace(v)
	}
	if v := firstValue(values, "gate"); v != "" {
		q.gate = strings.TrimSpace(v)
	}
	if v := firstValue(values, "min_score"); v != "" {
		n, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return q, &badQuery{msg: "min_score must be numeric"}
		}
		q.minScore = &n
	}
	if v := firstValue(values, "max_score"); v != "" {
		n, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return q, &badQuery{msg: "max_score must be numeric"}
		}
		q.maxScore = &n
	}
	if q.minScore != nil && q.maxScore != nil && *q.minScore > *q.maxScore {
		return q, &badQuery{msg: "min_score must be <= max_score"}
	}
	if v := firstValue(values, "sort"); v != "" {
		switch v {
		case "started_at", "updated_at", "best_score", "trial_id":
			q.sortKey = v
		default:
			return q, &badQuery{msg: "sort must be one of started_at|updated_at|best_score|trial_id"}
		}
	}
	if v := firstValue(values, "dir"); v != "" {
		switch strings.ToLower(v) {
		case "asc":
			q.sortDir = "asc"
		case "desc":
			q.sortDir = "desc"
		default:
			return q, &badQuery{msg: "dir must be asc or desc"}
		}
	}
	q.limit = positiveInt(values, "limit", 50)
	if q.limit < 1 {
		q.limit = 50
	}
	if q.limit > 200 {
		q.limit = 200
	}
	if v := firstValue(values, "offset"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return q, &badQuery{msg: "offset must be a non-negative integer"}
		}
		q.offset = n
	}
	return q, nil
}

func firstValue(values map[string][]string, key string) string {
	raw, ok := values[key]
	if !ok || len(raw) == 0 {
		return ""
	}
	return strings.TrimSpace(raw[0])
}

func queryFilters(q listTrialsQuery) map[string]any {
	out := map[string]any{
		"sort": q.sortKey,
		"dir":  q.sortDir,
	}
	if q.state != "" {
		out["state"] = q.state
	}
	if q.trigger != "" {
		out["trigger"] = q.trigger
	}
	if q.gate != "" {
		out["gate"] = q.gate
	}
	if q.minScore != nil {
		out["min_score"] = *q.minScore
	}
	if q.maxScore != nil {
		out["max_score"] = *q.maxScore
	}
	return out
}

// sortListTrials is the in-place comparator.  It uses a stable sort so
// ties on best_score fall back to started_at order, which matches the
// dashboard mental model "newest activity first".
func sortListTrials(records []*TrialRecord, key, dir string) {
	asc := dir == "asc"
	less := func(i, j int) bool {
		a := records[i]
		b := records[j]
		var lessThan bool
		switch key {
		case "best_score":
			lessThan = scoreLess(a.BestScore, b.BestScore)
		case "updated_at":
			lessThan = a.UpdatedAt.Before(b.UpdatedAt)
		case "trial_id":
			lessThan = a.TrialID < b.TrialID
		default: // started_at
			lessThan = a.StartedAt.Before(b.StartedAt)
		}
		if asc {
			return lessThan
		}
		return !lessThan
	}
	sort.SliceStable(records, less)
}

// scoreLess normalises nil scores so trials without a best_score sink
// to the bottom regardless of sort direction.
func scoreLess(a, b *float64) bool {
	if a == nil && b == nil {
		return false
	}
	if a == nil {
		return false
	}
	if b == nil {
		return true
	}
	return *a < *b
}

// badQuery wraps validation errors so the handler can return a stable
// JSON envelope without leaking internal types.
type badQuery struct{ msg string }

func (b *badQuery) Error() string { return b.msg }

// silence unused-import lint when the file is the only consumer.
var _ = time.Second
var _ = json.RawMessage{}
