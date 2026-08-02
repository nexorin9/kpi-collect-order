package server

import (
	"bufio"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/go-chi/chi/v5"
)

// logEntry is what the SPA renders in TrialDetail's keep/discard log
// table.  Field names mirror the JSON Lines shape the worker writes
// to runs/<trial_id>/keep_discard.log so the page can plot the same
// data without any translation.
type logEntry struct {
	TrialID              string  `json:"trial_id"`
	Round                int     `json:"round"`
	CandidateID          string  `json:"candidate_id"`
	TargetNode           string  `json:"target_node"`
	Key                  string  `json:"key"`
	Value                any     `json:"value"`
	Punctuality          float64 `json:"punctuality"`
	ScanRatio            float64 `json:"scan_ratio"`
	UnreadyReads         int     `json:"unready_reads"`
	Score                float64 `json:"score"`
	Decision             string  `json:"decision"`
	Reason               string  `json:"reason"`
	FirstDivergenceEvent string  `json:"first_divergence_event"`
	Progress             float64 `json:"progress"`
	PlanHash             string  `json:"plan_hash,omitempty"`
}

type trialLogResponse struct {
	TrialID string     `json:"trial_id"`
	Path    string     `json:"path"`
	Count   int        `json:"count"`
	Entries []logEntry `json:"entries"`
}

// handleGetTrialLog returns the parsed keep_discard.log rows.  The
// file is read once, JSON-decoded line by line, and surfaced as a
// stable JSON array so the SPA can render the log table directly.
//
// Missing or empty logs return 200 with count=0 — operators expect
// "trial exists, no log yet" rather than a 404 for in-flight runs.
func (s *Server) handleGetTrialLog(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	if _, ok := s.store.get(id); !ok {
		writeError(w, http.StatusNotFound, "trial not found")
		return
	}
	path := filepath.Join(s.runsDirectory(), id, "keep_discard.log")
	entries, err := readKeepDiscardLog(path)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "cannot read keep_discard.log: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, trialLogResponse{
		TrialID: id,
		Path:    path,
		Count:   len(entries),
		Entries: entries,
	})
}

// readKeepDiscardLog is a defensive parser: it skips blank lines and
// surfaces a per-line error so a corrupted row does not take down the
// whole table.  When the file does not exist, the result is empty.
func readKeepDiscardLog(path string) ([]logEntry, error) {
	file, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return []logEntry{}, nil
		}
		return nil, err
	}
	defer file.Close()

	out := make([]logEntry, 0, 16)
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 1024*1024), 8*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var entry logEntry
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			// Skip the broken row but record the fact for the SPA
			// via a synthetic entry.  This keeps the operator's
			// view of the log meaningful even when one row got
			// truncated mid-write.
			out = append(out, logEntry{
				Decision: "discard",
				Reason:   "log row could not be parsed: " + err.Error(),
			})
			continue
		}
		out = append(out, entry)
	}
	if err := scanner.Err(); err != nil {
		return out, err
	}
	return out, nil
}
