// Package notify renders review artifacts for the hospital's existing
// enterprise-WeChat and OA approval channels.  Rendering is pure and offline;
// delivery is an optional, explicitly configured HTTP action.
package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// CandidateComparison is the compact row shown to a reviewer.  It intentionally
// carries the decision reason and first divergence, not only a score, so a
// human can reproduce why a candidate was discarded.
type CandidateComparison struct {
	CandidateKey         string  `json:"candidate_key"`
	Value                any     `json:"value,omitempty"`
	Score                float64 `json:"score"`
	Decision             string  `json:"decision"`
	Reason               string  `json:"reason,omitempty"`
	FirstDivergenceEvent string  `json:"first_divergence_event,omitempty"`
	ViolationCount       int     `json:"violation_count,omitempty"`
}

// EliminationStamp records a hard-constraint rejection.
type EliminationStamp struct {
	Kind                 string `json:"kind"`
	Reason               string `json:"reason"`
	FirstDivergenceEvent string `json:"first_divergence_event,omitempty"`
	ViolationCount       int    `json:"violation_count,omitempty"`
}

// SignatureStatus is deliberately transport-neutral; it can be populated from
// gate.Record without exposing an API key.
type SignatureStatus struct {
	Role     string    `json:"role"`
	Signer   string    `json:"signer,omitempty"`
	Signed   bool      `json:"signed"`
	SignedAt time.Time `json:"signed_at,omitempty"`
}

// DecisionSummary is derived from the immutable candidate and elimination
// records. It gives OA reviewers a compact keep/discard log summary without
// introducing another editable source of truth.
type DecisionSummary struct {
	CandidateCount  int
	KeepCount       int
	DiscardCount    int
	ViolationCount  int
	FirstDivergence string
}

// NotificationData is the common source for all three artifacts.
type NotificationData struct {
	TrialID         string                `json:"trial_id"`
	TargetScheduler string                `json:"target_scheduler"`
	Op              string                `json:"op"`
	PlanHash        string                `json:"plan_hash"`
	GateState       string                `json:"gate_state"`
	ImpactNodes     []string              `json:"impact_nodes,omitempty"`
	Candidates      []CandidateComparison `json:"candidates,omitempty"`
	Eliminations    []EliminationStamp    `json:"eliminations,omitempty"`
	Signatures      []SignatureStatus     `json:"signatures,omitempty"`
	PromoteURL      string                `json:"promote_url,omitempty"`
	GeneratedAt     time.Time             `json:"generated_at"`
}

// WebhookPayload is the enterprise-WeChat markdown-card wire shape.
type WebhookPayload struct {
	MsgType  string          `json:"msgtype"`
	Markdown WebhookMarkdown `json:"markdown"`
}

type WebhookMarkdown struct {
	Content string `json:"content"`
}

// Delivery describes an optional webhook attempt.  Mock deliveries are
// successful local artifacts but never claim that an external service saw the
// message.
type Delivery struct {
	Sent       bool   `json:"sent"`
	Mock       bool   `json:"mock"`
	Attempts   int    `json:"attempts"`
	StatusCode int    `json:"status_code,omitempty"`
	Payload    []byte `json:"payload"`
}

// RenderWeComCard builds a short markdown card and returns its structured JSON
// payload.  It performs no I/O and is safe to use in tests or dry-run mode.
func RenderWeComCard(data NotificationData) (WebhookPayload, error) {
	if err := validateData(data); err != nil {
		return WebhookPayload{}, err
	}
	return WebhookPayload{
		MsgType:  "markdown",
		Markdown: WebhookMarkdown{Content: buildWeComMarkdown(data)},
	}, nil
}

// RenderWeComJSON serialises RenderWeComCard for a webhook or an audit file.
func RenderWeComJSON(data NotificationData) ([]byte, error) {
	card, err := RenderWeComCard(data)
	if err != nil {
		return nil, err
	}
	return json.MarshalIndent(card, "", "  ")
}

// RenderOAHTML returns a print-friendly HTML attachment.  All user-supplied
// fields are escaped before interpolation; the attachment is not a template
// execution environment.
func RenderOAHTML(data NotificationData) (string, error) {
	if err := validateData(data); err != nil {
		return "", err
	}
	var b strings.Builder
	b.WriteString("<!doctype html><html lang=\"zh-CN\"><head><meta charset=\"utf-8\">")
	b.WriteString("<title>绩效月结到数试验会签材料</title>")
	b.WriteString("<style>@page{size:A4;margin:16mm}body{font-family:-apple-system,BlinkMacSystemFont,Arial,sans-serif;color:#222;line-height:1.45}table{border-collapse:collapse;width:100%;margin:12px 0;break-inside:avoid}th,td{border:1px solid #d9d9d9;padding:6px;text-align:left;vertical-align:top}th{background:#f5f5f5}.discard{color:#a8071a}.ok{color:#237804}.stamp{background:#fff2f0;border-left:4px solid #ff4d4f;padding:6px;margin:4px 0;break-inside:avoid}.summary{display:grid;grid-template-columns:repeat(4,1fr);gap:8px}.summary div{border:1px solid #d9d9d9;padding:8px}.no-print{display:block}@media print{body{font-size:11pt}.no-print{display:none}a{color:#222;text-decoration:none}h1,h2{break-after:avoid}}</style></head><body>")
	b.WriteString("<h1>绩效月结到数试验会签材料</h1>")
	b.WriteString("<dl>")
	writeHTMLDefinition(&b, "试验编号", data.TrialID)
	writeHTMLDefinition(&b, "目标调度器", data.TargetScheduler)
	writeHTMLDefinition(&b, "操作", data.Op)
	writeHTMLDefinition(&b, "计划哈希", data.PlanHash)
	writeHTMLDefinition(&b, "门禁状态", data.GateState)
	b.WriteString("</dl>")

	summary := summarizeDecisions(data)
	b.WriteString("<h2>keep/discard 日志摘要</h2><div class=\"summary\">")
	fmt.Fprintf(&b, "<div><strong>候选总数</strong><br>%d</div><div><strong>保留</strong><br>%d</div><div><strong>淘汰</strong><br>%d</div><div><strong>违规数</strong><br>%d</div>", summary.CandidateCount, summary.KeepCount, summary.DiscardCount, summary.ViolationCount)
	b.WriteString("</div>")
	if summary.FirstDivergence == "" {
		b.WriteString("<p>首个分叉：无。</p>")
	} else {
		fmt.Fprintf(&b, "<p>首个分叉：<code>%s</code></p>", escape(summary.FirstDivergence))
	}

	b.WriteString("<h2>候选对比</h2><table><thead><tr><th>候选</th><th>值</th><th>评分</th><th>决定</th><th>理由</th><th>首个分叉</th></tr></thead><tbody>")
	for _, candidate := range sortedCandidates(data.Candidates) {
		decisionClass := "ok"
		if strings.EqualFold(candidate.Decision, "discard") {
			decisionClass = "discard"
		}
		fmt.Fprintf(&b, "<tr><td>%s</td><td>%s</td><td>%.6f</td><td class=\"%s\">%s</td><td>%s</td><td>%s</td></tr>",
			escape(candidate.CandidateKey), escape(valueString(candidate.Value)), candidate.Score,
			decisionClass, escape(candidate.Decision), escape(candidate.Reason), escape(candidate.FirstDivergenceEvent))
	}
	b.WriteString("</tbody></table>")

	b.WriteString("<h2>硬约束淘汰印章</h2>")
	if len(data.Eliminations) == 0 {
		b.WriteString("<p>本轮没有硬约束淘汰。</p>")
	} else {
		for _, stamp := range data.Eliminations {
			fmt.Fprintf(&b, "<div class=\"stamp\"><strong>%s</strong>：%s；首个分叉：%s；违规数：%d</div>",
				escape(stamp.Kind), escape(stamp.Reason), escape(stamp.FirstDivergenceEvent), stamp.ViolationCount)
		}
	}

	b.WriteString("<h2>影响节点</h2><ul>")
	if len(data.ImpactNodes) == 0 {
		b.WriteString("<li>未提供影响节点（请人工复核 DAG）</li>")
	} else {
		for _, node := range data.ImpactNodes {
			fmt.Fprintf(&b, "<li>%s</li>", escape(node))
		}
	}
	b.WriteString("</ul><h2>双签状态</h2><table><thead><tr><th>角色</th><th>签署人</th><th>状态</th><th>时间</th></tr></thead><tbody>")
	for _, signature := range data.Signatures {
		status := "待签"
		if signature.Signed {
			status = "已签"
		}
		fmt.Fprintf(&b, "<tr><td>%s</td><td>%s</td><td>%s</td><td>%s</td></tr>",
			escape(signature.Role), escape(signature.Signer), status, escape(formatTime(signature.SignedAt)))
	}
	b.WriteString("</tbody></table>")
	if data.PromoteURL != "" {
		fmt.Fprintf(&b, "<p class=\"no-print\">会签入口：<a href=\"%s\">%s</a></p>", escape(data.PromoteURL), escape(data.PromoteURL))
	}
	b.WriteString("<footer><p>本材料由 dry-run 结果生成；正式执行前须核对计划哈希与双签状态。</p></footer></body></html>")
	return b.String(), nil
}

// RenderOAMarkdown returns a Markdown attachment suitable for OA or a ticket
// body.  It remains readable when copied into a plain-text work order.
func RenderOAMarkdown(data NotificationData) string {
	if err := validateData(data); err != nil {
		return "错误：" + err.Error()
	}
	var b strings.Builder
	b.WriteString("# 绩效月结到数试验会签材料\n\n")
	fmt.Fprintf(&b, "- 试验编号：`%s`\n- 目标调度器：`%s`\n- 操作：`%s`\n- 计划哈希：`%s`\n- 门禁状态：**%s**\n\n",
		md(data.TrialID), md(data.TargetScheduler), md(data.Op), md(data.PlanHash), md(data.GateState))
	summary := summarizeDecisions(data)
	b.WriteString("## keep/discard 日志摘要\n\n")
	fmt.Fprintf(&b, "- 候选总数：`%d`\n- 保留：`%d`\n- 淘汰：`%d`\n- 违规数：`%d`\n", summary.CandidateCount, summary.KeepCount, summary.DiscardCount, summary.ViolationCount)
	if summary.FirstDivergence == "" {
		b.WriteString("- 首个分叉：无\n\n")
	} else {
		fmt.Fprintf(&b, "- 首个分叉：`%s`\n\n", md(summary.FirstDivergence))
	}
	b.WriteString("## 候选对比\n\n|候选|值|评分|决定|理由|首个分叉|\n|---|---|---:|---|---|---|\n")
	for _, candidate := range sortedCandidates(data.Candidates) {
		fmt.Fprintf(&b, "|%s|%s|%.6f|%s|%s|%s|\n", md(candidate.CandidateKey), md(valueString(candidate.Value)), candidate.Score, md(candidate.Decision), md(candidate.Reason), md(candidate.FirstDivergenceEvent))
	}
	b.WriteString("\n## 硬约束淘汰印章\n\n")
	if len(data.Eliminations) == 0 {
		b.WriteString("- 本轮没有硬约束淘汰。\n")
	} else {
		for _, stamp := range data.Eliminations {
			fmt.Fprintf(&b, "- **%s**：%s；首个分叉 `%s`；违规数 `%d`\n", md(stamp.Kind), md(stamp.Reason), md(stamp.FirstDivergenceEvent), stamp.ViolationCount)
		}
	}
	b.WriteString("\n## 影响节点\n\n")
	if len(data.ImpactNodes) == 0 {
		b.WriteString("- 未提供影响节点（请人工复核 DAG）\n")
	} else {
		for _, node := range data.ImpactNodes {
			fmt.Fprintf(&b, "- `%s`\n", md(node))
		}
	}
	b.WriteString("\n## 双签状态\n\n|角色|签署人|状态|时间|\n|---|---|---|---|\n")
	for _, signature := range data.Signatures {
		status := "待签"
		if signature.Signed {
			status = "已签"
		}
		fmt.Fprintf(&b, "|%s|%s|%s|%s|\n", md(signature.Role), md(signature.Signer), status, md(formatTime(signature.SignedAt)))
	}
	if data.PromoteURL != "" {
		fmt.Fprintf(&b, "\n会签入口：%s\n", md(data.PromoteURL))
	}
	return b.String()
}

// WriteArtifacts writes all three representations atomically enough for a
// local audit directory.  It returns the paths in the same order as the
// formats: WeCom JSON, OA HTML, OA Markdown.
func WriteArtifacts(dir string, data NotificationData) ([3]string, error) {
	if strings.TrimSpace(dir) == "" {
		return [3]string{}, errors.New("notify: artifact directory is required")
	}
	wecom, err := RenderWeComJSON(data)
	if err != nil {
		return [3]string{}, err
	}
	htmlBody, err := RenderOAHTML(data)
	if err != nil {
		return [3]string{}, err
	}
	markdown := RenderOAMarkdown(data)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return [3]string{}, fmt.Errorf("notify: create artifact directory: %w", err)
	}
	paths := [3]string{
		filepath.Join(dir, "wecom_card.json"),
		filepath.Join(dir, "oa.html"),
		filepath.Join(dir, "oa.md"),
	}
	contents := [3][]byte{wecom, []byte(htmlBody), []byte(markdown)}
	for i, path := range paths {
		tmp, err := os.CreateTemp(dir, ".notify-*")
		if err != nil {
			return [3]string{}, fmt.Errorf("notify: create temporary artifact: %w", err)
		}
		tmpName := tmp.Name()
		if _, err := tmp.Write(contents[i]); err != nil {
			tmp.Close()
			os.Remove(tmpName)
			return [3]string{}, fmt.Errorf("notify: write artifact: %w", err)
		}
		if err := tmp.Close(); err != nil {
			os.Remove(tmpName)
			return [3]string{}, fmt.Errorf("notify: close artifact: %w", err)
		}
		if err := os.Rename(tmpName, path); err != nil {
			os.Remove(tmpName)
			return [3]string{}, fmt.Errorf("notify: commit artifact: %w", err)
		}
	}
	return paths, nil
}

// HTTPDoer makes webhook retries deterministic in tests.
type HTTPDoer interface {
	Do(*http.Request) (*http.Response, error)
}

// Client is an optional enterprise-WeChat webhook client.  URL == "" or
// Mock == true uses an explicit local delivery and never performs network I/O.
type Client struct {
	URL        string
	HTTPClient HTTPDoer
	MaxRetries int
	RetryDelay time.Duration
	Sleep      func(time.Duration)
	Mock       bool
}

// NewClient constructs a conservative client: one request in real mode and a
// mock delivery when no endpoint is configured.
func NewClient(url string) *Client {
	return &Client{URL: strings.TrimSpace(url), HTTPClient: http.DefaultClient, MaxRetries: 3, RetryDelay: 100 * time.Millisecond, Sleep: time.Sleep}
}

// Send renders and optionally posts a card.  Server errors and transport
// failures are retried; 4xx responses stop immediately because retrying cannot
// fix an invalid webhook payload or permission.
func (c *Client) Send(ctx context.Context, data NotificationData) (Delivery, error) {
	payload, err := RenderWeComJSON(data)
	if err != nil {
		return Delivery{}, err
	}
	if c == nil {
		return Delivery{Mock: true, Payload: payload}, nil
	}
	if c.Mock || c.URL == "" {
		return Delivery{Mock: true, Payload: payload}, nil
	}
	client := c.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	maxRetries := c.MaxRetries
	if maxRetries < 1 {
		maxRetries = 1
	}
	sleep := c.Sleep
	if sleep == nil {
		sleep = time.Sleep
	}
	var lastErr error
	for attempt := 1; attempt <= maxRetries; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.URL, bytes.NewReader(payload))
		if err != nil {
			return Delivery{Attempts: attempt, Payload: payload}, err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
		} else {
			status := resp.StatusCode
			_ = resp.Body.Close()
			if status >= 200 && status < 300 {
				return Delivery{Sent: true, Attempts: attempt, StatusCode: status, Payload: payload}, nil
			}
			lastErr = fmt.Errorf("webhook returned HTTP %d", status)
			if status >= 400 && status < 500 {
				return Delivery{Attempts: attempt, StatusCode: status, Payload: payload}, lastErr
			}
		}
		if attempt < maxRetries {
			select {
			case <-ctx.Done():
				return Delivery{Attempts: attempt, Payload: payload}, ctx.Err()
			default:
			}
			sleep(c.RetryDelay)
		}
	}
	return Delivery{Attempts: maxRetries, Payload: payload}, lastErr
}

func validateData(data NotificationData) error {
	if strings.TrimSpace(data.TrialID) == "" {
		return errors.New("notify: trial_id is required")
	}
	if strings.TrimSpace(data.PlanHash) == "" {
		return errors.New("notify: plan_hash is required")
	}
	return nil
}

func buildWeComMarkdown(data NotificationData) string {
	var b strings.Builder
	fmt.Fprintf(&b, "### 绩效月结到数试验\n> **%s**\n\n", md(data.TrialID))
	fmt.Fprintf(&b, "目标调度器：`%s`  操作：`%s`\n\n计划哈希：`%s`\n门禁状态：**%s**\n\n", md(data.TargetScheduler), md(data.Op), md(data.PlanHash), md(data.GateState))
	if len(data.Candidates) > 0 {
		b.WriteString("**候选对比**\n")
		for _, candidate := range sortedCandidates(data.Candidates) {
			fmt.Fprintf(&b, "- `%s`：%.4f，%s；%s\n", md(candidate.CandidateKey), candidate.Score, md(candidate.Decision), md(candidate.Reason))
		}
	}
	if len(data.Eliminations) > 0 {
		b.WriteString("\n**淘汰印章**\n")
		for _, stamp := range data.Eliminations {
			fmt.Fprintf(&b, "- `%s`：%s（首个分叉 `%s`）\n", md(stamp.Kind), md(stamp.Reason), md(stamp.FirstDivergenceEvent))
		}
	}
	if len(data.ImpactNodes) > 0 {
		fmt.Fprintf(&b, "\n影响节点：%s\n", joinCode(data.ImpactNodes))
	}
	b.WriteString("\n**双签**：")
	for i, signature := range data.Signatures {
		if i > 0 {
			b.WriteString("、")
		}
		status := "待签"
		if signature.Signed {
			status = "已签"
		}
		fmt.Fprintf(&b, "%s %s", md(signature.Role), status)
	}
	if data.PromoteURL != "" {
		fmt.Fprintf(&b, "\n\n[打开会签入口](%s)", data.PromoteURL)
	}
	return b.String()
}

func summarizeDecisions(data NotificationData) DecisionSummary {
	summary := DecisionSummary{CandidateCount: len(data.Candidates)}
	for _, candidate := range data.Candidates {
		switch {
		case strings.EqualFold(candidate.Decision, "keep"):
			summary.KeepCount++
		case strings.EqualFold(candidate.Decision, "discard"):
			summary.DiscardCount++
		}
		if summary.FirstDivergence == "" && candidate.FirstDivergenceEvent != "" {
			summary.FirstDivergence = candidate.FirstDivergenceEvent
		}
	}
	for _, stamp := range data.Eliminations {
		summary.ViolationCount += stamp.ViolationCount
		if summary.FirstDivergence == "" && stamp.FirstDivergenceEvent != "" {
			summary.FirstDivergence = stamp.FirstDivergenceEvent
		}
	}
	return summary
}

func sortedCandidates(in []CandidateComparison) []CandidateComparison {
	out := append([]CandidateComparison(nil), in...)
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Score == out[j].Score {
			return out[i].CandidateKey < out[j].CandidateKey
		}
		return out[i].Score > out[j].Score
	})
	return out
}

func writeHTMLDefinition(b *strings.Builder, label, value string) {
	fmt.Fprintf(b, "<dt><strong>%s</strong></dt><dd>%s</dd>", escape(label), escape(value))
}

func valueString(value any) string {
	if value == nil {
		return ""
	}
	if text, ok := value.(string); ok {
		return text
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return fmt.Sprint(value)
	}
	return string(encoded)
}

func formatTime(value time.Time) string {
	if value.IsZero() {
		return "—"
	}
	return value.UTC().Format(time.RFC3339)
}

func escape(value string) string { return html.EscapeString(value) }

func md(value string) string {
	value = strings.ReplaceAll(value, "|", "\\|")
	value = strings.ReplaceAll(value, "\n", " ")
	return value
}

func joinCode(values []string) string {
	out := make([]string, len(values))
	for i, value := range values {
		out[i] = "`" + md(value) + "`"
	}
	return strings.Join(out, "、")
}
