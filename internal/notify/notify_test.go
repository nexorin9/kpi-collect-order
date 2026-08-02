package notify

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func notificationFixture() NotificationData {
	return NotificationData{
		TrialID:         "trial-demo",
		TargetScheduler: "airflow",
		Op:              "patch_dag_node",
		PlanHash:        strings.Repeat("a", 64),
		GateState:       "approved",
		ImpactNodes:     []string{"汇总节点", "<需要复核>"},
		Candidates: []CandidateComparison{
			{CandidateKey: "candidate-b", Value: 60, Score: 0.2, Decision: "discard", Reason: "unready_read", FirstDivergenceEvent: "event-2"},
			{CandidateKey: "candidate-a", Value: 120, Score: 0.8, Decision: "keep", Reason: "基线通过"},
		},
		Eliminations: []EliminationStamp{{Kind: "unready_read", Reason: "源表未齐", FirstDivergenceEvent: "event-2", ViolationCount: 1}},
		Signatures:   []SignatureStatus{{Role: "statistician", Signer: "统计员甲", Signed: true}, {Role: "ops", Signed: false}},
	}
}

func TestRenderArtifactsContainReviewEvidenceAndEscapeHTML(t *testing.T) {
	data := notificationFixture()
	card, err := RenderWeComCard(data)
	if err != nil {
		t.Fatal(err)
	}
	if card.MsgType != "markdown" || !strings.Contains(card.Markdown.Content, "unready_read") || !strings.Contains(card.Markdown.Content, "汇总节点") {
		t.Fatalf("short card omitted review evidence: %+v", card)
	}
	encoded, err := RenderWeComJSON(data)
	if err != nil {
		t.Fatal(err)
	}
	var decoded WebhookPayload
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("invalid webhook JSON: %v", err)
	}
	if !strings.Contains(decoded.Markdown.Content, "candidate-a") {
		t.Fatalf("candidate comparison missing: %s", decoded.Markdown.Content)
	}

	htmlBody, err := RenderOAHTML(data)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(htmlBody, "&lt;需要复核&gt;") || strings.Contains(htmlBody, "<需要复核>") {
		t.Fatalf("HTML was not escaped: %s", htmlBody)
	}
	if !strings.Contains(htmlBody, "双签状态") || !strings.Contains(htmlBody, "影响节点") {
		t.Fatalf("HTML omitted required sections")
	}
	markdown := RenderOAMarkdown(data)
	for _, want := range []string{"候选对比", "硬约束淘汰印章", "双签状态", "candidate-a"} {
		if !strings.Contains(markdown, want) {
			t.Fatalf("Markdown missing %q: %s", want, markdown)
		}
	}
}

func TestOAAttachmentGoldenFiles(t *testing.T) {
	data := notificationFixture()
	htmlBody, err := RenderOAHTML(data)
	if err != nil {
		t.Fatal(err)
	}
	assertGolden(t, "oa.golden.html", htmlBody)
	assertGolden(t, "oa.golden.md", RenderOAMarkdown(data))
}

func assertGolden(t *testing.T, name, actual string) {
	t.Helper()
	path := filepath.Join("testdata", name)
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(actual), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	expected, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden file %s: %v", path, err)
	}
	if actual != string(expected) {
		t.Fatalf("%s differs from golden file; run UPDATE_GOLDEN=1 go test ./internal/notify to review and update", name)
	}
}

func TestWriteArtifactsUsesStableNames(t *testing.T) {
	dir := t.TempDir()
	paths, err := WriteArtifacts(dir, notificationFixture())
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range paths {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("artifact %s missing: %v", path, err)
		}
	}
	if !strings.HasSuffix(paths[0], "wecom_card.json") || !strings.HasSuffix(paths[1], "oa.html") || !strings.HasSuffix(paths[2], "oa.md") {
		t.Fatalf("unexpected artifact paths: %v", paths)
	}
}

type fakeDoer struct {
	calls  int
	status int
}

func (f *fakeDoer) Do(req *http.Request) (*http.Response, error) {
	f.calls++
	return &http.Response{StatusCode: f.status, Body: http.NoBody, Header: make(http.Header), Request: req}, nil
}

func TestWebhookClientRetriesServerFailureAndSupportsMock(t *testing.T) {
	fake := &fakeDoer{status: http.StatusBadGateway}
	client := NewClient("https://example.invalid/webhook")
	client.HTTPClient = fake
	client.MaxRetries = 3
	client.Sleep = func(_ time.Duration) {}
	delivery, err := client.Send(context.Background(), notificationFixture())
	if err == nil || fake.calls != 3 || delivery.Attempts != 3 {
		t.Fatalf("retry contract failed: delivery=%+v calls=%d err=%v", delivery, fake.calls, err)
	}
	mock := NewClient("")
	mockDelivery, err := mock.Send(context.Background(), notificationFixture())
	if err != nil || !mockDelivery.Mock || mockDelivery.Sent {
		t.Fatalf("mock contract failed: %+v err=%v", mockDelivery, err)
	}
}
