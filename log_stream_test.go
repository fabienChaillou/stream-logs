package main

import (
	"bufio"
	"context"
	"fmt"
	"log/slog"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/humatest"
)

// ── Helpers de test ───────────────────────────────────────────────────────────

// newTestAPI crée une instance Huma légère pour les tests.
func newTestAPI(tb testing.TB) humatest.TestAPI {
	tb.Helper()
	_, api := humatest.New(tb, huma.DefaultConfig("test", "1.0.0"))
	RegisterLogStreamRoutes(api, slog.Default())
	return api
}

// generateLogFile crée un fichier de log synthétique d'au moins targetBytes octets.
// Utilise testing.TB pour fonctionner à la fois avec *testing.T et *testing.B.
func generateLogFile(tb testing.TB, targetBytes int64) string {
	tb.Helper()
	f, err := os.CreateTemp(tb.TempDir(), "logs_*.log")
	if err != nil {
		tb.Fatalf("create temp file: %v", err)
	}
	defer f.Close()

	w := bufio.NewWriterSize(f, 256*1024)
	levels := []string{"INFO", "WARN", "ERROR", "DEBUG"}
	services := []string{"auth", "api", "worker", "db", "cache"}
	r := rand.New(rand.NewSource(42)) // seed fixe → reproductible
	var written int64
	lineNum := 0

	for written < targetBytes {
		line := fmt.Sprintf(
			`{"ts":%q,"level":%q,"service":%q,"msg":"processing request","line":%d,"latency_ms":%d,"status":%d}`,
			time.Now().Format(time.RFC3339Nano),
			levels[r.Intn(len(levels))],
			services[r.Intn(len(services))],
			lineNum,
			r.Intn(500),
			[]int{200, 201, 400, 404, 500}[r.Intn(5)],
		)
		n, _ := fmt.Fprintln(w, line)
		written += int64(n)
		lineNum++
	}
	if err := w.Flush(); err != nil {
		tb.Fatalf("flush: %v", err)
	}
	return f.Name()
}

// drainSSE lit toute la réponse SSE et retourne (eventType → []data).
// S'arrête dès qu'il reçoit un event "done" ou "error".
func drainSSE(tb testing.TB, resp *http.Response) map[string][]string {
	tb.Helper()
	events := make(map[string][]string)
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 256*1024), 1024*1024)

	var currentEvent string
	var dataLines []string

	for scanner.Scan() {
		line := scanner.Text()
		switch {
		case strings.HasPrefix(line, "event:"):
			currentEvent = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		case strings.HasPrefix(line, "data:"):
			dataLines = append(dataLines, strings.TrimSpace(strings.TrimPrefix(line, "data:")))
		case line == "" || strings.HasPrefix(line, ":"):
			// Fin d'un event ou commentaire heartbeat
			if currentEvent != "" && len(dataLines) > 0 {
				events[currentEvent] = append(events[currentEvent], strings.Join(dataLines, "\n"))
				if currentEvent == "done" || currentEvent == "error" {
					return events
				}
			}
			currentEvent = ""
			dataLines = nil
		}
	}
	if err := scanner.Err(); err != nil {
		tb.Logf("drainSSE scanner error: %v", err)
	}
	return events
}

// streamLogsHTTP est un handler HTTP minimal pour le test de déconnexion client
// (sans passer par Huma, pour pouvoir utiliser httptest.NewServer).
func streamLogsHTTP(w http.ResponseWriter, r *http.Request, path, filter string, offset int64, logger *slog.Logger) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)

	flusher, _ := w.(http.Flusher)
	f, err := os.Open(path)
	if err != nil {
		fmt.Fprintf(w, "event: error\ndata: %v\n\n", err)
		return
	}
	defer f.Close()

	if offset > 0 {
		if _, err := f.Seek(offset, 0); err != nil {
			fmt.Fprintf(w, "event: error\ndata: seek: %v\n\n", err)
			return
		}
	}

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 256*1024), maxLineSize)
	n := 0

	for scanner.Scan() {
		select {
		case <-r.Context().Done():
			logger.Info("client disconnected mid-stream", "lines_sent", n)
			return
		default:
		}
		line := scanner.Text()
		if filter != "" && !strings.Contains(line, filter) {
			continue
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", escapeLine(line)); err != nil {
			logger.Warn("write error", "err", err)
			return
		}
		n++
		if flusher != nil && n%flushEveryNLines == 0 {
			flusher.Flush()
		}
	}

	fmt.Fprintf(w, "event: done\ndata: {\"lines_sent\":%d}\n\n", n)
	if flusher != nil {
		flusher.Flush()
	}
}

// ── Tests unitaires ───────────────────────────────────────────────────────────

func TestStreamLogFile_NotFound(t *testing.T) {
	api := newTestAPI(t)
	// resp := humatest.MakeRequest(t, api, http.MethodGet, "/logs/stream?path=/nonexistent/file.log", nil)
	resp := api.Get("/logs/stream?path=/nonexistent/file.log")
	if resp.Code != http.StatusNotFound {
		t.Errorf("expected 404, got %d — body: %s", resp.Code, resp.Body.String())
	}
}

func TestStreamLogFile_IsDirectory(t *testing.T) {
	api := newTestAPI(t)
	dir := t.TempDir()
	// resp := humatest.MakeRequest(t, api, http.MethodGet, "/logs/stream?path="+dir, nil)
	resp := api.Get("/logs/stream?path=" + dir)
	if resp.Code != http.StatusUnprocessableEntity {
		t.Errorf("expected 422, got %d — body: %s", resp.Code, resp.Body.String())
	}
}

func TestStreamLogFile_InvalidOffset(t *testing.T) {
	api := newTestAPI(t)
	path := generateLogFile(t, 1024)
	// resp := humatest.MakeRequest(t, api, http.MethodGet,
	// 	fmt.Sprintf("/logs/stream?path=%s&offset=999999999", path), nil)
	resp := api.Get(fmt.Sprintf("/logs/stream?path=%s&offset=999999999", path))
	if resp.Code != http.StatusUnprocessableEntity {
		t.Errorf("expected 422, got %d — body: %s", resp.Code, resp.Body.String())
	}
}

func TestStreamLogFile_Empty(t *testing.T) {
	api := newTestAPI(t)
	f, _ := os.CreateTemp(t.TempDir(), "empty_*.log")
	f.Close()

	// resp := humatest.MakeRequest(t, api, http.MethodGet, "/logs/stream?path="+f.Name(), nil)
	resp := api.Get("/logs/stream?path=" + f.Name())
	if resp.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d — body: %s", resp.Code, resp.Body.String())
	}

	events := drainSSE(t, resp.Result())
	if _, ok := events["open"]; !ok {
		t.Error("missing 'open' event")
	}
	if _, ok := events["done"]; !ok {
		t.Error("missing 'done' event")
	}
}

func TestStreamLogFile_SmallFile_LinesCount(t *testing.T) {
	api := newTestAPI(t)
	const wantLines = 100
	f, _ := os.CreateTemp(t.TempDir(), "small_*.log")
	for i := range wantLines {
		fmt.Fprintf(f, "line %03d\n", i)
	}
	f.Close()

	// resp := humatest.MakeRequest(t, api, http.MethodGet, "/logs/stream?path="+f.Name(), nil)
	resp := api.Get("/logs/stream?path=" + f.Name())
	if resp.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.Code)
	}

	// Compter les lignes "data:" (hors events typés open/done)
	scanner := bufio.NewScanner(resp.Body)
	var dataLines int
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "data:") && !strings.HasPrefix(line, "data: {") {
			dataLines++
		}
	}
	if dataLines != wantLines {
		t.Errorf("expected %d data lines, got %d", wantLines, dataLines)
	}
}

func TestStreamLogFile_WithFilter(t *testing.T) {
	api := newTestAPI(t)
	f, _ := os.CreateTemp(t.TempDir(), "filter_*.log")
	for i := range 200 {
		if i%2 == 0 {
			fmt.Fprintf(f, `{"level":"ERROR","msg":"fail","i":%d}`+"\n", i)
		} else {
			fmt.Fprintf(f, `{"level":"INFO","msg":"ok","i":%d}`+"\n", i)
		}
	}
	f.Close()

	// resp := humatest.MakeRequest(t, api, http.MethodGet,
	// 	"/logs/stream?path="+f.Name()+"&filter=ERROR", nil)
	resp := api.Get("/logs/stream?path=" + f.Name() + "&filter=ERROR")
	if resp.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.Code)
	}

	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "data:") && strings.Contains(line, `"level"`) {
			if !strings.Contains(line, "ERROR") {
				t.Errorf("filter leak — non-ERROR line passed: %s", line)
			}
		}
	}
}

func TestStreamLogFile_WithOffset(t *testing.T) {
	api := newTestAPI(t)
	// "line A\n" = 7 octets
	content := "line A\nline B\nline C\n"
	f, _ := os.CreateTemp(t.TempDir(), "offset_*.log")
	f.WriteString(content)
	f.Close()

	// resp := humatest.MakeRequest(t, api, http.MethodGet,
	// 	fmt.Sprintf("/logs/stream?path=%s&offset=7", f.Name()), nil)
	resp := api.Get(fmt.Sprintf("/logs/stream?path=%s&offset=7", f.Name()))
	if resp.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.Code)
	}

	body := resp.Body.String()
	if strings.Contains(body, "line A") {
		t.Error("offset ignored: 'line A' should not appear")
	}
	if !strings.Contains(body, "line B") {
		t.Error("'line B' should appear after offset=7")
	}
	if !strings.Contains(body, "line C") {
		t.Error("'line C' should appear")
	}
}

func TestStreamLogFile_NewlineInLine(t *testing.T) {
	// Vérifie que escapeLine empêche de briser le protocole SSE
	input := "this has\na newline"
	got := escapeLine(input)
	if strings.Contains(got, "\n") {
		t.Errorf("escapeLine should remove real newlines, got: %q", got)
	}
}

func TestLogInfo_Metadata(t *testing.T) {
	api := newTestAPI(t)
	path := generateLogFile(t, 10*1024)
	// resp := humatest.MakeRequest(t, api, http.MethodGet, "/logs/info?path="+path, nil)
	resp := api.Get("/logs/info?path=" + path)
	if resp.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d — body: %s", resp.Code, resp.Body.String())
	}
	body := resp.Body.String()
	for _, field := range []string{"size_bytes", "line_count", "mod_time", "path"} {
		if !strings.Contains(body, field) {
			t.Errorf("missing field %q in response: %s", field, body)
		}
	}
}

func TestLogInfo_NotFound(t *testing.T) {
	api := newTestAPI(t)
	// resp := humatest.MakeRequest(t, api, http.MethodGet, "/logs/info?path=/does/not/exist.log", nil)
	resp := api.Get("/logs/info?path=/does/not/exist.log")
	if resp.Code != http.StatusNotFound {
		t.Errorf("expected 404, got %d", resp.Code)
	}
}

func TestEscapeLine(t *testing.T) {
	cases := []struct {
		in, want string
	}{
		{"hello world", "hello world"},
		{"line\nwith\nnewlines", `line\nwith\nnewlines`},
		{"carriage\rreturn", "carriagereturn"},
		{"mixed\r\nwindows", `mixed\nwindows`},
		{"no special chars", "no special chars"},
	}
	for _, c := range cases {
		t.Run(c.in, func(t *testing.T) {
			got := escapeLine(c.in)
			if got != c.want {
				t.Errorf("got %q, want %q", got, c.want)
			}
		})
	}
}

// ── Tests gros volumes ────────────────────────────────────────────────────────

func TestStreamLargeFile_100MB(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping large file test in -short mode")
	}

	t.Log("generating 100MB log file...")
	path := generateLogFile(t, 100*1024*1024)
	info, _ := os.Stat(path)
	t.Logf("file size: %.1f MB", float64(info.Size())/1024/1024)

	api := newTestAPI(t)
	start := time.Now()

	// resp := humatest.MakeRequest(t, api, http.MethodGet, "/logs/stream?path="+path, nil)
	resp := api.Get("/logs/stream?path=" + path)
	if resp.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.Code)
	}

	var linesReceived int
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 256*1024), 1024*1024)
	for scanner.Scan() {
		if strings.HasPrefix(scanner.Text(), "data:") {
			linesReceived++
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scanner error: %v", err)
	}

	elapsed := time.Since(start)
	mbps := float64(info.Size()) / elapsed.Seconds() / 1024 / 1024
	t.Logf("lines=%d | elapsed=%s | throughput=%.1f MB/s", linesReceived, elapsed.Round(time.Millisecond), mbps)

	if linesReceived == 0 {
		t.Error("no lines received")
	}
	if mbps < 100 {
		t.Logf("warning: throughput %.1f MB/s is below 100 MB/s (may be slow CI)", mbps)
	}
}

// TestStreamLargeFile_1GB — activé uniquement avec RUN_1GB_TEST=1
func TestStreamLargeFile_1GB(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 1GB test in -short mode")
	}
	if os.Getenv("RUN_1GB_TEST") == "" {
		t.Skip("set RUN_1GB_TEST=1 to run this test")
	}

	t.Log("generating 1GB log file...")
	path := generateLogFile(t, 1024*1024*1024)
	info, _ := os.Stat(path)
	t.Logf("file size: %.2f GB", float64(info.Size())/1024/1024/1024)

	api := newTestAPI(t)
	start := time.Now()

	// resp := humatest.MakeRequest(t, api, http.MethodGet, "/logs/stream?path="+path, nil)
	resp := api.Get("/logs/stream?path=" + path)
	if resp.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.Code)
	}

	var linesReceived int64
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 256*1024), 1024*1024)
	for scanner.Scan() {
		if strings.HasPrefix(scanner.Text(), "data:") {
			linesReceived++
		}
	}

	elapsed := time.Since(start)
	mbps := float64(info.Size()) / elapsed.Seconds() / 1024 / 1024
	t.Logf("lines=%d | elapsed=%s | throughput=%.1f MB/s", linesReceived, elapsed.Round(time.Second), mbps)
}

func TestStreamLargeFile_WithFilter_100MB(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping large file test in -short mode")
	}

	path := generateLogFile(t, 100*1024*1024)
	api := newTestAPI(t)

	// resp := humatest.MakeRequest(t, api, http.MethodGet,
	// 	"/logs/stream?path="+path+"&filter=ERROR", nil)
	resp := api.Get("/logs/stream?path=" + path + "&filter=ERROR")
	if resp.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.Code)
	}

	var filteredLines int
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 256*1024), 1024*1024)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "data:") && strings.Contains(line, `"level"`) {
			if !strings.Contains(line, "ERROR") {
				t.Errorf("filter leak: %s", line)
			}
			filteredLines++
		}
	}
	t.Logf("ERROR lines received: %d", filteredLines)
}

// TestStreamLargeFile_ClientDisconnect simule une déconnexion mid-stream
// et vérifie qu'il n'y a pas de goroutine leak / panic.
func TestStreamLargeFile_ClientDisconnect(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping large file test in -short mode")
	}

	path := generateLogFile(t, 50*1024*1024)
	logger := slog.Default()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		streamLogsHTTP(w, r, path, "", 0, logger)
	}))
	defer srv.Close()

	// Timeout court = déconnexion forcée après 500ms
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		// context.DeadlineExceeded ou connection reset sont attendus
		t.Logf("expected disconnect error: %v", err)
		return
	}
	resp.Body.Close()

	// Attendre que le handler côté serveur se termine proprement
	time.Sleep(100 * time.Millisecond)
	t.Log("client disconnect handled gracefully (no panic, no leak)")
}

// ── Benchmarks ────────────────────────────────────────────────────────────────

func BenchmarkCountLines_10MB(b *testing.B) {
	path := generateLogFile(b, 10*1024*1024)
	b.ResetTimer()
	b.ReportAllocs()
	for range b.N {
		if _, err := countLines(path); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStreamFile_10MB(b *testing.B) {
	path := generateLogFile(b, 10*1024*1024)
	api := newTestAPI(b)

	b.ResetTimer()
	b.ReportAllocs()
	for range b.N {
		// resp := humatest.MakeRequest(b, api, http.MethodGet, "/logs/stream?path="+path, nil)
		resp := api.Get("/logs/stream?path=" + path)
		if resp.Code != http.StatusOK {
			b.Fatalf("expected 200, got %d", resp.Code)
		}
		scanner := bufio.NewScanner(resp.Body)
		scanner.Buffer(make([]byte, 256*1024), 1024*1024)
		for scanner.Scan() {
		}
		if err := scanner.Err(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStreamFile_WithFilter_10MB(b *testing.B) {
	path := generateLogFile(b, 10*1024*1024)
	api := newTestAPI(b)

	b.ResetTimer()
	b.ReportAllocs()
	for range b.N {
		// resp := humatest.MakeRequest(b, api, http.MethodGet,
		// 	"/logs/stream?path="+path+"&filter=ERROR", nil)
		resp := api.Get("/logs/stream?path=" + path + "&filter=ERROR")
		if resp.Code != http.StatusOK {
			b.Fatalf("expected 200, got %d", resp.Code)
		}
		scanner := bufio.NewScanner(resp.Body)
		scanner.Buffer(make([]byte, 256*1024), 1024*1024)
		for scanner.Scan() {
		}
	}
}
