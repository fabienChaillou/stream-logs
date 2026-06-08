// cmd/gen/main.go — Générateur de fichiers de log volumineux pour tests locaux.
//
// Usage:
//
//	go run ./cmd/gen -size 500MB -out /tmp/test.log
//	go run ./cmd/gen -size 1GB  -out /tmp/big.log -seed 123
package main

import (
	"bufio"
	"flag"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"time"
)

func main() {
	out := flag.String("out", "testdata/generated.log", "chemin du fichier à générer")
	sizeStr := flag.String("size", "100MB", "taille cible : ex. 100MB, 1GB, 500KB")
	seed := flag.Int64("seed", 42, "seed pour la reproductibilité")
	flag.Parse()

	targetBytes, err := parseSize(*sizeStr)
	if err != nil {
		slog.Error("invalid size", "size", *sizeStr, "err", err)
		os.Exit(1)
	}

	if err := os.MkdirAll(strings.TrimSuffix(*out, "/"+lastSegment(*out)), 0o755); err != nil {
		slog.Error("mkdir failed", "err", err)
		os.Exit(1)
	}

	f, err := os.Create(*out)
	if err != nil {
		slog.Error("create file", "err", err)
		os.Exit(1)
	}
	defer f.Close()

	w := bufio.NewWriterSize(f, 1024*1024) // 1MB write buffer
	r := rand.New(rand.NewSource(*seed))

	levels := []string{"INFO", "WARN", "ERROR", "DEBUG", "TRACE"}
	services := []string{"auth", "api", "gateway", "worker", "scheduler", "db", "cache", "mailer"}
	methods := []string{"GET", "POST", "PUT", "DELETE", "PATCH"}
	paths := []string{"/api/v1/users", "/api/v1/orders", "/healthz", "/metrics", "/api/v1/products"}
	statuses := []int{200, 201, 204, 400, 401, 403, 404, 429, 500, 503}

	var written int64
	var lineNum int64
	start := time.Now()

	slog.Info("generating log file", "target", *sizeStr, "path", *out)

	for written < targetBytes {
		ts := time.Now().Add(-time.Duration(r.Intn(3600)) * time.Second).Format(time.RFC3339Nano)
		line := fmt.Sprintf(
			`{"ts":%q,"level":%q,"service":%q,"method":%q,"path":%q,"status":%d,"latency_ms":%d,"request_id":%q,"line":%d}`,
			ts,
			levels[r.Intn(len(levels))],
			services[r.Intn(len(services))],
			methods[r.Intn(len(methods))],
			paths[r.Intn(len(paths))],
			statuses[r.Intn(len(statuses))],
			r.Intn(2000),
			fmt.Sprintf("%08x-%04x", r.Uint32(), r.Uint32()>>16),
			lineNum,
		)
		n, err := fmt.Fprintln(w, line)
		if err != nil {
			slog.Error("write error", "err", err)
			os.Exit(1)
		}
		written += int64(n)
		lineNum++

		// Progression toutes les 100k lignes
		if lineNum%100_000 == 0 {
			pct := float64(written) / float64(targetBytes) * 100
			slog.Info("progress",
				"pct", fmt.Sprintf("%.1f%%", pct),
				"lines", lineNum,
				"mb_written", written/1024/1024,
			)
		}
	}

	if err := w.Flush(); err != nil {
		slog.Error("flush", "err", err)
		os.Exit(1)
	}

	elapsed := time.Since(start)
	info, _ := f.Stat()
	slog.Info("done",
		"file", *out,
		"size_mb", fmt.Sprintf("%.1f", float64(info.Size())/1024/1024),
		"lines", lineNum,
		"elapsed", elapsed.Round(time.Millisecond),
		"mb_per_s", fmt.Sprintf("%.0f", float64(info.Size())/elapsed.Seconds()/1024/1024),
	)
}

// parseSize convertit "100MB", "1GB", "512KB" en int64 (octets).
func parseSize(s string) (int64, error) {
	s = strings.TrimSpace(strings.ToUpper(s))
	multipliers := map[string]int64{
		"KB": 1024,
		"MB": 1024 * 1024,
		"GB": 1024 * 1024 * 1024,
		"TB": 1024 * 1024 * 1024 * 1024,
		"B":  1,
	}
	for suffix, mult := range multipliers {
		if strings.HasSuffix(s, suffix) {
			numStr := strings.TrimSuffix(s, suffix)
			n, err := strconv.ParseFloat(strings.TrimSpace(numStr), 64)
			if err != nil {
				return 0, fmt.Errorf("invalid number %q: %w", numStr, err)
			}
			return int64(n * float64(mult)), nil
		}
	}
	// Pas d'unité → octets directs
	n, err := strconv.ParseInt(s, 10, 64)
	return n, err
}

func lastSegment(path string) string {
	parts := strings.Split(path, "/")
	return parts[len(parts)-1]
}
