package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
)

const (
	// Taille du buffer de lecture : 256KB — bon compromis latence/throughput
	scannerBufferSize = 256 * 1024
	// Taille max d'une ligne de log (évite les allocations infinies sur fichiers corrompus)
	maxLineSize = 1024 * 1024 // 1MB
	// Nombre de lignes à batcher avant un flush réseau
	flushEveryNLines = 64
	// Timeout d'inactivité : si aucune ligne n'est lue depuis X, on envoie un heartbeat SSE
	heartbeatInterval = 15 * time.Second
)

// ── Input / Output ────────────────────────────────────────────────────────────

type LogStreamInput struct {
	FilePath string `query:"path"   required:"true"  doc:"Chemin absolu du fichier de log"`
	Offset   int64  `query:"offset" required:"false" doc:"Position en octets depuis laquelle démarrer (0 = début)"`
	Filter   string `query:"filter" required:"false" doc:"Filtre de sous-chaîne : seules les lignes contenant ce texte sont envoyées"`
}

type LogInfoInput struct {
	FilePath string `query:"path" required:"true"`
}

type LogInfoOutput struct {
	Body struct {
		Path    string    `json:"path"`
		SizeB   int64     `json:"size_bytes"`
		ModTime time.Time `json:"mod_time"`
		Lines   int64     `json:"line_count"`
	}
}

// ── Registration ──────────────────────────────────────────────────────────────

func RegisterLogStreamRoutes(api huma.API, logger *slog.Logger) {
	// GET /logs/stream — SSE stream
	huma.Register(api, huma.Operation{
		OperationID: "stream-log-file",
		Method:      http.MethodGet,
		Path:        "/logs/stream",
		Summary:     "Stream a log file via SSE",
		Tags:        []string{"logs"},
	}, makeStreamHandler(logger))

	// GET /logs/info — métadonnées fichier (utile pour calibrer offset)
	huma.Register(api, huma.Operation{
		OperationID: "log-file-info",
		Method:      http.MethodGet,
		Path:        "/logs/info",
		Summary:     "Get metadata about a log file",
		Tags:        []string{"logs"},
	}, makeInfoHandler(logger))
}

// ── SSE Handler ───────────────────────────────────────────────────────────────

func makeStreamHandler(logger *slog.Logger) func(context.Context, *LogStreamInput) (*huma.StreamResponse, error) {
	return func(ctx context.Context, input *LogStreamInput) (*huma.StreamResponse, error) {
		// Valider l'existence et la lisibilité du fichier AVANT d'ouvrir le stream.
		// Cela permet à Huma de renvoyer une vraie réponse JSON d'erreur.
		info, err := os.Stat(input.FilePath)
		if err != nil {
			if os.IsNotExist(err) {
				return nil, huma.Error404NotFound("file not found", err)
			}
			return nil, huma.Error403Forbidden("cannot access file", err)
		}
		if info.IsDir() {
			return nil, huma.Error422UnprocessableEntity("path is a directory, not a file", nil)
		}
		if input.Offset < 0 || input.Offset > info.Size() {
			return nil, huma.Error422UnprocessableEntity(
				fmt.Sprintf("offset %d out of range [0, %d]", input.Offset, info.Size()), nil,
			)
		}

		log := logger.With("file", input.FilePath, "offset", input.Offset, "filter", input.Filter)

		return &huma.StreamResponse{
			Body: func(hctx huma.Context) {
				// Headers SSE
				hctx.SetHeader("Content-Type", "text/event-stream")
				hctx.SetHeader("Cache-Control", "no-cache")
				hctx.SetHeader("Connection", "keep-alive")
				hctx.SetHeader("X-Accel-Buffering", "no") // désactive le buffer nginx
				hctx.SetStatus(http.StatusOK)

				w := hctx.BodyWriter()
				flusher, canFlush := w.(http.Flusher)

				f, err := os.Open(input.FilePath)
				if err != nil {
					writeSSEError(w, flusher, "open_error", err.Error())
					log.Error("failed to open file", "err", err)
					return
				}
				defer f.Close()

				// Seek si demandé
				if input.Offset > 0 {
					if _, err := f.Seek(input.Offset, io.SeekStart); err != nil {
						writeSSEError(w, flusher, "seek_error", err.Error())
						log.Error("seek failed", "err", err)
						return
					}
				}

				// Envoyer un premier event pour signaler que le stream est ouvert
				writeSSEEvent(w, flusher, "open", fmt.Sprintf(
					`{"path":%q,"size":%d,"offset":%d}`,
					input.FilePath, info.Size(), input.Offset,
				))

				scanner := bufio.NewScanner(f)
				buf := make([]byte, scannerBufferSize)
				scanner.Buffer(buf, maxLineSize)

				lineCount := int64(0)
				byteCount := int64(0)
				lastActivity := time.Now()
				heartbeat := time.NewTicker(heartbeatInterval)
				defer heartbeat.Stop()

				for {
					// Vérifier si le client a raccroché
					select {
					case <-ctx.Done():
						log.Info("client disconnected", "lines_sent", lineCount, "bytes_sent", byteCount)
						writeSSEEvent(w, flusher, "close", `{"reason":"client_disconnected"}`)
						return
					case <-heartbeat.C:
						// Si inactif, envoyer un commentaire SSE (keepalive sans déclencher onmessage)
						if time.Since(lastActivity) >= heartbeatInterval {
							if _, err := fmt.Fprintf(w, ": heartbeat %s\n\n", time.Now().UTC().Format(time.RFC3339)); err != nil {
								log.Warn("heartbeat write failed", "err", err)
								return
							}
							if canFlush {
								flusher.Flush()
							}
						}
					default:
						// continuer la lecture
					}

					if !scanner.Scan() {
						break
					}

					line := scanner.Text()

					// Filtre sous-chaîne (côté serveur, évite de saturer le réseau)
					if input.Filter != "" && !strings.Contains(line, input.Filter) {
						continue
					}

					lineCount++
					byteCount += int64(len(line)) + 1
					lastActivity = time.Now()

					if _, err := fmt.Fprintf(w, "data: %s\n\n", escapeLine(line)); err != nil {
						log.Warn("write error, client likely disconnected", "err", err, "lines_sent", lineCount)
						return
					}

					// Flush par batch pour limiter les appels système
					if canFlush && lineCount%flushEveryNLines == 0 {
						flusher.Flush()
					}
				}

				// Fin de fichier : vérifier erreur de lecture (ex: fichier tronqué / corrompé)
				if err := scanner.Err(); err != nil {
					if errors.Is(err, bufio.ErrTooLong) {
						writeSSEError(w, flusher, "line_too_long",
							fmt.Sprintf("line exceeded %d bytes", maxLineSize))
					} else {
						writeSSEError(w, flusher, "read_error", err.Error())
					}
					log.Error("scanner error", "err", err, "lines_sent", lineCount)
					return
				}

				// Flush final
				if canFlush {
					flusher.Flush()
				}

				writeSSEEvent(w, flusher, "done", fmt.Sprintf(
					`{"lines_sent":%d,"bytes_sent":%d}`, lineCount, byteCount,
				))
				log.Info("stream complete", "lines_sent", lineCount, "bytes_sent", byteCount)
			},
		}, nil
	}
}

// ── Info Handler ──────────────────────────────────────────────────────────────

func makeInfoHandler(logger *slog.Logger) func(context.Context, *LogInfoInput) (*LogInfoOutput, error) {
	return func(ctx context.Context, input *LogInfoInput) (*LogInfoOutput, error) {
		info, err := os.Stat(input.FilePath)
		if err != nil {
			if os.IsNotExist(err) {
				return nil, huma.Error404NotFound("file not found", err)
			}
			return nil, huma.Error403Forbidden("cannot access file", err)
		}
		if info.IsDir() {
			return nil, huma.Error422UnprocessableEntity("path is a directory", nil)
		}

		// Compter les lignes efficacement
		lines, err := countLines(input.FilePath)
		if err != nil {
			logger.Warn("line count failed", "file", input.FilePath, "err", err)
		}

		out := &LogInfoOutput{}
		out.Body.Path = input.FilePath
		out.Body.SizeB = info.Size()
		out.Body.ModTime = info.ModTime()
		out.Body.Lines = lines
		return out, nil
	}
}

// ── Helpers ───────────────────────────────────────────────────────────────────

// writeSSEEvent écrit un event SSE typé.
func writeSSEEvent(w io.Writer, f http.Flusher, event, data string) {
	fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, data)
	if f != nil {
		f.Flush()
	}
}

// writeSSEError écrit un event SSE d'erreur.
func writeSSEError(w io.Writer, f http.Flusher, code, msg string) {
	writeSSEEvent(w, f, "error", fmt.Sprintf(`{"code":%q,"message":%q}`, code, msg))
}

// escapeLine remplace les sauts de ligne dans une ligne de log pour rester
// compatible avec le format SSE (un "data:" ne peut pas contenir \n).
func escapeLine(s string) string {
	// SSE multi-ligne : on pourrait splitter sur \n et écrire plusieurs "data:",
	// mais ici on échappe pour garder l'event atomique.
	s = strings.ReplaceAll(s, "\r", "")
	s = strings.ReplaceAll(s, "\n", "\\n")
	return s
}

// countLines compte les lignes avec bufio.Scanner (plus rapide que bytes.Count sur gros fichiers).
func countLines(path string) (int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	s := bufio.NewScanner(f)
	s.Buffer(make([]byte, scannerBufferSize), maxLineSize)
	var n int64
	for s.Scan() {
		n++
	}
	return n, s.Err()
}
