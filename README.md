Voici comment streamer des fichiers de logs volumineux avec Huma en Go :

## Streaming avec `huma.StreamResponse`

Huma supporte le streaming via `StreamResponse` qui écrit directement dans le `http.ResponseWriter` :

```go
package main

import (
    "bufio"
    "context"
    "net/http"
    "os"

    "github.com/danielgtaylor/huma/v2"
    "github.com/danielgtaylor/huma/v2/humaecho"
    "github.com/labstack/echo/v4"
)

type LogStreamInput struct {
    FilePath string `query:"path" required:"true"`
}

func main() {
    e := echo.New()
    api := humaecho.New(e, huma.DefaultConfig("Log API", "1.0.0"))

    huma.Register(api, huma.Operation{
        OperationID: "stream-logs",
        Method:      http.MethodGet,
        Path:        "/logs/stream",
        Summary:     "Stream a log file",
    }, func(ctx context.Context, input *LogStreamInput) (*huma.StreamResponse, error) {
        f, err := os.Open(input.FilePath)
        if err != nil {
            return nil, huma.Error404NotFound("file not found", err)
        }

        return &huma.StreamResponse{
            Body: func(ctx huma.Context) {
                defer f.Close()

                // Définir les headers avant d'écrire
                ctx.SetHeader("Content-Type", "text/plain; charset=utf-8")
                ctx.SetHeader("X-Content-Type-Options", "nosniff")
                ctx.SetStatus(http.StatusOK)

                w := ctx.BodyWriter()
                scanner := bufio.NewScanner(f)
                // Augmenter le buffer pour les longues lignes
                scanner.Buffer(make([]byte, 1024*1024), 1024*1024)

                for scanner.Scan() {
                    _, err := w.Write(append(scanner.Bytes(), '\n'))
                    if err != nil {
                        // Le client a coupé la connexion
                        return
                    }
                    // Flush si le writer le supporte
                    if f, ok := w.(http.Flusher); ok {
                        f.Flush()
                    }
                }
            },
        }, nil
    })

    e.Start(":8080")
}
```

## Points clés

**Pourquoi `bufio.Scanner` plutôt que `io.Copy`**
- Contrôle ligne par ligne → flush progressif au client
- Gestion des très longues lignes avec `scanner.Buffer()`

**Flush explicite**
Sans `Flush()`, le serveur bufférise tout avant d'envoyer. Avec des gros fichiers c'est bloquant — appeler `Flush()` après chaque ligne (ou par batch) envoie les données au fur et à mesure.

**Détection déconnexion client**
```go
// Utiliser le context pour détecter si le client part
select {
case <-ctx.Done():
    return
default:
    // continuer
}
```

## Variante : Server-Sent Events (SSE) pour du tail -f

Si tu veux du live streaming type `tail -f` :

```go
ctx.SetHeader("Content-Type", "text/event-stream")
ctx.SetHeader("Cache-Control", "no-cache")
ctx.SetHeader("Connection", "keep-alive")

fmt.Fprintf(w, "data: %s\n\n", scanner.Text())
```

## À éviter
- **Charger le fichier en mémoire** (`os.ReadFile`) — fatal avec des fichiers > RAM
- **`ioutil.ReadAll`** — même problème
- Oublier de fermer le fichier (`defer f.Close()` dans le closure)

__________________________________________

je veux bien une version en SSE avec gestion des errors et des testes sur des grop volume de fichier en local

__________________________________________

Je dois corriger le fichier test — `generateLogFile` est déclarée deux fois et le benchmark est mal écrit :Voici ce qui a été créé :

**`log_stream.go`** — le cœur du projet, avec :
- Handler SSE (`GET /logs/stream`) + handler info (`GET /logs/info`)
- Buffer de lecture 256KB, flush tous les 64 lignes, heartbeat toutes les 15s
- Détection déconnexion client via `ctx.Done()`
- Filtre sous-chaîne côté serveur (`?filter=ERROR`)
- Seek par offset (`?offset=<bytes>`) pour reprendre à mi-fichier
- Gestion explicite des lignes trop longues (`bufio.ErrTooLong`)
- `escapeLine()` pour éviter de briser le protocole SSE avec des `\n` dans les données

**`log_stream_test.go`** — tests complets :
- Tests unitaires : 404, 422 (dossier, offset invalide), fichier vide, filtre, offset, comptage de lignes
- Tests gros volumes : 100MB (toujours actif), 1GB (activé avec `RUN_1GB_TEST=1`)
- Test de déconnexion client mid-stream via `httptest.NewServer` + `context.WithTimeout`
- Benchmarks : `countLines` et stream complet avec et sans filtre sur 10MB

**`cmd/gen/main.go`** — générateur de logs réalistes :
```bash
go run ./cmd/gen -size 500MB -out /tmp/test.log
```

**Pour lancer :**
```bash
# Tests rapides
go test ./... -short

# Tests gros volumes (100MB)
go test ./... -timeout 120s -v -run TestStreamLarge

# 1GB
RUN_1GB_TEST=1 go test ./... -timeout 300s -run TestStreamLargeFile_1GB

# Benchmarks
go test -bench=. -benchmem -benchtime=3x
```

