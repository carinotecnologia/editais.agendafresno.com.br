package main

import (
	"context"
	"encoding/json"
	"html/template"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/carinotecnologia/editais.agendafresno.com.br/internal/monitor"
)

type PageData struct {
	Status monitor.MonitorStatus
}

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	targetURL := os.Getenv("TARGET_URL")
	if targetURL == "" {
		targetURL = "https://5rm.eb.mil.br/index.php/processos-seletivos/processos-seletivos-para-ott-e-stt/processos-seletivos-para-ott-2024/selecao-de-oficiais-tecnicos-temporarios-de-diversas-areas-2026?layout=edit"
	}

	intervalHrs := 6
	checkInterval := time.Duration(intervalHrs) * time.Hour

	log.Printf("Starting editais.agendafresno.com.br on port :%s", port)
	log.Printf("Monitoring: %s every %v", targetURL, checkInterval)

	mon := monitor.NewMonitor(targetURL, checkInterval)
	mon.Start()
	defer mon.Stop()

	funcMap := template.FuncMap{
		"formatDateTime": func(t time.Time) string {
			if t.IsZero() {
				return "Aguardando primeira checagem"
			}
			loc, err := time.LoadLocation("America/Sao_Paulo")
			if err == nil {
				t = t.In(loc)
			}
			return t.Format("02/01/2006 às 15:04:05")
		},
	}

	tmpl, err := template.New("").Funcs(funcMap).ParseGlob("web/templates/*.html")
	if err != nil {
		log.Fatalf("Failed to parse templates: %v", err)
	}

	mux := http.NewServeMux()

	// UI Home
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}

		st := mon.GetStatus()
		data := PageData{Status: st}

		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if err := tmpl.ExecuteTemplate(w, "index.html", data); err != nil {
			log.Printf("Template error: %v", err)
			http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		}
	})

	// JSON API
	mux.HandleFunc("/api/v1/status", func(w http.ResponseWriter, r *http.Request) {
		st := mon.GetStatus()
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Access-Control-Allow-Origin", "*")
		json.NewEncoder(w).Encode(st)
	})

	// Force check endpoint
	mux.HandleFunc("/api/v1/check-now", func(w http.ResponseWriter, r *http.Request) {
		go mon.Check()
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"message":"Verificação manual disparada com sucesso"}`))
	})

	// Healthcheck
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status":"ok","app":"editais.agendafresno.com.br"}`))
	})

	// Static files
	fs := http.FileServer(http.Dir("web/static"))
	mux.Handle("/static/", http.StripPrefix("/static/", fs))

	server := &http.Server{
		Addr:         ":" + port,
		Handler:      mux,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	go func() {
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Server error: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	log.Println("Shutting down server...")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		log.Fatalf("Server forced to shutdown: %v", err)
	}
	log.Println("Server exiting")
}
