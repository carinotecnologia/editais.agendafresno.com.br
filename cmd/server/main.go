package main

import (
	"encoding/json"
	"html/template"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/carinotecnologia/editais.agendafresno.com.br/internal/auth"
	"github.com/carinotecnologia/editais.agendafresno.com.br/internal/db"
	"github.com/carinotecnologia/editais.agendafresno.com.br/internal/monitor"
	"github.com/carinotecnologia/editais.agendafresno.com.br/internal/notifier"
)

const (
	defaultTargetURL = "https://5rm.eb.mil.br/index.php/processos-seletivos/processos-seletivos-para-ott-e-stt/processos-seletivos-para-ott-2024/selecao-de-oficiais-tecnicos-temporarios-de-diversas-areas-2026?layout=edit"
	defaultInterval  = 6 * time.Hour
)

type Server struct {
	mon       *monitor.Monitor
	auth      *auth.Service
	tmpl      *template.Template
	syncToken string
}

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	targetURL := os.Getenv("TARGET_URL")
	if targetURL == "" {
		targetURL = defaultTargetURL
	}

	interval := defaultInterval
	if customInterval := os.Getenv("CHECK_INTERVAL"); customInterval != "" {
		if d, err := time.ParseDuration(customInterval); err == nil {
			interval = d
		}
	}

	// Database initialization
	mongoURI := os.Getenv("MONGODB_URI")
	mongoDBName := os.Getenv("MONGODB_DATABASE")
	if mongoDBName == "" {
		mongoDBName = "agendafresno"
	}
	mongoCol := os.Getenv("MONGODB_COLLECTION")
	if mongoCol == "" {
		mongoCol = "editais_monitor"
	}

	store, err := db.NewStore(mongoURI, mongoDBName, mongoCol)
	if err != nil {
		log.Printf("[MAIN] Aviso: falha ao inicializar MongoDB (%v). Continuando sem persistencia.", err)
	}

	// Auth Service initialization
	authSvc := auth.NewService(auth.Config{
		AdminUser:  os.Getenv("ADMIN_USER"),
		AdminPass:  os.Getenv("ADMIN_PASS"),
		AuthSecret: os.Getenv("AUTH_SECRET"),
	})

	// Email Notifier initialization
	defaultTo := os.Getenv("EMAIL_TO")
	notifCfg := notifier.EmailConfig{
		SMTPHost: os.Getenv("SMTP_HOST"),
		SMTPPort: os.Getenv("SMTP_PORT"),
		SMTPUser: os.Getenv("SMTP_USER"),
		SMTPPass: os.Getenv("SMTP_PASS"),
		From:     os.Getenv("EMAIL_FROM"),
		To:       defaultTo,
	}
	if notifCfg.SMTPPort == "" {
		notifCfg.SMTPPort = "587"
	}
	notif := notifier.NewNotifier(notifCfg)
	if notif.IsConfigured() {
		log.Printf("[MAIN] OCI Email Delivery configurado! Sender: %s -> Destino Inicial: %s", notifCfg.From, notifCfg.To)
	}

	mon := monitor.NewMonitor(targetURL, interval, store, notif)
	mon.Start()
	defer mon.Stop()

	funcMap := template.FuncMap{
		"formatTime": func(t time.Time) string {
			if t.IsZero() {
				return "Ainda não checado"
			}
			return t.Format("02/01/2006 às 15:04:05")
		},
	}

	tmplPath := filepath.Join("web", "templates", "index.html")
	tmpl, err := template.New("index.html").Funcs(funcMap).ParseFiles(tmplPath)
	if err != nil {
		log.Fatalf("Erro ao carregar templates: %v", err)
	}

	s := &Server{
		mon:       mon,
		auth:      authSvc,
		tmpl:      tmpl,
		syncToken: os.Getenv("SYNC_TOKEN"),
	}

	mux := http.NewServeMux()

	// Static files
	fs := http.FileServer(http.Dir(filepath.Join("web", "static")))
	mux.Handle("/static/", http.StripPrefix("/static/", fs))

	// Routes
	mux.HandleFunc("/", s.handleIndex)
	mux.HandleFunc("/api/v1/auth/login", s.handleLogin)
	mux.HandleFunc("/api/v1/auth/logout", s.handleLogout)
	mux.HandleFunc("/api/v1/auth/me", s.handleMe)
	mux.HandleFunc("/api/v1/mark-as-read", s.handleMarkAsRead)
	mux.HandleFunc("/api/v1/mark-as-unread", s.handleMarkAsUnread)
	mux.HandleFunc("/api/v1/settings/email", s.handleNotificationEmail)
	mux.HandleFunc("/api/v1/test-email", s.handleTestEmail)
	mux.HandleFunc("/api/v1/sync", s.handleSync)
	mux.HandleFunc("/api/v1/status", s.handleStatusAPI)
	mux.HandleFunc("/api/v1/check-now", s.handleCheckNow)
	mux.HandleFunc("/healthz", s.handleHealthz)

	log.Printf("Starting editais.agendafresno.com.br on port :%s", port)

	if err := http.ListenAndServe(":"+port, mux); err != nil {
		log.Fatalf("Server failed: %v", err)
	}
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	status := s.mon.GetStatus()
	_, isAuth := s.auth.CheckRequestAuth(r)
	status.IsAuthenticated = isAuth

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := s.tmpl.Execute(w, status); err != nil {
		http.Error(w, "Erro ao renderizar template: "+err.Error(), http.StatusInternalServerError)
	}
}

func (s *Server) handleLogin(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Metodo nao permitido", http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Dados invalidos", http.StatusBadRequest)
		return
	}

	token, err := s.auth.Authenticate(req.Username, req.Password)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		json.NewEncoder(w).Encode(map[string]string{"error": "Usuário ou senha incorretos"})
		return
	}

	http.SetCookie(w, &http.Cookie{
		Name:     "editais_auth",
		Value:    token,
		Path:     "/",
		MaxAge:   30 * 24 * 3600,
		HttpOnly: true,
		Secure:   false,
		SameSite: http.SameSiteLaxMode,
	})

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"success":  true,
		"token":    token,
		"username": req.Username,
	})
}

func (s *Server) handleLogout(w http.ResponseWriter, r *http.Request) {
	http.SetCookie(w, &http.Cookie{
		Name:     "editais_auth",
		Value:    "",
		Path:     "/",
		MaxAge:   -1,
		HttpOnly: true,
	})
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]bool{"success": true})
}

func (s *Server) handleMe(w http.ResponseWriter, r *http.Request) {
	user, ok := s.auth.CheckRequestAuth(r)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"authenticated": ok,
		"username":      user,
	})
}

func (s *Server) handleMarkAsRead(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Metodo nao permitido", http.StatusMethodNotAllowed)
		return
	}

	user, ok := s.auth.CheckRequestAuth(r)
	if !ok {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		json.NewEncoder(w).Encode(map[string]string{"error": "Autenticacao necessaria"})
		return
	}

	var req struct {
		ID  string `json:"id"`
		All bool   `json:"all"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)

	if req.All || req.ID == "" {
		if err := s.mon.MarkAllAsRead(user); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	} else {
		if err := s.mon.MarkItemAsRead(req.ID, user); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"success": true,
		"message": "Marcado como lido com sucesso",
	})
}

func (s *Server) handleMarkAsUnread(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Metodo nao permitido", http.StatusMethodNotAllowed)
		return
	}

	user, ok := s.auth.CheckRequestAuth(r)
	if !ok {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		json.NewEncoder(w).Encode(map[string]string{"error": "Autenticacao necessaria"})
		return
	}

	var req struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.ID == "" {
		http.Error(w, "ID obrigatorio", http.StatusBadRequest)
		return
	}

	if err := s.mon.MarkItemAsUnread(req.ID, user); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"success": true,
		"message": "Marcado como não lido com sucesso",
	})
}

func (s *Server) handleNotificationEmail(w http.ResponseWriter, r *http.Request) {
	user, ok := s.auth.CheckRequestAuth(r)
	if !ok {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		json.NewEncoder(w).Encode(map[string]string{"error": "Autenticacao necessaria"})
		return
	}

	if r.Method == http.MethodGet {
		email := s.mon.GetNotificationEmail()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"email": email})
		return
	}

	if r.Method == http.MethodPost {
		var req struct {
			Email string `json:"email"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Email == "" {
			http.Error(w, "Email inválido", http.StatusBadRequest)
			return
		}
		if err := s.mon.SetNotificationEmail(req.Email, user); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"success": true,
			"message": "Email de notificação atualizado com sucesso",
			"email":   req.Email,
		})
		return
	}

	http.Error(w, "Metodo nao permitido", http.StatusMethodNotAllowed)
}

func (s *Server) handleTestEmail(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Metodo nao permitido", http.StatusMethodNotAllowed)
		return
	}

	_, ok := s.auth.CheckRequestAuth(r)
	if !ok {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		json.NewEncoder(w).Encode(map[string]string{"error": "Autenticacao necessaria"})
		return
	}

	var req struct {
		Email string `json:"email"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)

	sentCount, err := s.mon.SendTestEmail(req.Email)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}

	status := s.mon.GetStatus()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"success":           true,
		"message":           "Disparo de teste realizado com sucesso!",
		"sent_count":        sentCount,
		"emails_sent_today": status.EmailsSentToday,
		"daily_limit":       status.DailyEmailLimit,
	})
}

func (s *Server) handleStatusAPI(w http.ResponseWriter, r *http.Request) {
	status := s.mon.GetStatus()
	_, isAuth := s.auth.CheckRequestAuth(r)
	status.IsAuthenticated = isAuth

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	json.NewEncoder(w).Encode(status)
}

func (s *Server) handleSync(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Metodo nao permitido", http.StatusMethodNotAllowed)
		return
	}

	// Autoriza via X-Sync-Token (coletor OCI sa-saopaulo-1) ou sessão admin
	authorized := false
	if s.syncToken != "" && r.Header.Get("X-Sync-Token") == s.syncToken {
		authorized = true
	} else if _, ok := s.auth.CheckRequestAuth(r); ok {
		authorized = true
	}

	if !authorized {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		json.NewEncoder(w).Encode(map[string]string{"error": "Token de sincronizacao invalido"})
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, 5<<20))
	if err != nil || len(body) == 0 {
		http.Error(w, "Corpo HTML vazio ou invalido", http.StatusBadRequest)
		return
	}

	source := r.Header.Get("X-Sync-Source")
	if source == "" {
		source = "coletor Brasil (sa-saopaulo-1)"
	}

	total, newCount, err := s.mon.SyncHTML(string(body), source)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnprocessableEntity)
		json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}

	status := s.mon.GetStatus()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"success":            true,
		"total_items":        total,
		"new_items_detected": newCount,
		"latest_notice_date": status.LatestNoticeDate,
		"unread_count":       status.UnreadCount,
		"emails_sent_today":  status.EmailsSentToday,
	})
}

func (s *Server) handleCheckNow(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost && r.Method != http.MethodGet {
		http.Error(w, "Metodo nao permitido", http.StatusMethodNotAllowed)
		return
	}
	go s.mon.Check()
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	json.NewEncoder(w).Encode(map[string]string{
		"message": "Checagem disparada com sucesso",
	})
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("ok"))
}
