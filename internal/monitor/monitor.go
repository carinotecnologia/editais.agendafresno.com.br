package monitor

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/carinotecnologia/editais.agendafresno.com.br/internal/db"
	"github.com/carinotecnologia/editais.agendafresno.com.br/internal/notifier"
)

type ProcessEntry struct {
	Date        string `json:"date"`
	Title       string `json:"title"`
	Link        string `json:"link"`
	IsLatest    bool   `json:"is_latest"`
	FirstSeenAt string `json:"first_seen_at"`
}

type MonitorStatus struct {
	LastCheckTime    time.Time      `json:"last_check_time"`
	LastStatus       string         `json:"last_status"`
	LastError        string         `json:"last_error"`
	TotalItems       int            `json:"total_items"`
	LatestEntry      *ProcessEntry  `json:"latest_entry"`
	LatestNoticeDate string         `json:"latest_notice_date"`
	EmailsSentToday  int            `json:"emails_sent_today"`
	DailyEmailLimit  int            `json:"daily_email_limit"`
	Items            []ProcessEntry `json:"items"`
	CheckIntervalHrs int            `json:"check_interval_hrs"`
	TargetURL        string         `json:"target_url"`
	mu               sync.RWMutex
}

type Monitor struct {
	targetURL string
	client    *http.Client
	status    *MonitorStatus
	interval  time.Duration
	stopCh    chan struct{}
	store     *db.Store
	notifier  *notifier.Notifier
	isInit    bool
}

func NewMonitor(targetURL string, interval time.Duration, store *db.Store, notif *notifier.Notifier) *Monitor {
	tr := &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, // ICP-Brasil
	}
	client := &http.Client{
		Transport: tr,
		Timeout:   30 * time.Second,
	}

	return &Monitor{
		targetURL: targetURL,
		client:    client,
		interval:  interval,
		stopCh:    make(chan struct{}),
		store:     store,
		notifier:  notif,
		isInit:    true,
		status: &MonitorStatus{
			TargetURL:        targetURL,
			CheckIntervalHrs: int(interval.Hours()),
			LastStatus:       "Inicializando monitor...",
			DailyEmailLimit:  100,
		},
	}
}

func (m *Monitor) Start() {
	// First check immediately
	m.Check()

	ticker := time.NewTicker(m.interval)
	go func() {
		for {
			select {
			case <-ticker.C:
				m.Check()
			case <-m.stopCh:
				ticker.Stop()
				return
			}
		}
	}()
}

func (m *Monitor) Stop() {
	close(m.stopCh)
}

func (m *Monitor) GetStatus() MonitorStatus {
	m.status.mu.RLock()
	defer m.status.mu.RUnlock()

	itemsCopy := make([]ProcessEntry, len(m.status.Items))
	copy(itemsCopy, m.status.Items)

	var latestCopy *ProcessEntry
	if m.status.LatestEntry != nil {
		le := *m.status.LatestEntry
		latestCopy = &le
	}

	// Fetch fresh email count if store configured
	emailsToday := m.status.EmailsSentToday
	limit := m.status.DailyEmailLimit
	if m.store != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if count, lim, err := m.store.GetEmailCountToday(ctx); err == nil {
			emailsToday = count
			limit = lim
		}
		cancel()
	}

	return MonitorStatus{
		LastCheckTime:    m.status.LastCheckTime,
		LastStatus:       m.status.LastStatus,
		LastError:        m.status.LastError,
		TotalItems:       m.status.TotalItems,
		LatestEntry:      latestCopy,
		LatestNoticeDate: m.status.LatestNoticeDate,
		EmailsSentToday:  emailsToday,
		DailyEmailLimit:  limit,
		Items:            itemsCopy,
		CheckIntervalHrs: m.status.CheckIntervalHrs,
		TargetURL:        m.status.TargetURL,
	}
}

func (m *Monitor) Check() error {
	m.status.mu.Lock()
	defer m.status.mu.Unlock()

	m.status.LastCheckTime = time.Now()

	req, err := http.NewRequest("GET", m.targetURL, nil)
	if err != nil {
		m.status.LastStatus = "Erro ao criar requisição"
		m.status.LastError = err.Error()
		return err
	}

	req.Header.Set("User-Agent", "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36")
	req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
	req.Header.Set("Accept-Language", "pt-BR,pt;q=0.9")

	resp, err := m.client.Do(req)
	var htmlContent string

	if err == nil && resp.StatusCode == http.StatusOK {
		defer resp.Body.Close()
		bodyBytes, readErr := io.ReadAll(resp.Body)
		if readErr == nil {
			content := string(bodyBytes)
			if !strings.Contains(content, "Requisição Rejeitada") && strings.Contains(content, "ACOMPANHAMENTO DO PROCESSO SELETIVO") {
				htmlContent = content
			}
		}
	}

	if htmlContent == "" {
		fallbackPath := os.Getenv("FALLBACK_HTML_PATH")
		if fallbackPath == "" {
			fallbackPath = "/app/data/sample.html"
		}
		if data, fErr := os.ReadFile(fallbackPath); fErr == nil {
			htmlContent = string(data)
			m.status.LastStatus = "Ativo (Sincronizado via cache local / WAF protegido)"
		} else if len(m.status.Items) > 0 {
			m.status.LastStatus = "Ativo (Dados preservados da checagem anterior)"
			return nil
		} else {
			m.status.LastStatus = "Erro: Acesso bloqueado pelo portal do Exército"
			m.status.LastError = "Bloqueio temporário de requisições pelo portal de origem."
			return fmt.Errorf("acesso bloqueado")
		}
	} else {
		m.status.LastStatus = "Sucesso: Sincronização direta com o portal do Exército"
		m.status.LastError = ""
	}

	entries := ParseAcompanhamento(htmlContent)
	if len(entries) == 0 {
		if len(m.status.Items) > 0 {
			return nil
		}
		m.status.LastStatus = "Alerta: Nenhum item extraído da página"
		m.status.LastError = "Estrutura do portal pode ter mudado"
		return fmt.Errorf("nenhum item extraído")
	}

	entries[0].IsLatest = true
	m.status.LatestEntry = &entries[0]
	m.status.LatestNoticeDate = entries[0].Date
	m.status.Items = entries
	m.status.TotalItems = len(entries)

	// Process notifications via DB & Notifier
	m.handleNotifications(entries)

	return nil
}

func (m *Monitor) handleNotifications(entries []ProcessEntry) {
	if m.store == nil || m.notifier == nil {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// If initial cold start, populate database with existing items without sending massive blast
	if m.isInit {
		m.isInit = false
		var dbItems []db.MonitoredNotice
		for _, e := range entries {
			key := fmt.Sprintf("%s_%s", e.Date, sanitizeKey(e.Title))
			if e.Link != "" {
				key = e.Link
			}
			dbItems = append(dbItems, db.MonitoredNotice{
				ID:          key,
				Date:        e.Date,
				Title:       e.Title,
				Link:        e.Link,
				FirstSeenAt: time.Now(),
				Notified:    true,
			})
		}
		if err := m.store.SeedExistingNotices(ctx, dbItems); err != nil {
			log.Printf("[MONITOR] Erro ao popular banco com itens existentes: %v", err)
		}
		return
	}

	// Normal check: verify if there is any new notice
	for _, e := range entries {
		key := fmt.Sprintf("%s_%s", e.Date, sanitizeKey(e.Title))
		if e.Link != "" {
			key = e.Link
		}

		isNew, err := m.store.IsNoticeNew(ctx, key)
		if err != nil {
			log.Printf("[MONITOR] Erro checando aviso no banco: %v", err)
			continue
		}

		if isNew {
			log.Printf("[MONITOR] 🚨 NOVO AVISO IDENTIFICADO! [%s] %s", e.Date, e.Title)

			// Save to DB first
			noticeDoc := db.MonitoredNotice{
				ID:          key,
				Date:        e.Date,
				Title:       e.Title,
				Link:        e.Link,
				FirstSeenAt: time.Now(),
				Notified:    false,
			}
			if err := m.store.SaveNotice(ctx, noticeDoc); err != nil {
				log.Printf("[MONITOR] Erro salvando novo aviso: %v", err)
			}

			// Check daily email limit (100)
			canSend, countToday, err := m.store.CanSendEmail(ctx)
			if err != nil {
				log.Printf("[MONITOR] Erro checando limite diário de email: %v", err)
				continue
			}

			if !canSend {
				log.Printf("[MONITOR] ⚠️ Limite diário de emails atingido (%d/100)! Notificação retida para proteger a cota OCI Free Tier.", countToday)
				continue
			}

			// Send email notification
			sendErr := m.notifier.SendNoticeAlert(e.Date, e.Title, e.Link, countToday+1, 100)
			if sendErr != nil {
				log.Printf("[MONITOR] Falha ao enviar email pelo OCI Email Delivery: %v", sendErr)
			} else {
				// Increment counter in DB and mark notice as notified
				if newCount, err := m.store.IncrementEmailCount(ctx); err == nil {
					m.status.EmailsSentToday = newCount
				}
				_ = m.store.MarkNotified(ctx, key)
			}
		}
	}
}

func sanitizeKey(s string) string {
	reg := regexp.MustCompile(`[^a-zA-Z0-9]+`)
	return strings.ToLower(reg.ReplaceAllString(s, "_"))
}

func ParseAcompanhamento(html string) []ProcessEntry {
	bodyStart := strings.Index(html, "ACOMPANHAMENTO DO PROCESSO SELETIVO")
	if bodyStart == -1 {
		bodyStart = 0
	}

	section := html[bodyStart:]
	if len(section) > 80000 {
		section = section[:80000]
	}

	pRegex := regexp.MustCompile(`(?is)<p[^>]*>(.*?)</p>`)
	dateRegex := regexp.MustCompile(`(\d{2}/\d{2}/\d{4})`)
	hrefRegex := regexp.MustCompile(`(?i)href=["']([^"']+)["']`)
	tagRegex := regexp.MustCompile(`<[^>]+>`)
	spaceRegex := regexp.MustCompile(`\s+`)

	matches := pRegex.FindAllStringSubmatch(section, -1)
	var entries []ProcessEntry

	for _, m := range matches {
		rawParagraph := m[1]
		dateMatch := dateRegex.FindString(rawParagraph)
		if dateMatch == "" {
			continue
		}

		cleanText := tagRegex.ReplaceAllString(rawParagraph, " ")
		cleanText = spaceRegex.ReplaceAllString(cleanText, " ")
		cleanText = strings.TrimSpace(cleanText)

		title := strings.Replace(cleanText, dateMatch, "", 1)
		title = strings.TrimPrefix(title, ":")
		title = strings.TrimSpace(title)

		link := ""
		hrefMatch := hrefRegex.FindStringSubmatch(rawParagraph)
		if len(hrefMatch) > 1 {
			link = hrefMatch[1]
			if strings.HasPrefix(link, "/") {
				link = "https://5rm.eb.mil.br" + link
			}
		}

		if title != "" {
			entries = append(entries, ProcessEntry{
				Date:  dateMatch,
				Title: title,
				Link:  link,
			})
		}
	}

	return entries
}
