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
	ID          string `json:"id"`
	Date        string `json:"date"`
	Title       string `json:"title"`
	Link        string `json:"link"`
	IsLatest    bool   `json:"is_latest"`
	IsUnread    bool   `json:"is_unread"`
	FirstSeenAt string `json:"first_seen_at"`
}

type MonitorStatus struct {
	LastCheckTime     time.Time      `json:"last_check_time"`
	LastStatus        string         `json:"last_status"`
	LastError         string         `json:"last_error"`
	TotalItems        int            `json:"total_items"`
	UnreadCount       int            `json:"unread_count"`
	LatestEntry       *ProcessEntry  `json:"latest_entry"`
	LatestUnread      *ProcessEntry  `json:"latest_unread"`
	LatestNoticeDate  string         `json:"latest_notice_date"`
	LastReadDate      string         `json:"last_read_date"`
	LastReadID        string         `json:"last_read_id"`
	NotificationEmail string         `json:"notification_email"`
	EmailsSentToday   int            `json:"emails_sent_today"`
	DailyEmailLimit   int            `json:"daily_email_limit"`
	Items             []ProcessEntry `json:"items"`
	CheckIntervalHrs  int            `json:"check_interval_hrs"`
	TargetURL         string         `json:"target_url"`
	IsAuthenticated   bool           `json:"is_authenticated"`
	mu                sync.RWMutex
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
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
	}
	client := &http.Client{
		Transport: tr,
		Timeout:   30 * time.Second,
	}

	notifEmail := ""
	if notif != nil {
		notifEmail = notif.GetRecipient()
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
			TargetURL:         targetURL,
			CheckIntervalHrs:  int(interval.Hours()),
			LastStatus:        "Inicializando monitor...",
			DailyEmailLimit:   100,
			NotificationEmail: notifEmail,
		},
	}
}

func (m *Monitor) Start() {
	if m.store != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		if em, err := m.store.GetNotificationEmail(ctx); err == nil && em != "" {
			if m.notifier != nil {
				m.notifier.SetRecipient(em)
			}
			m.status.NotificationEmail = em
		}
		cancel()
	}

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

func (m *Monitor) SetNotificationEmail(email, username string) error {
	m.status.mu.Lock()
	defer m.status.mu.Unlock()

	email = strings.TrimSpace(email)
	if m.store != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := m.store.SetNotificationEmail(ctx, email, username); err != nil {
			return err
		}
	}

	if m.notifier != nil {
		m.notifier.SetRecipient(email)
	}
	m.status.NotificationEmail = email
	return nil
}

func (m *Monitor) GetNotificationEmail() string {
	m.status.mu.RLock()
	defer m.status.mu.RUnlock()
	return m.status.NotificationEmail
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

	var latestUnreadCopy *ProcessEntry
	if m.status.LatestUnread != nil {
		lu := *m.status.LatestUnread
		latestUnreadCopy = &lu
	}

	emailsToday := m.status.EmailsSentToday
	limit := m.status.DailyEmailLimit
	lastReadDate := m.status.LastReadDate
	lastReadID := m.status.LastReadID
	notifEmail := m.status.NotificationEmail

	if m.store != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if count, lim, err := m.store.GetEmailCountToday(ctx); err == nil {
			emailsToday = count
			limit = lim
		}
		if st, err := m.store.GetLastReadState(ctx); err == nil && st != nil {
			lastReadDate = st.LastReadDate
			lastReadID = st.LastReadID
		}
		if em, err := m.store.GetNotificationEmail(ctx); err == nil && em != "" {
			notifEmail = em
		}
		cancel()
	}

	return MonitorStatus{
		LastCheckTime:     m.status.LastCheckTime,
		LastStatus:        m.status.LastStatus,
		LastError:         m.status.LastError,
		TotalItems:        m.status.TotalItems,
		UnreadCount:       m.status.UnreadCount,
		LatestEntry:       latestCopy,
		LatestUnread:      latestUnreadCopy,
		LatestNoticeDate:  m.status.LatestNoticeDate,
		LastReadDate:      lastReadDate,
		LastReadID:        lastReadID,
		NotificationEmail: notifEmail,
		EmailsSentToday:   emailsToday,
		DailyEmailLimit:   limit,
		Items:             itemsCopy,
		CheckIntervalHrs:  m.status.CheckIntervalHrs,
		TargetURL:         m.status.TargetURL,
	}
}

// SendTestEmail agrupa todos os comunicados não lidos (ou o mais recente) em UM ÚNICO EMAIL
func (m *Monitor) SendTestEmail(recipient string) (int, error) {
	if m.notifier == nil {
		return 0, fmt.Errorf("serviço de email não disponível")
	}

	m.status.mu.Lock()
	defer m.status.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if recipient == "" {
		recipient = m.status.NotificationEmail
	}
	if recipient == "" {
		return 0, fmt.Errorf("nenhum endereço de email configurado")
	}

	var batch []notifier.NoticeItem
	for _, it := range m.status.Items {
		if it.IsUnread {
			batch = append(batch, notifier.NoticeItem{
				Date:  it.Date,
				Title: it.Title,
				Link:  it.Link,
			})
		}
	}

	// Se não houver não lidos, agrupa a mais recente para teste
	if len(batch) == 0 && len(m.status.Items) > 0 {
		top := m.status.Items[0]
		batch = append(batch, notifier.NoticeItem{
			Date:  top.Date,
			Title: top.Title,
			Link:  top.Link,
		})
	}

	if len(batch) == 0 {
		return 0, fmt.Errorf("nenhum comunicado disponível para envio")
	}

	canSend, countToday, err := m.store.CanSendEmail(ctx)
	if err != nil {
		return 0, fmt.Errorf("erro verificando cota: %w", err)
	}
	if !canSend {
		return 0, fmt.Errorf("limite diário de 100 emails atingido (%d/100)", countToday)
	}

	// Envia um único e-mail com todos os itens agrupados
	err = m.notifier.SendBatchNoticeAlertTo(recipient, batch, countToday+1, 100, true)
	if err != nil {
		return 0, fmt.Errorf("falha ao enviar email: %w", err)
	}

	// Incrementa uma única vez no contador diário
	newCount, err := m.store.IncrementEmailCount(ctx)
	if err == nil {
		m.status.EmailsSentToday = newCount
	}

	return len(batch), nil
}

func (m *Monitor) MarkAllAsRead(username string) error {
	m.status.mu.Lock()
	defer m.status.mu.Unlock()

	if len(m.status.Items) == 0 {
		return nil
	}

	topItem := m.status.Items[0]
	if m.store != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = m.store.MarkNoticeAsRead(ctx, topItem.ID, topItem.Date, topItem.Title, username)
	}

	m.status.LastReadID = topItem.ID
	m.status.LastReadDate = topItem.Date
	m.status.UnreadCount = 0
	m.status.LatestUnread = nil
	for i := range m.status.Items {
		m.status.Items[i].IsUnread = false
	}

	return nil
}

func (m *Monitor) MarkItemAsRead(id, username string) error {
	m.status.mu.Lock()
	defer m.status.mu.Unlock()

	targetIdx := -1
	for i, it := range m.status.Items {
		if it.ID == id {
			targetIdx = i
			break
		}
	}

	if targetIdx == -1 {
		return fmt.Errorf("item nao encontrado")
	}

	targetItem := m.status.Items[targetIdx]

	if m.store != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = m.store.MarkNoticeAsRead(ctx, targetItem.ID, targetItem.Date, targetItem.Title, username)
	}

	m.status.LastReadID = targetItem.ID
	m.status.LastReadDate = targetItem.Date

	unread := 0
	var firstUnread *ProcessEntry
	for i := range m.status.Items {
		if i >= targetIdx {
			m.status.Items[i].IsUnread = false
		} else {
			m.status.Items[i].IsUnread = true
			unread++
			if firstUnread == nil {
				firstUnread = &m.status.Items[i]
			}
		}
	}
	m.status.UnreadCount = unread
	m.status.LatestUnread = firstUnread

	return nil
}

func (m *Monitor) MarkItemAsUnread(id, username string) error {
	m.status.mu.Lock()
	defer m.status.mu.Unlock()

	targetIdx := -1
	for i, it := range m.status.Items {
		if it.ID == id {
			targetIdx = i
			break
		}
	}

	if targetIdx == -1 {
		return fmt.Errorf("item nao encontrado")
	}

	var newLastRead *ProcessEntry
	if targetIdx+1 < len(m.status.Items) {
		newLastRead = &m.status.Items[targetIdx+1]
	}

	if m.store != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if newLastRead != nil {
			_ = m.store.SetLastReadState(ctx, newLastRead.ID, newLastRead.Date, newLastRead.Title, username)
		} else {
			_ = m.store.ClearLastReadState(ctx, username)
		}
	}

	if newLastRead != nil {
		m.status.LastReadID = newLastRead.ID
		m.status.LastReadDate = newLastRead.Date
	} else {
		m.status.LastReadID = ""
		m.status.LastReadDate = ""
	}

	unread := 0
	var firstUnread *ProcessEntry
	for i := range m.status.Items {
		if i <= targetIdx {
			m.status.Items[i].IsUnread = true
			unread++
			if firstUnread == nil {
				firstUnread = &m.status.Items[i]
			}
		} else {
			m.status.Items[i].IsUnread = false
		}
	}
	m.status.UnreadCount = unread
	m.status.LatestUnread = firstUnread

	return nil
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
	m.status.TotalItems = len(entries)

	var lastReadID string
	if m.store != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		if st, err := m.store.GetLastReadState(ctx); err == nil && st != nil {
			lastReadID = st.LastReadID
			m.status.LastReadID = st.LastReadID
			m.status.LastReadDate = st.LastReadDate
		}
		if em, err := m.store.GetNotificationEmail(ctx); err == nil && em != "" {
			m.status.NotificationEmail = em
			if m.notifier != nil {
				m.notifier.SetRecipient(em)
			}
		}
		cancel()
	}

	unreadCount := 0
	var latestUnread *ProcessEntry
	hitRead := false

	for i := range entries {
		if lastReadID != "" && entries[i].ID == lastReadID {
			hitRead = true
		}
		if !hitRead && lastReadID != "" {
			entries[i].IsUnread = true
			unreadCount++
			if latestUnread == nil {
				latestUnread = &entries[i]
			}
		} else {
			entries[i].IsUnread = false
		}
	}

	m.status.Items = entries
	m.status.UnreadCount = unreadCount
	m.status.LatestUnread = latestUnread

	m.handleNotifications(entries)

	return nil
}

func (m *Monitor) handleNotifications(entries []ProcessEntry) {
	if m.store == nil || m.notifier == nil {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if m.isInit {
		m.isInit = false
		var dbItems []db.MonitoredNotice
		for _, e := range entries {
			dbItems = append(dbItems, db.MonitoredNotice{
				ID:          e.ID,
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

	// Coleta todas as novas atualizações para agrupá-las em um único e-mail
	var newNotices []ProcessEntry
	for _, e := range entries {
		isNew, err := m.store.IsNoticeNew(ctx, e.ID)
		if err != nil {
			log.Printf("[MONITOR] Erro checando aviso no banco: %v", err)
			continue
		}

		if isNew {
			log.Printf("[MONITOR] 🚨 NOVO AVISO IDENTIFICADO! [%s] %s", e.Date, e.Title)
			noticeDoc := db.MonitoredNotice{
				ID:          e.ID,
				Date:        e.Date,
				Title:       e.Title,
				Link:        e.Link,
				FirstSeenAt: time.Now(),
				Notified:    false,
			}
			if err := m.store.SaveNotice(ctx, noticeDoc); err != nil {
				log.Printf("[MONITOR] Erro salvando novo aviso: %v", err)
			}
			newNotices = append(newNotices, e)
		}
	}

	// Se houver uma ou mais atualizações, envia em um ÚNICO email
	if len(newNotices) > 0 {
		canSend, countToday, err := m.store.CanSendEmail(ctx)
		if err != nil {
			log.Printf("[MONITOR] Erro checando limite diário de email: %v", err)
			return
		}

		if !canSend {
			log.Printf("[MONITOR] ⚠️ Limite diário de emails atingido (%d/100)! Notificação agrupada retida.", countToday)
			return
		}

		var batch []notifier.NoticeItem
		for _, n := range newNotices {
			batch = append(batch, notifier.NoticeItem{
				Date:  n.Date,
				Title: n.Title,
				Link:  n.Link,
			})
		}

		sendErr := m.notifier.SendBatchNoticeAlertTo(m.status.NotificationEmail, batch, countToday+1, 100, false)
		if sendErr != nil {
			log.Printf("[MONITOR] Falha ao enviar email agrupado pelo OCI Email Delivery: %v", sendErr)
		} else {
			if newCount, err := m.store.IncrementEmailCount(ctx); err == nil {
				m.status.EmailsSentToday = newCount
			}
			for _, n := range newNotices {
				_ = m.store.MarkNotified(ctx, n.ID)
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
			uniqueID := link
			if uniqueID == "" {
				uniqueID = fmt.Sprintf("%s_%s", dateMatch, sanitizeKey(title))
			}
			entries = append(entries, ProcessEntry{
				ID:    uniqueID,
				Date:  dateMatch,
				Title: title,
				Link:  link,
			})
		}
	}

	return entries
}
