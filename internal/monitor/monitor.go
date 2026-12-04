package monitor

import (
	"context"
	"crypto/tls"
	"fmt"
	stdhtml "html"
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
		Proxy:           http.ProxyFromEnvironment,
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

// SyncHTML recebe o HTML coletado por um coletor externo (ex: OCI sa-saopaulo-1) e atualiza o monitor
func (m *Monitor) SyncHTML(htmlContent, source string) (int, int, error) {
	m.status.mu.Lock()
	defer m.status.mu.Unlock()

	if strings.Contains(htmlContent, "Requisição Rejeitada") || !strings.Contains(htmlContent, "ACOMPANHAMENTO DO PROCESSO SELETIVO") {
		return 0, 0, fmt.Errorf("HTML inválido ou bloqueado pelo WAF")
	}

	if source == "" {
		source = "coletor sa-saopaulo-1"
	}

	m.status.LastCheckTime = time.Now()
	m.status.LastStatus = fmt.Sprintf("Sucesso: Sincronizado via %s", source)
	m.status.LastError = ""

	if m.store != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := m.store.SaveSnapshot(ctx, htmlContent, source); err != nil {
			log.Printf("[MONITOR] Aviso ao salvar snapshot no MongoDB: %v", err)
		}
		cancel()
	}

	return m.applyHTML(htmlContent, true)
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

	if htmlContent != "" {
		m.status.LastStatus = "Sucesso: Sincronização direta com o portal do Exército"
		m.status.LastError = ""
		if m.store != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = m.store.SaveSnapshot(ctx, htmlContent, "acesso direto")
			cancel()
		}
		_, _, applyErr := m.applyHTML(htmlContent, true)
		return applyErr
	}

	// Acesso direto bloqueado pelo WAF (ex: IP fora do Brasil).
	// Se já temos dados carregados em memória (ex: via coletor sa-saopaulo-1), mantemos sem sobrescrever!
	if len(m.status.Items) > 0 {
		return nil
	}

	// Na inicialização, tenta restaurar o último snapshot válido salvo no MongoDB
	if m.store != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		snap, sErr := m.store.GetSnapshot(ctx)
		cancel()
		if sErr == nil && snap != nil && snap.HTML != "" {
			m.status.LastStatus = fmt.Sprintf("Ativo (Sincronizado via %s)", snap.Source)
			m.status.LastError = ""
			m.status.LastCheckTime = snap.UpdatedAt
			_, _, applyErr := m.applyHTML(snap.HTML, false)
			return applyErr
		}
	}

	// Último recurso apenas se ainda não houver nenhum snapshot no MongoDB
	fallbackPath := os.Getenv("FALLBACK_HTML_PATH")
	if fallbackPath == "" {
		fallbackPath = "/app/data/sample.html"
	}
	if data, fErr := os.ReadFile(fallbackPath); fErr == nil {
		m.status.LastStatus = "Aguardando sincronização do coletor Brasil (sa-saopaulo-1)"
		m.status.LastError = "Acesso direto bloqueado pelo WAF em us-ashburn-1"
		_, _, applyErr := m.applyHTML(string(data), false)
		return applyErr
	}

	m.status.LastStatus = "Erro: Acesso bloqueado pelo portal do Exército"
	m.status.LastError = "Acesso direto bloqueado pelo WAF; aguardando coletor Brasil."
	return fmt.Errorf("acesso bloqueado")
}

func (m *Monitor) applyHTML(htmlContent string, notify bool) (int, int, error) {
	entries := ParseAcompanhamento(htmlContent)
	if len(entries) == 0 {
		if len(m.status.Items) > 0 {
			return len(m.status.Items), 0, nil
		}
		m.status.LastStatus = "Alerta: Nenhum item extraído da página"
		m.status.LastError = "Estrutura do portal pode ter mudado"
		return 0, 0, fmt.Errorf("nenhum item extraído")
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

	newCount := 0
	if notify {
		newCount = m.handleNotifications(entries)
	}

	return len(entries), newCount, nil
}

func (m *Monitor) handleNotifications(entries []ProcessEntry) int {
	if m.store == nil || m.notifier == nil {
		return 0
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Apenas faz seed silencioso se a collection no MongoDB estiver vazia (primeira execução absoluta)
	existingCount, err := m.store.CountNotices(ctx)
	if err == nil && existingCount == 0 {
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
		return 0
	}
	m.isInit = false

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
			return len(newNotices)
		}

		if !canSend {
			log.Printf("[MONITOR] ⚠️ Limite diário de emails atingido (%d/100)! Notificação agrupada retida.", countToday)
			return len(newNotices)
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

	return len(newNotices)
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
	if len(section) > 120000 {
		section = section[:120000]
	}

	pRegex := regexp.MustCompile(`(?is)<p[^>]*>(.*?)</p>`)
	dateRegex := regexp.MustCompile(`\b(\d{2}/\d{2}/\d{4})\b`)
	hrefRegex := regexp.MustCompile(`(?i)href=["']([^"']+)["']`)
	tagRegex := regexp.MustCompile(`<[^>]+>`)
	spaceRegex := regexp.MustCompile(`\s+`)

	matches := pRegex.FindAllStringSubmatch(section, -1)
	var entries []ProcessEntry

	for _, m := range matches {
		rawParagraph := m[1]

		// Remove tags HTML sem inserir espaço para não quebrar datas divididas por <span> (ex: 04<span>/12/2026</span>)
		plainText := tagRegex.ReplaceAllString(rawParagraph, "")
		plainText = stdhtml.UnescapeString(plainText)
		plainText = strings.ReplaceAll(plainText, "\u00a0", " ")
		plainText = spaceRegex.ReplaceAllString(plainText, " ")
		plainText = strings.TrimSpace(plainText)

		dateMatch := dateRegex.FindString(plainText)
		if dateMatch == "" {
			continue
		}

		title := strings.Replace(plainText, dateMatch, "", 1)
		title = strings.TrimSpace(title)
		title = strings.TrimLeft(title, ": -–")
		title = strings.TrimSpace(title)

		link := ""
		hrefMatches := hrefRegex.FindAllStringSubmatch(rawParagraph, -1)
		for _, hm := range hrefMatches {
			if len(hm) > 1 && hm[1] != "" {
				candidate := hm[1]
				if strings.HasPrefix(candidate, "/") {
					candidate = "https://5rm.eb.mil.br" + candidate
				}
				// Prioriza o primeiro link de PDF/documento
				if link == "" {
					link = candidate
				}
				if strings.HasSuffix(strings.ToLower(candidate), ".pdf") {
					link = candidate
					break
				}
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
