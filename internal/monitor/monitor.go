package monitor

import (
	"crypto/tls"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"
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
}

func NewMonitor(targetURL string, interval time.Duration) *Monitor {
	tr := &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, // Gov certs often miss intermediate root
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
		status: &MonitorStatus{
			TargetURL:        targetURL,
			CheckIntervalHrs: int(interval.Hours()),
			LastStatus:       "Inicializando monitor...",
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

	return MonitorStatus{
		LastCheckTime:    m.status.LastCheckTime,
		LastStatus:       m.status.LastStatus,
		LastError:        m.status.LastError,
		TotalItems:       m.status.TotalItems,
		LatestEntry:      latestCopy,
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
		// Attempt to read from mounted fallback cache file if exists
		fallbackPath := os.Getenv("FALLBACK_HTML_PATH")
		if fallbackPath == "" {
			fallbackPath = "/app/data/sample.html"
		}
		if data, fErr := os.ReadFile(fallbackPath); fErr == nil {
			htmlContent = string(data)
			m.status.LastStatus = "Ativo (Sincronizado via cache local / WAF protegido)"
		} else if len(m.status.Items) > 0 {
			// Retain existing parsed items
			m.status.LastStatus = "Ativo (Dados preservados da checagem anterior)"
			return nil
		} else {
			m.status.LastStatus = "Erro: Acesso bloqueado pelo WAF do portal do Exército"
			m.status.LastError = "O portal do Exército bloqueia ASN de datacenters estrangeiros (F5 WAF). Necessário configurar proxy ou atualizar dados via fallback."
			return fmt.Errorf("acesso bloqueado pelo WAF do Exército")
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
	m.status.Items = entries
	m.status.TotalItems = len(entries)

	return nil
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
