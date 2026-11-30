package notifier

import (
	"crypto/tls"
	"fmt"
	"log"
	"net/smtp"
	"strings"
	"sync"
)

type NoticeItem struct {
	Date  string
	Title string
	Link  string
}

type EmailConfig struct {
	SMTPHost string
	SMTPPort string
	SMTPUser string
	SMTPPass string
	From     string
	To       string
}

type Notifier struct {
	cfg EmailConfig
	mu  sync.RWMutex
}

func NewNotifier(cfg EmailConfig) *Notifier {
	return &Notifier{cfg: cfg}
}

func (n *Notifier) SetRecipient(to string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.cfg.To = to
}

func (n *Notifier) GetRecipient() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.cfg.To
}

func (n *Notifier) IsConfigured() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.cfg.SMTPHost != "" && n.cfg.SMTPUser != "" && n.cfg.SMTPPass != "" && n.cfg.From != "" && n.cfg.To != ""
}

// SendNoticeAlert envia um comunicado único
func (n *Notifier) SendNoticeAlert(date, title, link string, emailCountToday, limit int) error {
	items := []NoticeItem{
		{Date: date, Title: title, Link: link},
	}
	return n.SendBatchNoticeAlertTo(n.GetRecipient(), items, emailCountToday, limit, false)
}

// SendBatchNoticeAlertTo agrupa múltiplos comunicados em uma única mensagem de email
func (n *Notifier) SendBatchNoticeAlertTo(recipient string, items []NoticeItem, emailCountToday, limit int, isTest bool) error {
	if len(items) == 0 {
		return nil
	}

	n.mu.RLock()
	cfg := n.cfg
	n.mu.RUnlock()

	if recipient == "" {
		recipient = cfg.To
	}

	if cfg.SMTPHost == "" || cfg.SMTPUser == "" || cfg.SMTPPass == "" || cfg.From == "" || recipient == "" {
		log.Printf("[NOTIFIER] Email não configurado completamente. Destinatário: '%s'", recipient)
		return fmt.Errorf("configuração SMTP incompleta ou destinatário não informado")
	}

	prefix := "📢 [Edital Exército 5ª RM]"
	if isTest {
		prefix = "🧪 [TESTE • Edital Exército 5ª RM]"
	}

	var subject string
	if len(items) == 1 {
		subject = fmt.Sprintf("%s Nova Atualização (%s)", prefix, items[0].Date)
	} else {
		subject = fmt.Sprintf("%s %d Novas Atualizações Identificadas (%s)", prefix, len(items), items[0].Date)
	}

	var bodyBuilder strings.Builder

	if isTest {
		bodyBuilder.WriteString("🚨 NOTA: Este é um DISPARO DE TESTE solicitado pelo administrador.\n\n")
	}

	if len(items) == 1 {
		bodyBuilder.WriteString("Foi identificada 1 nova atualização no Processo Seletivo do Exército (5ª RM):\n\n")
	} else {
		bodyBuilder.WriteString(fmt.Sprintf("Foram identificadas %d novas atualizações agrupadas no Processo Seletivo do Exército (5ª RM):\n\n", len(items)))
	}

	for i, it := range items {
		bodyBuilder.WriteString(fmt.Sprintf("-----------------------------------------------------------\n"))
		bodyBuilder.WriteString(fmt.Sprintf("Item #%d • Publicado em: %s\n", i+1, it.Date))
		bodyBuilder.WriteString(fmt.Sprintf("📄 Título: %s\n", it.Title))
		if it.Link != "" {
			bodyBuilder.WriteString(fmt.Sprintf("🔗 Link Oficial: %s\n", it.Link))
		} else {
			bodyBuilder.WriteString("🔗 Link Oficial: (Não informado no edital)\n")
		}
	}
	bodyBuilder.WriteString("-----------------------------------------------------------\n\n")
	bodyBuilder.WriteString("Acompanhe o histórico completo em: https://editais.agendafresno.com.br\n")
	bodyBuilder.WriteString(fmt.Sprintf("Contador Diário de Envios: %d/%d (OCI Email Delivery Free Tier)\n", emailCountToday, limit))
	bodyBuilder.WriteString(fmt.Sprintf("Destinatário: %s\n", recipient))

	body := bodyBuilder.String()

	// Build MIME message
	headers := make(map[string]string)
	headers["From"] = fmt.Sprintf("Monitor de Editais <%s>", cfg.From)
	headers["To"] = recipient
	headers["Subject"] = subject
	headers["MIME-Version"] = "1.0"
	headers["Content-Type"] = "text/plain; charset=UTF-8"

	var msg strings.Builder
	for k, v := range headers {
		msg.WriteString(fmt.Sprintf("%s: %s\r\n", k, v))
	}
	msg.WriteString("\r\n" + body)

	addr := fmt.Sprintf("%s:%s", cfg.SMTPHost, cfg.SMTPPort)
	auth := smtp.PlainAuth("", cfg.SMTPUser, cfg.SMTPPass, cfg.SMTPHost)

	c, err := smtp.Dial(addr)
	if err != nil {
		return fmt.Errorf("falha ao conectar smtp (%s): %w", addr, err)
	}
	defer c.Close()

	tlsConfig := &tls.Config{
		ServerName: cfg.SMTPHost,
	}

	if ok, _ := c.Extension("STARTTLS"); ok {
		if err = c.StartTLS(tlsConfig); err != nil {
			return fmt.Errorf("falha no StartTLS: %w", err)
		}
	}

	if err = c.Auth(auth); err != nil {
		return fmt.Errorf("falha na autenticacao smtp: %w", err)
	}

	if err = c.Mail(cfg.From); err != nil {
		return fmt.Errorf("falha no sender: %w", err)
	}

	if err = c.Rcpt(recipient); err != nil {
		return fmt.Errorf("falha no destinatario: %w", err)
	}

	w, err := c.Data()
	if err != nil {
		return fmt.Errorf("falha ao abrir stream de dados: %w", err)
	}

	_, err = w.Write([]byte(msg.String()))
	if err != nil {
		return fmt.Errorf("falha ao escrever mensagem: %w", err)
	}

	err = w.Close()
	if err != nil {
		return fmt.Errorf("falha ao fechar stream de envio: %w", err)
	}

	_ = c.Quit()

	log.Printf("[NOTIFIER] Email agrupado (%d itens) enviado com sucesso para %s! (Total hoje: %d/%d, Teste: %v)",
		len(items), recipient, emailCountToday, limit, isTest)
	return nil
}
