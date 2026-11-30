package notifier

import (
	"crypto/tls"
	"fmt"
	"log"
	"net/smtp"
	"strings"
	"sync"
)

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

func (n *Notifier) SendNoticeAlert(date, title, link string, emailCountToday, limit int) error {
	return n.SendNoticeAlertTo(n.GetRecipient(), date, title, link, emailCountToday, limit, false)
}

func (n *Notifier) SendNoticeAlertTo(recipient, date, title, link string, emailCountToday, limit int, isTest bool) error {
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
	subject := fmt.Sprintf("%s Nova Atualização (%s)", prefix, date)
	
	testNotice := ""
	if isTest {
		testNotice = "\n🚨 NOTA: Este é um DISPARO DE TESTE solicitado pelo administrador.\n"
	}

	body := fmt.Sprintf(`Novo comunicado no Processo Seletivo do Exército (5ª RM):
%s
📅 Data da Publicação: %s
📄 Título: %s
🔗 Link Oficial: %s

-----------------------------------------------------------
Painel de Acompanhamento: https://editais.agendafresno.com.br
Contador Diário de Envios: %d/%d (OCI Email Delivery Free Tier)
Destinatário: %s
-----------------------------------------------------------
Notificação gerada automaticamente pelo Monitor de Editais.
`, testNotice, date, title, link, emailCountToday, limit, recipient)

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

	err = c.Quit()
	if err != nil {
		log.Printf("[NOTIFIER] Aviso ao encerrar conexao SMTP: %v", err)
	}

	log.Printf("[NOTIFIER] Email enviado com sucesso para %s! (Total hoje: %d/%d, Teste: %v)", recipient, emailCountToday, limit, isTest)
	return nil
}
