package notifier

import (
	"crypto/tls"
	"fmt"
	"log"
	"net/smtp"
	"strings"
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
}

func NewNotifier(cfg EmailConfig) *Notifier {
	return &Notifier{cfg: cfg}
}

func (n *Notifier) IsConfigured() bool {
	return n.cfg.SMTPHost != "" && n.cfg.SMTPUser != "" && n.cfg.SMTPPass != "" && n.cfg.From != "" && n.cfg.To != ""
}

func (n *Notifier) SendNoticeAlert(date, title, link string, emailCountToday, limit int) error {
	if !n.IsConfigured() {
		log.Printf("[NOTIFIER] Email não configurado (host/user/pass vazio). Notificação ignorada.")
		return nil
	}

	subject := fmt.Sprintf("📢 [Edital Exército 5ª RM] Nova Atualização (%s)", date)
	
	body := fmt.Sprintf(`Novo comunicado publicado no Processo Seletivo do Exército (5ª RM):

📅 Data da Publicação: %s
📄 Título: %s
🔗 Link Oficial: %s

-----------------------------------------------------------
Painel de Acompanhamento: https://editais.agendafresno.com.br
Contador Diário de Envios: %d/%d (OCI Email Delivery Free Tier)
-----------------------------------------------------------
Notificação gerada automaticamente pelo Monitor de Editais.
`, date, title, link, emailCountToday, limit)

	// Build MIME message
	headers := make(map[string]string)
	headers["From"] = fmt.Sprintf("Monitor de Editais <%s>", n.cfg.From)
	headers["To"] = n.cfg.To
	headers["Subject"] = subject
	headers["MIME-Version"] = "1.0"
	headers["Content-Type"] = "text/plain; charset=UTF-8"

	var msg strings.Builder
	for k, v := range headers {
		msg.WriteString(fmt.Sprintf("%s: %s\r\n", k, v))
	}
	msg.WriteString("\r\n" + body)

	addr := fmt.Sprintf("%s:%s", n.cfg.SMTPHost, n.cfg.SMTPPort)
	auth := smtp.PlainAuth("", n.cfg.SMTPUser, n.cfg.SMTPPass, n.cfg.SMTPHost)

	// OCI Email Delivery uses STARTTLS on port 587 or 25
	c, err := smtp.Dial(addr)
	if err != nil {
		return fmt.Errorf("falha ao conectar smtp (%s): %w", addr, err)
	}
	defer c.Close()

	tlsConfig := &tls.Config{
		ServerName: n.cfg.SMTPHost,
	}

	if ok, _ := c.Extension("STARTTLS"); ok {
		if err = c.StartTLS(tlsConfig); err != nil {
			return fmt.Errorf("falha no StartTLS: %w", err)
		}
	}

	if err = c.Auth(auth); err != nil {
		return fmt.Errorf("falha na autenticacao smtp: %w", err)
	}

	if err = c.Mail(n.cfg.From); err != nil {
		return fmt.Errorf("falha no sender: %w", err)
	}

	if err = c.Rcpt(n.cfg.To); err != nil {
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

	log.Printf("[NOTIFIER] Email enviado com sucesso para %s! (Total hoje: %d/%d)", n.cfg.To, emailCountToday, limit)
	return nil
}
