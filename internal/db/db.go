package db

import (
	"context"
	"fmt"
	"log"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type Store struct {
	client     *mongo.Client
	collection *mongo.Collection
	counters   *mongo.Collection
	state      *mongo.Collection
}

type EmailCounter struct {
	Date      string    `bson:"date"`      // Formato YYYY-MM-DD
	Count     int       `bson:"count"`     // Total enviado na data
	Limit     int       `bson:"limit"`     // Limite diário (100)
	UpdatedAt time.Time `bson:"updated_at"`
}

type MonitoredNotice struct {
	ID          string    `bson:"_id"` // Link ou chave única
	Date        string    `bson:"date"`
	Title       string    `bson:"title"`
	Link        string    `bson:"link"`
	FirstSeenAt time.Time `bson:"first_seen_at"`
	Notified    bool      `bson:"notified"`
	NotifiedAt  time.Time `bson:"notified_at,omitempty"`
}

type AppState struct {
	ID            string    `bson:"_id"` // "global_state"
	LastReadID    string    `bson:"last_read_id"`
	LastReadDate  string    `bson:"last_read_date"`
	LastReadTitle string    `bson:"last_read_title"`
	MarkedReadAt  time.Time `bson:"marked_read_at"`
	MarkedByUser  string    `bson:"marked_by_user"`
}

func NewStore(uri, dbName, collectionName string) (*Store, error) {
	if uri == "" {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client, err := mongo.Connect(ctx, options.Client().ApplyURI(uri))
	if err != nil {
		return nil, fmt.Errorf("erro conectando mongo: %w", err)
	}

	if err := client.Ping(ctx, nil); err != nil {
		return nil, fmt.Errorf("erro ping mongo: %w", err)
	}

	database := client.Database(dbName)
	noticesCol := database.Collection(collectionName)
	countersCol := database.Collection(collectionName + "_email_counters")
	stateCol := database.Collection(collectionName + "_state")

	log.Printf("[DB] Conectado ao MongoDB! Database: %s, Collection: %s", dbName, collectionName)

	return &Store{
		client:     client,
		collection: noticesCol,
		counters:   countersCol,
		state:      stateCol,
	}, nil
}

// GetLastReadState retorna qual foi o último comunicado marcado como lido
func (s *Store) GetLastReadState(ctx context.Context) (*AppState, error) {
	if s == nil || s.state == nil {
		return nil, nil
	}
	var state AppState
	err := s.state.FindOne(ctx, bson.M{"_id": "global_state"}).Decode(&state)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return nil, nil
		}
		return nil, err
	}
	return &state, nil
}

// MarkNoticeAsRead marca um comunicado (e todos até ele) como lido
func (s *Store) MarkNoticeAsRead(ctx context.Context, id, date, title, username string) error {
	if s == nil || s.state == nil {
		return nil
	}
	filter := bson.M{"_id": "global_state"}
	update := bson.M{
		"$set": bson.M{
			"last_read_id":    id,
			"last_read_date":  date,
			"last_read_title": title,
			"marked_read_at":  time.Now(),
			"marked_by_user":  username,
		},
	}
	opts := options.Update().SetUpsert(true)
	_, err := s.state.UpdateOne(ctx, filter, update, opts)
	return err
}

// GetEmailCountToday retorna quantidade de emails enviados hoje e o limite (100)
func (s *Store) GetEmailCountToday(ctx context.Context) (int, int, error) {
	if s == nil || s.counters == nil {
		return 0, 100, nil
	}
	today := time.Now().Format("2006-01-02")
	var counter EmailCounter
	err := s.counters.FindOne(ctx, bson.M{"date": today}).Decode(&counter)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return 0, 100, nil
		}
		return 0, 100, err
	}
	return counter.Count, counter.Limit, nil
}

// CanSendEmail verifica se podemos enviar mais email hoje (< 100)
func (s *Store) CanSendEmail(ctx context.Context) (bool, int, error) {
	count, limit, err := s.GetEmailCountToday(ctx)
	if err != nil {
		return false, count, err
	}
	if limit <= 0 {
		limit = 100
	}
	return count < limit, count, nil
}

// IncrementEmailCount incrementa o contador atômico do dia
func (s *Store) IncrementEmailCount(ctx context.Context) (int, error) {
	if s == nil || s.counters == nil {
		return 1, nil
	}
	today := time.Now().Format("2006-01-02")
	filter := bson.M{"date": today}
	update := bson.M{
		"$inc": bson.M{"count": 1},
		"$set": bson.M{"updated_at": time.Now()},
		"$setOnInsert": bson.M{
			"limit": 100,
		},
	}
	opts := options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After)
	var updated EmailCounter
	err := s.counters.FindOneAndUpdate(ctx, filter, update, opts).Decode(&updated)
	if err != nil {
		return 0, err
	}
	return updated.Count, nil
}

// IsNoticeNew verifica se o aviso já existe no banco. Se não existir, retorna true.
func (s *Store) IsNoticeNew(ctx context.Context, key string) (bool, error) {
	if s == nil || s.collection == nil {
		return false, nil
	}
	count, err := s.collection.CountDocuments(ctx, bson.M{"_id": key})
	if err != nil {
		return false, err
	}
	return count == 0, nil
}

// SaveNotice salva um novo aviso no banco
func (s *Store) SaveNotice(ctx context.Context, notice MonitoredNotice) error {
	if s == nil || s.collection == nil {
		return nil
	}
	filter := bson.M{"_id": notice.ID}
	update := bson.M{"$set": notice}
	opts := options.Update().SetUpsert(true)
	_, err := s.collection.UpdateOne(ctx, filter, update, opts)
	return err
}

// MarkNotified atualiza o registro informando que o email foi enviado com sucesso
func (s *Store) MarkNotified(ctx context.Context, key string) error {
	if s == nil || s.collection == nil {
		return nil
	}
	_, err := s.collection.UpdateOne(ctx, bson.M{"_id": key}, bson.M{
		"$set": bson.M{
			"notified":    true,
			"notified_at": time.Now(),
		},
	})
	return err
}

// SeedExistingNotices salva em lote itens existentes para não disparar email repetido em inicialização
func (s *Store) SeedExistingNotices(ctx context.Context, items []MonitoredNotice) error {
	if s == nil || s.collection == nil || len(items) == 0 {
		return nil
	}
	var models []mongo.WriteModel
	for _, it := range items {
		upsert := mongo.NewUpdateOneModel().
			SetFilter(bson.M{"_id": it.ID}).
			SetUpdate(bson.M{
				"$setOnInsert": bson.M{
					"_id":           it.ID,
					"date":          it.Date,
					"title":         it.Title,
					"link":          it.Link,
					"first_seen_at": it.FirstSeenAt,
					"notified":      true,
				},
			}).
			SetUpsert(true)
		models = append(models, upsert)
	}
	_, err := s.collection.BulkWrite(ctx, models)
	return err
}

// ClearLastReadState limpa o estado de lido (marcando todos ou a partir de um item como não lido)
func (s *Store) ClearLastReadState(ctx context.Context, username string) error {
	if s == nil || s.state == nil {
		return nil
	}
	filter := bson.M{"_id": "global_state"}
	update := bson.M{
		"$set": bson.M{
			"last_read_id":    "",
			"last_read_date":  "",
			"last_read_title": "",
			"marked_read_at":  time.Now(),
			"marked_by_user":  username,
		},
	}
	opts := options.Update().SetUpsert(true)
	_, err := s.state.UpdateOne(ctx, filter, update, opts)
	return err
}

// SetLastReadState define explicitamente o estado do último lido
func (s *Store) SetLastReadState(ctx context.Context, id, date, title, username string) error {
	return s.MarkNoticeAsRead(ctx, id, date, title, username)
}

// NotificationSettings armazena configurações configuráveis pelo admin
type NotificationSettings struct {
	ID        string    `bson:"_id"` // "notification_settings"
	EmailTo   string    `bson:"email_to"`
	UpdatedAt time.Time `bson:"updated_at"`
	UpdatedBy string    `bson:"updated_by"`
}

// GetNotificationEmail retorna o email cadastrado pelo admin ou vazio
func (s *Store) GetNotificationEmail(ctx context.Context) (string, error) {
	if s == nil || s.state == nil {
		return "", nil
	}
	var settings NotificationSettings
	err := s.state.FindOne(ctx, bson.M{"_id": "notification_settings"}).Decode(&settings)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return "", nil
		}
		return "", err
	}
	return settings.EmailTo, nil
}

// SetNotificationEmail salva ou atualiza o email de notificação cadastrado pelo admin
func (s *Store) SetNotificationEmail(ctx context.Context, email, username string) error {
	if s == nil || s.state == nil {
		return nil
	}
	filter := bson.M{"_id": "notification_settings"}
	update := bson.M{
		"$set": bson.M{
			"email_to":   email,
			"updated_at": time.Now(),
			"updated_by": username,
		},
	}
	opts := options.Update().SetUpsert(true)
	_, err := s.state.UpdateOne(ctx, filter, update, opts)
	return err
}

// CountNotices retorna quantos avisos já existem salvos na collection
func (s *Store) CountNotices(ctx context.Context) (int64, error) {
	if s == nil || s.collection == nil {
		return 0, nil
	}
	return s.collection.CountDocuments(ctx, bson.M{})
}

// PageSnapshot guarda o último HTML sincronizado com sucesso no banco
type PageSnapshot struct {
	ID        string    `bson:"_id"` // "latest_snapshot"
	HTML      string    `bson:"html"`
	Source    string    `bson:"source"`
	UpdatedAt time.Time `bson:"updated_at"`
}

// SaveSnapshot persiste o último HTML válido coletado do portal
func (s *Store) SaveSnapshot(ctx context.Context, htmlContent, source string) error {
	if s == nil || s.state == nil || htmlContent == "" {
		return nil
	}
	filter := bson.M{"_id": "latest_snapshot"}
	update := bson.M{
		"$set": bson.M{
			"html":       htmlContent,
			"source":     source,
			"updated_at": time.Now(),
		},
	}
	opts := options.Update().SetUpsert(true)
	_, err := s.state.UpdateOne(ctx, filter, update, opts)
	return err
}

// GetSnapshot recupera o último HTML válido salvo no banco
func (s *Store) GetSnapshot(ctx context.Context) (*PageSnapshot, error) {
	if s == nil || s.state == nil {
		return nil, nil
	}
	var snap PageSnapshot
	err := s.state.FindOne(ctx, bson.M{"_id": "latest_snapshot"}).Decode(&snap)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return nil, nil
		}
		return nil, err
	}
	return &snap, nil
}
