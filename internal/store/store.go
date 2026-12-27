package store

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/devops-sprint/opsboard/internal/pgwire"
)

var ErrNotFound = errors.New("item not found")

// Item represents an operational event or deployment note shown on OpsBoard.
type Item struct {
	ID        int64     `json:"id"`
	Title     string    `json:"title"`
	Severity  string    `json:"severity"`
	CreatedBy string    `json:"created_by"`
	CreatedAt time.Time `json:"created_at"`
}

// Store abstracts item persistence across PostgreSQL and fallback in-memory storage.
type Store interface {
	Backend() string
	Ping(ctx context.Context) error
	List(ctx context.Context) ([]Item, error)
	Create(ctx context.Context, title, severity, podName string) (Item, error)
	Delete(ctx context.Context, id int64) error
	Close() error
}

// --- In-Memory Store (Used when DATABASE_URL is unset for local/CI smoke testing) ---

type MemoryStore struct {
	mu     sync.RWMutex
	nextID int64
	items  []Item
}

func NewMemoryStore(podName string) *MemoryStore {
	return &MemoryStore{
		nextID: 2,
		items: []Item{
			{
				ID:        1,
				Title:     "Initial cluster health check ready (in-memory mode)",
				Severity:  "info",
				CreatedBy: podName,
				CreatedAt: time.Now().UTC().Truncate(time.Second),
			},
		},
	}
}

func (m *MemoryStore) Backend() string              { return "memory" }
func (m *MemoryStore) Ping(_ context.Context) error { return nil }
func (m *MemoryStore) Close() error                 { return nil }

func (m *MemoryStore) List(_ context.Context) ([]Item, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]Item, len(m.items))
	for i := range m.items {
		out[i] = m.items[len(m.items)-1-i]
	}
	return out, nil
}

func (m *MemoryStore) Create(_ context.Context, title, severity, podName string) (Item, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	it := Item{
		ID:        m.nextID,
		Title:     title,
		Severity:  severity,
		CreatedBy: podName,
		CreatedAt: time.Now().UTC().Truncate(time.Second),
	}
	m.nextID++
	m.items = append(m.items, it)
	return it, nil
}

func (m *MemoryStore) Delete(_ context.Context, id int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, it := range m.items {
		if it.ID == id {
			m.items = append(m.items[:i], m.items[i+1:]...)
			return nil
		}
	}
	return ErrNotFound
}

// --- PostgreSQL Store (Used in Kubernetes against StatefulSet/postgres) ---

type PostgresStore struct {
	pg *pgwire.Client
}

func NewPostgresStore(ctx context.Context, dsn string) (*PostgresStore, error) {
	client, err := pgwire.NewClient(dsn)
	if err != nil {
		return nil, err
	}
	s := &PostgresStore{pg: client}
	if err := s.migrate(ctx); err != nil {
		_ = client.Close()
		return nil, err
	}
	return s, nil
}

func (p *PostgresStore) Backend() string                  { return "postgresql" }
func (p *PostgresStore) Ping(ctx context.Context) error   { return p.pg.Ping(ctx) }
func (p *PostgresStore) Close() error                     { return p.pg.Close() }

func (p *PostgresStore) migrate(ctx context.Context) error {
	const schema = `
CREATE TABLE IF NOT EXISTS ops_items (
    id BIGSERIAL PRIMARY KEY,
    title TEXT NOT NULL,
    severity TEXT NOT NULL DEFAULT 'info',
    created_by TEXT NOT NULL DEFAULT 'unknown',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);`
	return p.pg.Exec(ctx, schema)
}

func (p *PostgresStore) List(ctx context.Context) ([]Item, error) {
	const q = `SELECT id, title, severity, created_by, EXTRACT(EPOCH FROM created_at)::BIGINT FROM ops_items ORDER BY id DESC LIMIT 100;`
	rows, err := p.pg.Query(ctx, q)
	if err != nil {
		return nil, err
	}
	out := make([]Item, 0, len(rows))
	for _, r := range rows {
		if len(r) < 5 {
			continue
		}
		id, _ := strconv.ParseInt(r[0], 10, 64)
		sec, _ := strconv.ParseInt(r[4], 10, 64)
		out = append(out, Item{
			ID:        id,
			Title:     r[1],
			Severity:  r[2],
			CreatedBy: r[3],
			CreatedAt: time.Unix(sec, 0).UTC(),
		})
	}
	return out, nil
}

func (p *PostgresStore) Create(ctx context.Context, title, severity, podName string) (Item, error) {
	q := fmt.Sprintf(
		"INSERT INTO ops_items (title, severity, created_by) VALUES (%s, %s, %s) RETURNING id, EXTRACT(EPOCH FROM created_at)::BIGINT;",
		pgwire.QuoteLiteral(title),
		pgwire.QuoteLiteral(severity),
		pgwire.QuoteLiteral(podName),
	)
	rows, err := p.pg.Query(ctx, q)
	if err != nil {
		return Item{}, err
	}
	if len(rows) == 0 || len(rows[0]) < 2 {
		return Item{}, errors.New("insert returned no row")
	}
	id, _ := strconv.ParseInt(rows[0][0], 10, 64)
	sec, _ := strconv.ParseInt(rows[0][1], 10, 64)
	return Item{
		ID:        id,
		Title:     title,
		Severity:  severity,
		CreatedBy: podName,
		CreatedAt: time.Unix(sec, 0).UTC(),
	}, nil
}

func (p *PostgresStore) Delete(ctx context.Context, id int64) error {
	q := fmt.Sprintf("DELETE FROM ops_items WHERE id = %d RETURNING id;", id)
	rows, err := p.pg.Query(ctx, q)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return ErrNotFound
	}
	return nil
}
