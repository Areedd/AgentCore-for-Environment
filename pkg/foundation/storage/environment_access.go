package storage

import (
	"context"
	"slices"
)

// EnvironmentRevocationStore saves session-level authorization independently of
// transcript commits. Saving the same revocation twice is safe.
type EnvironmentRevocationStore interface {
	RevokedEnvironments(ctx context.Context, sessionID string) ([]string, error)
	SaveEnvironmentRevocation(ctx context.Context, sessionID, environment string) error
}

func (s *MemoryStore) RevokedEnvironments(ctx context.Context, sessionID string) ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return slices.Clone(s.revocations[sessionID]), nil
}

func (s *MemoryStore) SaveEnvironmentRevocation(ctx context.Context, sessionID, environment string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if !slices.Contains(s.revocations[sessionID], environment) {
		s.revocations[sessionID] = append(s.revocations[sessionID], environment)
	}
	return nil
}

func (s *SQLiteStore) RevokedEnvironments(ctx context.Context, sessionID string) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT environment FROM environment_revocations WHERE session_id = ?`, sessionID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var environments []string
	for rows.Next() {
		var environment string
		if err := rows.Scan(&environment); err != nil {
			return nil, err
		}
		environments = append(environments, environment)
	}
	return environments, rows.Err()
}

func (s *SQLiteStore) SaveEnvironmentRevocation(ctx context.Context, sessionID, environment string) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO environment_revocations (session_id, environment) VALUES (?, ?) ON CONFLICT DO NOTHING`, sessionID, environment)
	return err
}
