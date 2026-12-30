package storage

import "context"

// Backend owns Bronze only. Run logs and discovery snapshots stay on the host.
// A failed remote read must never be interpreted as a missing object.
type Backend interface {
	Preflight(context.Context, string) error
	Claim(context.Context, string, string) (func(), error)
	Lookup(context.Context, string, string) (Manifest, bool, []byte, error)
	CheckTelemetry(context.Context, string, string, Digest) (bool, error)
	Commit(context.Context, []byte, []byte, Manifest) error
}

func (s *Store) Preflight(_ context.Context, shard string) error { return s.Prepare(shard) }

func (s *Store) Lookup(_ context.Context, shard, id string) (Manifest, bool, []byte, error) {
	m, ok := s.Manifest(shard, id)
	raw, _ := s.Read(Matches, shard, id)
	return m, ok, raw, nil
}

func (s *Store) CheckTelemetry(_ context.Context, shard, id string, want Digest) (bool, error) {
	return s.Verify(Telemetry, shard, id, want), nil
}

func (s *Store) Commit(_ context.Context, match, telemetry []byte, m Manifest) error {
	return s.Publish(match, telemetry, m)
}
