package telemetry

import (
	"time"

	tracekit "medivhc/tracekit"
)

// Service wraps tracekit for the skeleton: boot/config events go to the ring
// and optional NDJSON directory, and uploads can inspect recent events.
type Service struct {
	tracer *tracekit.Tracer
}

func Init(dir, version string) (*Service, error) {
	t, err := tracekit.Init(tracekit.Config{
		Dir:           dir,
		Capacity:      4096,
		FlushInterval: 200 * time.Millisecond,
	})
	if err != nil {
		return nil, err
	}
	s := &Service{tracer: t}
	s.Event("floweye.boot", tracekit.Str("version", version))
	return s, nil
}

func (s *Service) Event(name string, kv ...tracekit.Field) {
	if s == nil || s.tracer == nil {
		return
	}
	s.tracer.Emit(tracekit.LevelInfo, name, kv...)
}

func (s *Service) Snapshot() []tracekit.Event {
	if s == nil || s.tracer == nil {
		return nil
	}
	return s.tracer.Snapshot()
}

func (s *Service) Stats() tracekit.Stats {
	if s == nil || s.tracer == nil {
		return tracekit.Stats{}
	}
	return s.tracer.Stats()
}

func (s *Service) Close() error {
	if s == nil || s.tracer == nil {
		return nil
	}
	return s.tracer.Close()
}
