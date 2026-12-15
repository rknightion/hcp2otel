package app

import (
	"net/http"

	"github.com/rknightion/hcp2otel/internal/admin"
)

func (s *Service) wiredAdminHandler() http.Handler {
	return admin.NewHandler(admin.Config{
		StatusPageEnabled: s.cfg.Admin.StatusPageEnabled(),
		Clock:             s.clock.Now,
		SnapshotReader:    s.snapshotStore,
		CheckpointReader:  s.checkpoints,
		SchedulerReader:   s.scheduler,
		BudgetReader:      s.budget,
		HealthzHandler:    s.HealthzHandler(),
		ReadyzHandler:     s.ReadyzHandler(),
		RuntimeProvider:   s.adminRuntimeState,
	})
}

func (s *Service) adminRuntimeState() admin.RuntimeState {
	s.mu.Lock()
	started := s.started
	stopping := s.stopping
	stopped := s.stopped
	startedAt := s.startedAt
	s.mu.Unlock()

	listeners := s.Listeners()
	orgs := make([]admin.OrganizationInfo, 0, len(s.cfg.Terraform.Organizations))
	for _, org := range s.cfg.Terraform.Organizations {
		id := org.ID
		if id == "" && s.invCollector != nil {
			id = s.invCollector.ResolvedOrganizationID(org.EffectiveName())
		}
		orgs = append(orgs, admin.OrganizationInfo{
			Name: org.EffectiveName(),
			ID:   id,
		})
	}

	return admin.RuntimeState{
		Version:            s.version,
		InstanceID:         s.resource.ServiceInstanceID,
		ExportMode:         string(s.features.Mode),
		Started:            started,
		Stopping:           stopping,
		Stopped:            stopped,
		StartedAt:          startedAt,
		AdminListen:        listeners.Admin,
		PrometheusListen:   listeners.Prometheus,
		PrometheusEnabled:  s.promServer != nil,
		OTLPMetricsEnabled: s.otlpPipeline != nil && s.otlpPipeline.MetricsEnabled(),
		OTLPLogsEnabled:    s.otlpPipeline != nil && s.otlpPipeline.LogsEnabled(),
		OTLPTracesEnabled:  s.otlpPipeline != nil && s.otlpPipeline.TracesEnabled(),
		Organizations:      orgs,
	}
}
