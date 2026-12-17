package config_test

import (
	"maps"
	"strings"
	"testing"

	"github.com/rknightion/hcp2otel/internal/config"
)

const resourceAttributesBaseYAML = `
terraform:
  organizations:
    - name: example
      token_env: TOK
otlp:
  endpoint: https://collector.example:4318
`

func TestLoadBytes_ResourceAttributes(t *testing.T) {
	for _, tc := range []struct {
		name, env, yaml string
		want            map[string]string
		wantErr         string
	}{
		{name: "yaml", yaml: "  resource_attributes: {team: platform}\n", want: map[string]string{"team": "platform"}},
		{name: "env decoded", env: "team=platform%20one, k8s.namespace.name=tools", want: map[string]string{"team": "platform one", "k8s.namespace.name": "tools"}},
		{name: "yaml wins per key", env: "team=env,region=west", yaml: "  resource_attributes: {team: yaml}\n", want: map[string]string{"team": "yaml", "region": "west"}},
		{name: "reserved env keys ignored", env: "service.name=other,service.version=9,service.instance.id=x,service.namespace=tools", want: map[string]string{"service.namespace": "tools"}},
		{name: "malformed env", env: "team", wantErr: "OTEL_RESOURCE_ATTRIBUTES"},
		{name: "malformed env ignored when OTLP is off", env: "team", yaml: "  enabled: false\nprometheus: {enabled: true}\n"},
		{name: "reserved yaml key", yaml: "  resource_attributes: {service.name: other}\n", wantErr: "service.name"},
		{name: "empty value", yaml: "  resource_attributes: {team: \"\"}\n", wantErr: "must not be empty"},
		{name: "bad key", yaml: "  resource_attributes: {\"bad key\": x}\n", wantErr: "invalid attribute name"},
		{name: "control characters", env: "team=a%0Ab", wantErr: "control characters"},
		{name: "long value", yaml: "  resource_attributes: {team: " + strings.Repeat("x", 256) + "}\n", wantErr: "longer than"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := map[string]string{"TOK": "tok"}
			if tc.env != "" {
				env["OTEL_RESOURCE_ATTRIBUTES"] = tc.env
			}
			cfg, err := config.LoadBytes([]byte(resourceAttributesBaseYAML+tc.yaml), baseOpts(env, nil))
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("error = %v, want it to contain %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("LoadBytes: %v", err)
			}
			if !maps.Equal(cfg.OTLP.ResourceAttributes, tc.want) {
				t.Errorf("resource attributes = %v, want %v", cfg.OTLP.ResourceAttributes, tc.want)
			}
		})
	}
}
