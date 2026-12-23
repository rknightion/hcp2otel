package telemetry

import (
	"fmt"
	"strconv"
	"strings"
)

// RenderMarkdownReference generates the Markdown metric reference directly from
// the validated catalogue definitions, including OTLP names, Prometheus
// translations, units, dimensions, availability, sensitivity, default
// collectors and a reference series budget.
func (c *Catalogue) RenderMarkdownReference() (string, error) {
	var b strings.Builder

	b.WriteString("---\nkind: reference\nreader: operator\n---\n\n")
	b.WriteString("<!-- Code generated from the service catalogue. DO NOT EDIT. -->\n")
	b.WriteString("<!-- Regenerate with: UPDATE_DOCS=1 go test ./internal/telemetry -run TestMetricReferenceUpToDate -->\n\n")
	b.WriteString("# Metric Reference\n\n")
	b.WriteString("This reference lists the metric families in the service catalogue, including opt-in families.\n")
	b.WriteString("OTLP push and Prometheus pull expose the same observations; do not ingest both copies into the same backend without filtering.\n\n")

	b.WriteString("## Resource identity\n\n")
	b.WriteString("| OTLP attribute | Prometheus label | Value |\n")
	b.WriteString("| --- | --- | --- |\n")
	b.WriteString("| `service.name` | `service_name` | Fixed `hcp2otel` |\n")
	b.WriteString("| `service.version` | `service_version` | Build version (`dev` when unset) |\n")
	b.WriteString("| `service.instance.id` | `service_instance_id` | Unique RFC 4122 UUID v4 per process |\n\n")

	b.WriteString("## Scoping, cardinality and privacy rules\n\n")
	b.WriteString("- Each observation carries `scope` (`organization`, `project`, `workspace`, or `global`). Non-global observations also carry `hcp.organization.id`. Global observations carry no organisation, project or workspace ID. Filter to one `scope` before summing to avoid double-counting rollups.\n")
	fmt.Fprintf(&b, "- Workspace-scoped series admit the first %d visible workspace IDs per organization by default (configurable down to 0) in deterministic `SHA-256(org_id || 0x00 || workspace_id)` order. Organization and project rollups always stay complete, and overflow is reported via `hcp2otel.cardinality.excluded`.\n", DefaultWorkspaceLimit)
	b.WriteString("- The family details list the allowed scopes and bucket boundaries for each histogram. Collection and HTTP request duration can use `global` scope while the organisation ID is unknown.\n")
	b.WriteString("- Only the two inventory info gauges carry display names. They expose one current name per ID by default. Names retain spaces and Unicode, drop control characters and stop at 128 UTF-8 bytes. Disable `signals.names.metrics` if your naming scheme includes sensitive information.\n")
	b.WriteString("- Module metrics use registry coordinates and versions. `signals.module_usage.limit` bounds their distinct pairs per organisation. Usage beyond that limit counts towards `other`.\n")
	b.WriteString("- Keep run IDs, actor IDs, free text, URLs, arbitrary tags, token identifiers, emails, IPs and raw payloads off metrics.\n")
	b.WriteString("- Prometheus names translate dots to underscores and append conventional unit (`_seconds`, etc.) and `_total` counter suffixes at most once. Histograms emit `_bucket`, `_sum` and `_count` series.\n\n")

	b.WriteString("## Catalogue summary\n\n")
	b.WriteString("| OTLP name | Prometheus family | Type | Unit | Scopes | Collector | Default | Sensitivity | Availability |\n")
	b.WriteString("| --- | --- | --- | --- | --- | --- | --- | --- | --- |\n")

	for _, inst := range c.order {
		tr := c.translations[inst.Name]
		scopes := joinScopes(inst.AllowedScopes)
		unit := inst.Unit
		if unit == "" {
			unit = "-"
		} else {
			unit = "`" + unit + "`"
		}
		fmt.Fprintf(
			&b,
			"| `%s` | `%s` | %s | %s | %s | `%s` | %s | %s | %s |\n",
			inst.Name,
			tr.FamilyName,
			inst.Kind,
			unit,
			scopes,
			inst.Collector,
			inst.Default,
			inst.Sensitivity,
			escapeTableCell(inst.Availability),
		)
	}

	b.WriteString("\n## Family details\n")
	for _, inst := range c.order {
		tr := c.translations[inst.Name]
		fmt.Fprintf(&b, "\n### `%s`\n\n", inst.Name)
		fmt.Fprintf(&b, "%s\n\n", inst.Description)
		fmt.Fprintf(&b, "- **Prometheus family**: `%s` (series: %s)\n", tr.FamilyName, formatCodeList(tr.SeriesNames))
		fmt.Fprintf(&b, "- **Type and unit**: `%s`, unit `%s`\n", inst.Kind, inst.Unit)
		fmt.Fprintf(&b, "- **Allowed scopes**: %s\n", joinScopes(inst.AllowedScopes))
		fmt.Fprintf(&b, "- **Collector**: `%s` (%s)\n", inst.Collector, inst.Default)
		fmt.Fprintf(&b, "- **Sensitivity**: `%s`\n", inst.Sensitivity)
		fmt.Fprintf(&b, "- **Availability**: %s\n", inst.Availability)
		if inst.Kind == KindHistogram {
			fmt.Fprintf(&b, "- **Buckets (`s`)**: %s (`%d` Prometheus series per label set including `+Inf`, `_sum` and `_count`)\n", formatFloats(inst.Buckets), inst.PrometheusSeriesPerPoint())
		}
		if len(inst.Dimensions) == 0 {
			b.WriteString("- **Extra dimensions**: none (structural scope and entity IDs only)\n")
		} else {
			b.WriteString("- **Extra dimensions**:\n")
			for _, d := range inst.Dimensions {
				promLabel := tr.LabelMap[d.Key]
				switch d.Kind {
				case DimensionEnum:
					fmt.Fprintf(&b, "  - `%s` (Prometheus: `%s`): %s Allowed values: %s.\n", d.Key, promLabel, d.Description, formatCodeList(d.AllowedValues))
				case DimensionBoundedEntity:
					fmt.Fprintf(&b, "  - `%s` (Prometheus: `%s`): %s Bounded entity (`%s`).\n", d.Key, promLabel, d.Description, d.CardinalityClass)
				}
			}
		}
	}

	b.WriteString("\n## Reference series budget\n\n")
	profile := DefaultBudgetProfile()
	report, err := c.EstimateSeries(profile)
	if err != nil {
		return "", err
	}
	fmt.Fprintf(
		&b,
		"This upper bound covers the default families listed below for %d organisation, %d projects, %d admitted workspaces, %d agent pools and %d admitted module and version pairs plus overflow. A rename replaces the current info series. Historical series can remain in your backend until retention expires.\n\n",
		profile.Organizations,
		profile.ProjectsPerOrg,
		profile.WorkspaceLimit,
		profile.AgentPoolsPerOrg,
		profile.ModulePairLimit,
	)
	b.WriteString("| OTLP name | Series / point | Global | Organization | Project | Workspace | Total |\n")
	b.WriteString("| --- | ---: | ---: | ---: | ---: | ---: | ---: |\n")
	for _, ib := range report.Instruments {
		fmt.Fprintf(
			&b,
			"| `%s` | %d | %d | %d | %d | %d | %d |\n",
			ib.Instrument,
			ib.SeriesPerPoint,
			ib.GlobalScopeSeries,
			ib.OrgScopeSeries,
			ib.ProjectScopeSeries,
			ib.WorkspaceScopeSeries,
			ib.TotalSeries,
		)
	}
	fmt.Fprintf(&b, "| **Total** | | | | | | **%d** |\n", report.TotalSeries)
	fmt.Fprintf(&b, "\nThe bound for `%s` assumes that every route returns every registered status code. In practice each route has 17 series for each outcome it has had, and most routes only ever return `200`.\n", MetricRequestDuration)

	return b.String(), nil
}

func joinScopes(scopes []Scope) string {
	parts := make([]string, len(scopes))
	for i, s := range scopes {
		parts[i] = "`" + s.String() + "`"
	}
	return strings.Join(parts, ", ")
}

func formatCodeList(items []string) string {
	parts := make([]string, len(items))
	for i, item := range items {
		parts[i] = "`" + item + "`"
	}
	return strings.Join(parts, ", ")
}

func formatFloats(vals []float64) string {
	parts := make([]string, len(vals))
	for i, v := range vals {
		parts[i] = "`" + strconv.FormatFloat(v, 'f', -1, 64) + "`"
	}
	return strings.Join(parts, ", ")
}

func escapeTableCell(s string) string {
	return strings.ReplaceAll(s, "|", `\|`)
}
