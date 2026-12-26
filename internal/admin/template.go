package admin

import (
	"bytes"
	"fmt"
	"html/template"
	"math"
	"strings"
	"time"
)

var statusTemplate = template.Must(template.New("status").Funcs(template.FuncMap{
	"formatTime":        formatTimeUTC,
	"formatDurationSec": formatDurationSeconds,
	"formatBytes":       formatBytes,
	"formatPercent":     formatPercent,
	"coverageClass":     coverageBadgeClass,
	"readinessLabel":    readinessLabel,
	"readinessClass":    readinessBadgeClass,
}).Parse(statusHTMLTemplate))

func renderStatusHTML(report StatusReport) ([]byte, error) {
	var buf bytes.Buffer
	if err := statusTemplate.Execute(&buf, report); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func formatTimeUTC(t time.Time) string {
	if t.IsZero() {
		return "never"
	}
	return t.UTC().Format(time.RFC3339)
}

func formatDurationSeconds(sec float64) string {
	if math.IsNaN(sec) || math.IsInf(sec, 0) || sec <= 0 {
		return "0s"
	}
	d := time.Duration(math.Round(sec * float64(time.Second)))
	return d.String()
}

func formatBytes(b int64) string {
	if b <= 0 {
		return "0 B"
	}
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := int64(unit), 0
	for n := b / unit; n >= unit && exp < 4; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(b)/float64(div), "KMGT"[exp])
}

func formatPercent(p float64) string {
	if math.IsNaN(p) || math.IsInf(p, 0) || p <= 0 {
		return "0.0%"
	}
	return fmt.Sprintf("%.1f%%", p)
}

func coverageBadgeClass(cov any) string {
	s := strings.ToLower(fmt.Sprint(cov))
	switch s {
	case "healthy":
		return "badge-ok"
	case "partial":
		return "badge-warn"
	case "stale", "denied", "unavailable":
		return "badge-err"
	default:
		return "badge-muted"
	}
}

func readinessLabel(r StatusReport) string {
	if !r.Ready {
		return "not_ready"
	}
	if r.Degraded {
		return "ready (degraded)"
	}
	return "ready"
}

func readinessBadgeClass(r StatusReport) string {
	if !r.Ready {
		return "badge-err"
	}
	if r.Degraded {
		return "badge-warn"
	}
	return "badge-ok"
}

const statusHTMLTemplate = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>hcp2otel · Collector Status</title>
<style>
  :root {
    --bg: #f6f8fa;
    --surface: #ffffff;
    --border: #d0d7de;
    --text: #1f2328;
    --muted: #656d76;
    --ok-bg: #dafbe1;
    --ok-fg: #116329;
    --warn-bg: #fff8c5;
    --warn-fg: #7d4e00;
    --err-bg: #ffebe9;
    --err-fg: #cf222e;
    --muted-bg: #eaeef2;
    --muted-fg: #57606a;
    --accent: #0969da;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    padding: 24px;
    background: var(--bg);
    color: var(--text);
    font-family: ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
    font-size: 14px;
    line-height: 1.5;
  }
  .container { max-width: 1240px; margin: 0 auto; }
  header {
    display: flex;
    flex-wrap: wrap;
    justify-content: space-between;
    align-items: baseline;
    gap: 12px;
    margin-bottom: 20px;
    padding-bottom: 14px;
    border-bottom: 1px solid var(--border);
  }
  h1 { margin: 0; font-size: 20px; font-weight: 600; }
  h2 { margin: 24px 0 10px; font-size: 16px; font-weight: 600; }
  .meta { color: var(--muted); font-size: 12px; }
  .nav-links a {
    color: var(--accent);
    text-decoration: underline;
    margin-left: 12px;
    font-size: 13px;
  }
  .grid {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(190px, 1fr));
    gap: 12px;
    margin-bottom: 20px;
  }
  .card {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 8px;
    padding: 12px 14px;
  }
  .card-label { color: var(--muted); font-size: 12px; text-transform: uppercase; letter-spacing: 0.03em; }
  .card-value { font-size: 20px; font-weight: 600; margin-top: 4px; }
  .card-sub { color: var(--muted); font-size: 12px; margin-top: 4px; }
  .stale-banner {
    background: var(--err-bg);
    border: 1px solid #ff8182;
    border-radius: 8px;
    padding: 14px 16px;
    margin-bottom: 20px;
  }
  .stale-banner h2 { margin: 0 0 8px; color: var(--err-fg); }
  .table-wrap {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 8px;
    overflow-x: auto;
    margin-bottom: 18px;
  }
  .nav-links a:focus-visible,
  .table-wrap:focus-visible { outline: 2px solid var(--accent); outline-offset: 2px; }
  table { width: 100%; border-collapse: collapse; text-align: left; }
  th, td { padding: 8px 12px; border-bottom: 1px solid var(--border); vertical-align: top; }
  th { background: #f3f4f6; font-weight: 600; font-size: 12px; color: var(--muted); white-space: nowrap; }
  tr:last-child td { border-bottom: none; }
  tr.row-stale { background: #fff5f5; }
  .badge {
    display: inline-block;
    padding: 2px 8px;
    border-radius: 999px;
    font-size: 12px;
    font-weight: 600;
    white-space: nowrap;
  }
  .badge-ok { background: var(--ok-bg); color: var(--ok-fg); }
  .badge-warn { background: var(--warn-bg); color: var(--warn-fg); }
  .badge-err { background: var(--err-bg); color: var(--err-fg); }
  .badge-muted { background: var(--muted-bg); color: var(--muted-fg); }
  .mono { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 12px; }
  .empty { padding: 14px; color: var(--muted); background: var(--surface); border: 1px solid var(--border); border-radius: 8px; }
  footer { margin-top: 24px; color: var(--muted); font-size: 12px; border-top: 1px solid var(--border); padding-top: 12px; }
</style>
</head>
<body>
<div class="container">
  <header>
    <div>
      <h1>hcp2otel Collector Status <span class="badge {{readinessClass .}}">{{readinessLabel .}}</span></h1>
      <div class="meta">
        Version <span class="mono">{{.Version}}</span> ·
        Instance <span class="mono">{{.InstanceID}}</span> ·
        Mode <span class="mono">{{.ExportMode}}</span> ·
        Generated <span class="mono">{{formatTime .GeneratedAt}}</span>
        {{if .ReadyReason}}· Reason: <strong>{{.ReadyReason}}</strong>{{end}}
      </div>
    </div>
    <nav class="nav-links" aria-label="Admin endpoints">
      <a href="/healthz">/healthz</a>
      <a href="/readyz">/readyz</a>
      <a href="/status?format=json">/status (JSON)</a>
    </nav>
  </header>

  <main>
  <div class="grid">
    <div class="card">
      <div class="card-label">Coverage</div>
      <div class="card-value">{{.CoverageSummary.Healthy}} / {{.CoverageSummary.Total}} healthy</div>
      <div class="card-sub">
        partial {{.CoverageSummary.Partial}} · stale {{.CoverageSummary.Stale}} · denied {{.CoverageSummary.Denied}} · unavail {{.CoverageSummary.Unavailable}}
      </div>
    </div>
    <div class="card">
      <div class="card-label">Stale Partitions</div>
      <div class="card-value">{{len .StalePartitions}}</div>
      <div class="card-sub">Expired past staleness threshold</div>
    </div>
    <div class="card">
      <div class="card-label">Rate Budget</div>
      <div class="card-value">{{.Budget.ThrottledBuckets}} throttled</div>
      <div class="card-sub">
        waiting {{.Budget.Waiting}} · acquired {{.Budget.TotalAcquired}} · 429s {{.Budget.TotalRateLimited}}
      </div>
    </div>
    <div class="card">
      <div class="card-label">Scheduler Lag</div>
      <div class="card-value">{{formatDurationSec .Scheduler.MaxCurrentBacklogSeconds}}</div>
      <div class="card-sub">
        max observed {{formatDurationSec .Scheduler.MaxObservedBacklogSeconds}} · workers {{.Scheduler.ActiveWorkers}}/{{.Scheduler.Workers}}
      </div>
    </div>
    <div class="card">
      <div class="card-label">Drops &amp; Outbox</div>
      <div class="card-value">{{.Drops.ExportDroppedTotal}} dropped</div>
      <div class="card-sub">
        excluded {{.Drops.CardinalityExcludedTotal}} · outbox {{.Drops.OutboxRecords}} ({{formatBytes .Drops.OutboxBytes}})
      </div>
    </div>
    <div class="card">
      <div class="card-label">Export Failures</div>
      <div class="card-value">{{.ExportFailures.TotalFailures}}</div>
      <div class="card-sub">
        class <span class="mono">{{.ExportFailures.LastFailureClass}}</span>{{if not .ExportFailures.LastFailureAt.IsZero}} at {{.ExportFailures.LastFailureAt.UTC.Format "2006-01-02 15:04:05Z"}}{{end}} · parked {{.ExportFailures.ParkedBatches}}
      </div>
    </div>
  </div>

  {{if .StalePartitions}}
  <section class="stale-banner" aria-label="Stale partitions">
    <h2>Stale Partitions Highlighted ({{len .StalePartitions}})</h2>
    <div class="table-wrap" tabindex="0" role="region" aria-label="Stale partition details">
      <table>
        <thead>
          <tr>
            <th>Organization</th>
            <th>Collector</th>
            <th>Scope</th>
            <th>Coverage</th>
            <th>Last Success</th>
            <th>Age</th>
            <th>Stale Threshold</th>
            <th>Failure Class</th>
          </tr>
        </thead>
        <tbody>
          {{range .StalePartitions}}
          <tr class="row-stale">
            <td>{{.Organization}}</td>
            <td class="mono">{{.Collector}}</td>
            <td class="mono">{{.Scope}}</td>
            <td><span class="badge badge-err">{{.Coverage}}</span></td>
            <td class="mono">{{formatTime .LastSuccessAt}}</td>
            <td class="mono">{{if .HasSuccess}}{{formatDurationSec .AgeSeconds}}{{else}}never{{end}}</td>
            <td class="mono">{{formatDurationSec .StaleThresholdSeconds}}</td>
            <td class="mono">{{.FailureClass}}</td>
          </tr>
          {{end}}
        </tbody>
      </table>
    </div>
  </section>
  {{end}}

  <h2>Coverage by Organization &amp; Collector</h2>
  {{if .OrganizationCoverage}}
  <div class="table-wrap" tabindex="0" role="region" aria-label="Coverage by organization and collector">
    <table>
      <thead>
        <tr>
          <th>Organization</th>
          <th>Org Status</th>
          <th>Collector</th>
          <th>Scope</th>
          <th>Coverage</th>
          <th>Last Success</th>
          <th>Lag / Age</th>
          <th>Stale Threshold</th>
          <th>Failure Class</th>
          <th>Obs</th>
        </tr>
      </thead>
      <tbody>
        {{range $org := .OrganizationCoverage}}
          {{range $col := $org.Collectors}}
          <tr{{if $col.Stale}} class="row-stale"{{end}}>
            <td>{{$org.Organization}}</td>
            <td><span class="badge {{coverageClass $org.OverallCoverage}}">{{$org.OverallCoverage}}</span></td>
            <td class="mono">{{$col.Collector}}</td>
            <td class="mono">{{$col.Scope}}</td>
            <td>
              <span class="badge {{coverageClass $col.Coverage}}">{{$col.Coverage}}</span>
              {{if $col.Stale}}<span class="badge badge-err">stale</span>{{end}}
            </td>
            <td class="mono">{{formatTime $col.LastSuccessAt}}</td>
            <td class="mono">{{if $col.HasSuccess}}{{formatDurationSec $col.AgeSeconds}}{{else}}never{{end}}</td>
            <td class="mono">{{formatDurationSec $col.StaleThresholdSeconds}}</td>
            <td class="mono">{{$col.FailureClass}}</td>
            <td class="mono">{{$col.ObservationCount}}</td>
          </tr>
          {{end}}
        {{end}}
      </tbody>
    </table>
  </div>
  {{else}}
  <div class="empty">No collector partitions published yet.</div>
  {{end}}

  <h2>Budget Utilization, Throttling &amp; Headroom</h2>
  {{if .Budget.Buckets}}
  <div class="table-wrap" tabindex="0" role="region" aria-label="Budget utilization">
    <table>
      <thead>
        <tr>
          <th>Bucket</th>
          <th>Scope</th>
          <th>Key</th>
          <th>Used / Limit</th>
          <th>Headroom</th>
          <th>Utilization</th>
          <th>Window</th>
          <th>Throttled</th>
          <th>Cooldown</th>
          <th>Acquired</th>
          <th>Rate Limited</th>
        </tr>
      </thead>
      <tbody>
        {{range .Budget.Buckets}}
        <tr>
          <td class="mono">{{.Name}}</td>
          <td class="mono">{{.Scope}}</td>
          <td>{{.Key}}</td>
          <td class="mono">{{.UsedInWindow}} / {{.Limit}}</td>
          <td class="mono">{{.Headroom}}</td>
          <td class="mono">{{formatPercent .UtilizationPercent}}</td>
          <td class="mono">{{formatDurationSec .WindowSeconds}}</td>
          <td>{{if .Throttled}}<span class="badge badge-err">throttled</span>{{else}}<span class="badge badge-ok">ok</span>{{end}}</td>
          <td class="mono">{{if .Throttled}}{{formatDurationSec .CooldownRemainingSeconds}}{{else}}0s{{end}}</td>
          <td class="mono">{{.TotalAcquired}}</td>
          <td class="mono">{{.TotalRateLimited}}</td>
        </tr>
        {{end}}
      </tbody>
    </table>
  </div>
  {{else}}
  <div class="empty">No active rate-limit buckets recorded.</div>
  {{end}}

  <h2>Drops, Cardinality Exclusions &amp; Outbox Depth</h2>
  <div class="grid">
    <div class="card">
      <div class="card-label">Export Dropped</div>
      <div class="card-value">{{.Drops.ExportDroppedTotal}}</div>
      <div class="card-sub">Total dropped records across signals</div>
    </div>
    <div class="card">
      <div class="card-label">Cardinality Excluded</div>
      <div class="card-value">{{.Drops.CardinalityExcludedTotal}}</div>
      <div class="card-sub">Entities excluded from detail series</div>
    </div>
    <div class="card">
      <div class="card-label">Outbox Depth</div>
      <div class="card-value">{{.Drops.OutboxRecords}} records</div>
      <div class="card-sub">{{formatBytes .Drops.OutboxBytes}} across {{.Drops.CheckpointStreams}} stream(s)</div>
    </div>
    <div class="card">
      <div class="card-label">Parked Batches</div>
      <div class="card-value">{{.Drops.ParkedBatches}}</div>
      <div class="card-sub">Partially rejected outbox batches</div>
    </div>
  </div>
  {{if .Drops.ExportDropped}}
  <div class="table-wrap" tabindex="0" role="region" aria-label="Export drops">
    <table aria-label="Export drops by signal and reason">
      <thead>
        <tr>
          <th>Signal</th>
          <th>Reason</th>
          <th>Organization</th>
          <th>Dropped Count</th>
        </tr>
      </thead>
      <tbody>
        {{range .Drops.ExportDropped}}
        <tr>
          <td class="mono">{{.Signal}}</td>
          <td class="mono">{{.Reason}}</td>
          <td>{{if .OrganizationID}}{{.OrganizationID}}{{else}}_global{{end}}</td>
          <td class="mono">{{.Count}}</td>
        </tr>
        {{end}}
      </tbody>
    </table>
  </div>
  {{end}}
  {{if .Drops.CardinalityExcluded}}
  <div class="table-wrap" tabindex="0" role="region" aria-label="Cardinality exclusions">
    <table aria-label="Cardinality exclusions by entity type">
      <thead>
        <tr>
          <th>Organization</th>
          <th>Entity Type</th>
          <th>Excluded Count</th>
        </tr>
      </thead>
      <tbody>
        {{range .Drops.CardinalityExcluded}}
        <tr>
          <td>{{.OrganizationID}}</td>
          <td class="mono">{{.EntityType}}</td>
          <td class="mono">{{.Count}}</td>
        </tr>
        {{end}}
      </tbody>
    </table>
  </div>
  {{end}}
  {{if .Drops.OutboxByStream}}
  <div class="table-wrap" tabindex="0" role="region" aria-label="Outbox depth">
    <table aria-label="Pending outbox by stream">
      <thead>
        <tr>
          <th>Product</th>
          <th>Source</th>
          <th>Organization</th>
          <th>Stream</th>
          <th>Pending Records</th>
          <th>Pending Bytes</th>
          <th>Parked Batches</th>
        </tr>
      </thead>
      <tbody>
        {{range .Drops.OutboxByStream}}
        <tr>
          <td class="mono">{{.Product}}</td>
          <td class="mono">{{.Source}}</td>
          <td>{{.Organization}}</td>
          <td class="mono">{{.Stream}}</td>
          <td class="mono">{{.OutboxRecords}}</td>
          <td class="mono">{{formatBytes .OutboxBytes}}</td>
          <td class="mono">{{.ParkedBatches}}</td>
        </tr>
        {{end}}
      </tbody>
    </table>
  </div>
  {{end}}

  <h2>Cursors by Age</h2>
  {{if .Cursors}}
  <div class="table-wrap" tabindex="0" role="region" aria-label="Cursors by age">
    <table>
      <thead>
        <tr>
          <th>Product</th>
          <th>Source</th>
          <th>Organization</th>
          <th>Stream Class</th>
          <th>Updated Age</th>
          <th>Updated At</th>
          <th>High Water Mark Age</th>
          <th>High Water Mark</th>
          <th>Retention Gap</th>
        </tr>
      </thead>
      <tbody>
        {{range .Cursors}}
        <tr>
          <td class="mono">{{.Product}}</td>
          <td class="mono">{{.Source}}</td>
          <td>{{.Organization}}</td>
          <td class="mono">{{.Stream}}</td>
          <td class="mono">{{formatDurationSec .UpdatedAgeSeconds}}</td>
          <td class="mono">{{formatTime .UpdatedAt}}</td>
          <td class="mono">{{if .HighWaterMark.IsZero}}n/a{{else}}{{formatDurationSec .HighWaterMarkAgeSeconds}}{{end}}</td>
          <td class="mono">{{formatTime .HighWaterMark}}</td>
          <td>{{if .RetentionGap}}<span class="badge badge-warn">gap</span>{{else}}<span class="badge badge-ok">none</span>{{end}}</td>
        </tr>
        {{end}}
      </tbody>
    </table>
  </div>
  {{else}}
  <div class="empty">No durable stream cursors committed yet.</div>
  {{end}}

  <h2>Export Failures</h2>
  {{if .ExportFailures.BySignal}}
  <div class="table-wrap" tabindex="0" role="region" aria-label="Export failures">
    <table>
      <thead>
        <tr>
          <th>Exporter</th>
          <th>Signal</th>
          <th>Failure Class</th>
          <th>Organization</th>
          <th>Failure Count</th>
        </tr>
      </thead>
      <tbody>
        {{range .ExportFailures.BySignal}}
        <tr>
          <td class="mono">{{.Exporter}}</td>
          <td class="mono">{{.Signal}}</td>
          <td><span class="badge badge-err">{{.FailureClass}}</span></td>
          <td>{{if .OrganizationID}}{{.OrganizationID}}{{else}}_global{{end}}</td>
          <td class="mono">{{.Count}}</td>
        </tr>
        {{end}}
      </tbody>
    </table>
  </div>
  {{else}}
  <div class="empty">No export failures recorded (last failure class: <span class="mono">{{.ExportFailures.LastFailureClass}}</span>).</div>
  {{end}}

  <h2>Scheduler Jobs &amp; Backlog</h2>
  {{if .Scheduler.Jobs}}
  <div class="table-wrap" tabindex="0" role="region" aria-label="Scheduler jobs and backlog">
    <table>
      <thead>
        <tr>
          <th>Organization</th>
          <th>Collector</th>
          <th>Class</th>
          <th>State</th>
          <th>Current Lag</th>
          <th>Max Lag</th>
          <th>Last Success</th>
          <th>Successes / Failures</th>
          <th>Overruns / Abandoned</th>
          <th>Last Error Class</th>
        </tr>
      </thead>
      <tbody>
        {{range .Scheduler.Jobs}}
        <tr>
          <td>{{.Organization}}</td>
          <td class="mono">{{.Partition.Collector}}</td>
          <td class="mono">{{.Class}}</td>
          <td class="mono">{{.State}}</td>
          <td class="mono">{{formatDurationSec .CurrentBacklogSec}}</td>
          <td class="mono">{{formatDurationSec .MaxBacklogSec}}</td>
          <td class="mono">{{formatTime .LastSuccessAt}}</td>
          <td class="mono">{{.TotalSuccesses}} / {{.TotalFailures}}</td>
          <td class="mono">{{.OverrunScans}} / {{.AbandonedScans}}</td>
          <td class="mono">{{if .LastErrorClass}}{{.LastErrorClass}}{{else}}none{{end}}</td>
        </tr>
        {{end}}
      </tbody>
    </table>
  </div>
  {{else}}
  <div class="empty">No scheduler jobs registered.</div>
  {{end}}
  </main>

  <footer>
    Read-only operator status · strictly sanitized and HTML-escaped · zero upstream HCP API calls on page load ·
    Listeners: admin <span class="mono">{{.Listeners.Admin}}</span>{{if .Listeners.Prometheus}}, prometheus <span class="mono">{{.Listeners.Prometheus}}</span>{{end}}
  </footer>
</div>
</body>
</html>
`
