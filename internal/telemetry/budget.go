package telemetry

import (
	"fmt"
	"slices"
)

// BudgetProfile describes the deployment shape used to bound worst-case time
// series counts across the catalogue.
type BudgetProfile struct {
	Organizations    int
	ProjectsPerOrg   int
	WorkspaceLimit   int
	AgentPoolsPerOrg int
	ModulePairLimit  int
	IncludeOptIn     bool
}

// DefaultBudgetProfile returns a reference single-organization sizing profile
// using the default 1,000-workspace admission limit and default-enabled collectors.
func DefaultBudgetProfile() BudgetProfile {
	return BudgetProfile{
		Organizations:    1,
		ProjectsPerOrg:   10,
		WorkspaceLimit:   DefaultWorkspaceLimit,
		AgentPoolsPerOrg: 5,
		ModulePairLimit:  500,
		IncludeOptIn:     false,
	}
}

// Validate checks that all counts in p are non-negative.
func (p BudgetProfile) Validate() error {
	if p.Organizations < 0 || p.ProjectsPerOrg < 0 || p.WorkspaceLimit < 0 || p.AgentPoolsPerOrg < 0 || p.ModulePairLimit < 0 {
		return fmt.Errorf("%w: budget profile counts must be >= 0", ErrInvalidLimit)
	}
	return nil
}

// InstrumentBudget breaks down the upper-bound Prometheus series count for one
// instrument under a BudgetProfile.
type InstrumentBudget struct {
	Instrument           string
	PrometheusName       string
	Kind                 InstrumentKind
	Default              CollectorDefault
	SeriesPerPoint       int
	GlobalScopeSeries    int
	OrgScopeSeries       int
	ProjectScopeSeries   int
	WorkspaceScopeSeries int
	TotalSeries          int
}

// SeriesBudgetReport summarizes worst-case Prometheus series counts across the
// catalogue, explicitly accounting for histogram bucket, _sum and _count series.
type SeriesBudgetReport struct {
	Profile     BudgetProfile
	Instruments []InstrumentBudget
	TotalSeries int
}

// EstimateSeries computes the worst-case Prometheus series budget for every
// included instrument in c under profile.
func (c *Catalogue) EstimateSeries(profile BudgetProfile) (SeriesBudgetReport, error) {
	if err := profile.Validate(); err != nil {
		return SeriesBudgetReport{}, err
	}

	report := SeriesBudgetReport{
		Profile:     profile,
		Instruments: make([]InstrumentBudget, 0, len(c.order)),
	}

	for _, inst := range c.order {
		if !profile.IncludeOptIn && inst.Default == DefaultOptIn {
			continue
		}
		tr := c.translations[inst.Name]
		dimCombos, err := dimensionCardinality(inst, profile)
		if err != nil {
			return SeriesBudgetReport{}, err
		}
		perPoint := inst.PrometheusSeriesPerPoint()

		b := InstrumentBudget{
			Instrument:     inst.Name,
			PrometheusName: tr.FamilyName,
			Kind:           inst.Kind,
			Default:        inst.Default,
			SeriesPerPoint: perPoint,
		}
		for _, sc := range inst.AllowedScopes {
			switch sc {
			case ScopeGlobal:
				b.GlobalScopeSeries = dimCombos * perPoint
			case ScopeOrganization:
				b.OrgScopeSeries = profile.Organizations * dimCombos * perPoint
			case ScopeProject:
				b.ProjectScopeSeries = profile.Organizations * profile.ProjectsPerOrg * dimCombos * perPoint
			case ScopeWorkspace:
				b.WorkspaceScopeSeries = profile.Organizations * profile.WorkspaceLimit * dimCombos * perPoint
			}
		}
		b.TotalSeries = b.GlobalScopeSeries + b.OrgScopeSeries + b.ProjectScopeSeries + b.WorkspaceScopeSeries
		report.Instruments = append(report.Instruments, b)
		report.TotalSeries += b.TotalSeries
	}

	return report, nil
}

func dimensionCardinality(inst Instrument, profile BudgetProfile) (int, error) {
	combos := 1
	countedModulePairs := false
	hasResponseStatus := slices.ContainsFunc(inst.Dimensions, func(d DimensionSpec) bool { return d.Key == AttrResponseStatus })
	for _, d := range inst.Dimensions {
		// The response status decides error.type, except for the few requests that
		// fail without an error status.
		if hasResponseStatus && d.Key == AttrErrorType {
			continue
		}
		var values int
		switch d.Kind {
		case DimensionEnum:
			if len(d.AllowedValues) == 0 {
				return 0, fmt.Errorf("%w: %s.%s", ErrUnboundedDimension, inst.Name, d.Key)
			}
			values = len(d.AllowedValues)
		case DimensionBoundedEntity:
			// Scope already accounts for each ID, which has one current name.
			if isInfoName(inst.Name, d.Key) {
				continue
			}
			switch d.CardinalityClass {
			case CardinalityOrg:
				values = profile.Organizations
			case CardinalityProject:
				values = profile.ProjectsPerOrg
			case CardinalityWorkspace:
				values = profile.WorkspaceLimit
			case CardinalityAgentPool:
				values = profile.AgentPoolsPerOrg
			case CardinalityAPIHost:
				continue
			case CardinalityModulePair:
				// Module and version share one limit and one overflow bucket.
				if countedModulePairs {
					continue
				}
				countedModulePairs = true
				values = profile.ModulePairLimit + 1
			default:
				return 0, fmt.Errorf("%w: %s.%s", ErrUnboundedDimension, inst.Name, d.Key)
			}
		default:
			return 0, fmt.Errorf("%w: %s.%s", ErrUnboundedDimension, inst.Name, d.Key)
		}
		if !d.Required {
			// Optional dimensions may be omitted, adding one absent-label state.
			values++
		}
		combos *= values
	}
	return combos, nil
}
