package transport

import (
	"regexp"
	"slices"
	"testing"

	"github.com/rknightion/hcp2otel/internal/telemetry"
)

var routeTemplateName = regexp.MustCompile("^[a-z][a-z0-9]*(_[a-z0-9]+)*$")

// Every approved route must carry a bounded, published route_template so
// http_client_request_duration_seconds attributes traffic; "unknown" is reserved for
// requests that match no approved route.
func TestApprovedRoutesHaveClassifiedPublishedTemplates(t *testing.T) {
	for _, rt := range approvedRoutes {
		if rt.routeTemplate == telemetry.ValueUnknown {
			t.Errorf("%s %s maps to %q", rt.scope, rt.pathTemplate, rt.routeTemplate)
			continue
		}
		if !routeTemplateName.MatchString(rt.routeTemplate) {
			t.Errorf("%s: route template %q is not lower_snake", rt.pathTemplate, rt.routeTemplate)
		}
		if !slices.Contains(telemetry.RouteTemplates, rt.routeTemplate) {
			t.Errorf("%s: route template %q missing from telemetry.RouteTemplates", rt.pathTemplate, rt.routeTemplate)
		}
	}
}

func TestPublishedRouteTemplatesAreAllUsedOrUnknown(t *testing.T) {
	used := map[string]bool{telemetry.ValueUnknown: true}
	for _, rt := range approvedRoutes {
		used[rt.routeTemplate] = true
	}
	for _, name := range telemetry.RouteTemplates {
		if !used[name] {
			t.Errorf("published route template %q is used by no approved route", name)
		}
	}
}
