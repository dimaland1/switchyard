// Package router maps public model names to backend targets.
package router

import (
	"sort"

	"github.com/dimaland1/switchyard/internal/backend"
	"github.com/dimaland1/switchyard/internal/config"
)

// Target is one way to serve a model: a backend and its model name.
type Target struct {
	Backend *backend.Backend
	Model   string
}

// Router resolves model names.
type Router struct {
	models map[string][]Target
	names  []string
}

// New builds a router from the configuration and the backend clients.
func New(cfg *config.Config, backends map[string]*backend.Backend) *Router {
	r := &Router{models: map[string][]Target{}}
	for _, m := range cfg.Models {
		for _, t := range m.Targets {
			r.models[m.Name] = append(r.models[m.Name], Target{Backend: backends[t.Backend], Model: t.Model})
		}
		r.names = append(r.names, m.Name)
	}
	sort.Strings(r.names)
	return r
}

// Targets returns the targets for a model, in the order to try them.
func (r *Router) Targets(model string) ([]Target, bool) {
	t, ok := r.models[model]
	return t, ok
}

// Plan returns the targets for a model in the order to try them: healthy
// backends first, in configured order, then unhealthy ones. Unhealthy targets
// stay in the plan as a last resort, because a backend marked down may have
// recovered since the last probe, and an attempt costs less than a sure error.
func (r *Router) Plan(model string) ([]Target, bool) {
	all, ok := r.models[model]
	if !ok {
		return nil, false
	}
	plan := make([]Target, 0, len(all))
	for _, t := range all {
		if t.Backend.Healthy() {
			plan = append(plan, t)
		}
	}
	for _, t := range all {
		if !t.Backend.Healthy() {
			plan = append(plan, t)
		}
	}
	return plan, true
}

// AnyHealthy reports whether at least one routed backend is healthy.
func (r *Router) AnyHealthy() bool {
	for _, ts := range r.models {
		for _, t := range ts {
			if t.Backend.Healthy() {
				return true
			}
		}
	}
	return false
}

// Models returns the public model names, sorted.
func (r *Router) Models() []string { return r.names }
