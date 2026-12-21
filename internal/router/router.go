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

// Models returns the public model names, sorted.
func (r *Router) Models() []string { return r.names }
