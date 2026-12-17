package server

import (
	"github.com/rakunlabs/ada"

	"github.com/rakunlabs/kafka-console/internal/config"
	"github.com/rakunlabs/kafka-console/internal/kafka"
	"github.com/rakunlabs/kafka-console/internal/script"
)

type clusterInfo struct {
	Name           string   `json:"name"`
	Brokers        []string `json:"brokers"`
	ReadOnly       bool     `json:"read_only"`
	ConfirmWrites  bool     `json:"confirm_writes"`
	Color          string   `json:"color,omitempty"`
	SchemaRegistry bool     `json:"schema_registry"`
	Docs           bool     `json:"docs"`
	// Description is HTML rendered from the configured Markdown.
	Description string `json:"description,omitempty"`
	// Features are the cluster's own, with the global ones underneath.
	Features features `json:"features"`
	// MCP lists this cluster's agent endpoints; empty when MCP is off.
	MCP []mcpEndpointInfo `json:"mcp"`
}

// appInfo
//
//	@Summary		Console information
//	@Description	The configured banner text, the console version, the global features and the most messages one read returns.
//	@Tags			console
//	@Produce		json
//	@Success		200	{object}	object{info=string,version=string,features=map[string]bool,max_limit=int}
//	@Router			/info [get]
func (s *Server) appInfo(c *ada.Context) error {
	return c.SendJSON(map[string]any{
		"info": s.info, "version": config.Version, "features": s.features,
		"max_limit": kafka.MaxLimit,
	})
}

// clusters
//
//	@Summary		List clusters
//	@Description	The configured clusters with their settings, features and MCP endpoints.
//	@Tags			console
//	@Produce		json
//	@Success		200	{array}	clusterInfo
//	@Router			/clusters [get]
func (s *Server) clusters(c *ada.Context) error {
	out := make([]clusterInfo, 0, len(s.registry.Names()))
	for _, name := range s.registry.Names() {
		cl, _ := s.registry.Get(name)
		out = append(out, clusterInfo{
			Name: name, Brokers: cl.Brokers(), ReadOnly: cl.ReadOnly(), ConfirmWrites: cl.ConfirmWrites(), Color: cl.Color(),
			SchemaRegistry: cl.HasRegistry(), Docs: cl.HasDocs(), Description: cl.Description(),
			Features: s.featuresOf(name),
			MCP:      nonNilEndpoints(s.mcp[name]),
		})
	}

	return c.SendJSON(out)
}

// overview and disk usage are kept in memory per cluster for a few seconds;
// ?fresh=true (the Refresh button) asks for a new read.
//
//	@Summary		Cluster overview
//	@Description	Brokers, controller and totals. Cached for a few seconds per cluster.
//	@Tags			cluster
//	@Produce		json
//	@Param			cluster	path		string	true	"Cluster name"
//	@Param			fresh	query		bool	false	"Skip the cache"
//	@Success		200		{object}	kafka.Overview
//	@Failure		403		{object}	apiError	"No access"
//	@Failure		404		{object}	apiError	"Unknown cluster"
//	@Failure		502		{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/overview [get]
func (s *Server) overview(c *ada.Context) error {
	fresh := c.Request.URL.Query().Get("fresh") == "true"

	return s.handle(c, func(cl *kafka.Client) (any, error) { return cl.Overview(c.Request.Context(), fresh) })
}

// diskUsage
//
//	@Summary		Disk usage by broker
//	@Description	Log directory sizes. Cached for a few seconds per cluster.
//	@Tags			cluster
//	@Produce		json
//	@Param			cluster	path		string	true	"Cluster name"
//	@Param			fresh	query		bool	false	"Skip the cache"
//	@Success		200		{object}	kafka.DiskUsage
//	@Failure		403		{object}	apiError	"No access"
//	@Failure		404		{object}	apiError	"Unknown cluster"
//	@Failure		502		{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/disk-usage [get]
func (s *Server) diskUsage(c *ada.Context) error {
	fresh := c.Request.URL.Query().Get("fresh") == "true"

	return s.handle(c, func(cl *kafka.Client) (any, error) { return cl.DiskUsage(c.Request.Context(), fresh) })
}

// names
//
//	@Summary		Topic, group and subject names
//	@Description	Names only, without offsets, sizes or lag; fast on large clusters.
//	@Tags			cluster
//	@Produce		json
//	@Param			cluster	path		string	true	"Cluster name"
//	@Success		200		{object}	kafka.Names
//	@Failure		403		{object}	apiError	"No access"
//	@Failure		404		{object}	apiError	"Unknown cluster"
//	@Failure		502		{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/names [get]
func (s *Server) names(c *ada.Context) error {
	return s.handle(c, func(cl *kafka.Client) (any, error) { return cl.Names(c.Request.Context()) })
}

// checkFilter lints a message filter with the engine that will run it. It is
// cluster independent and touches no data.
//
//	@Summary		Check a message filter
//	@Description	Lints a filter script with the engine that runs it. Touches no cluster.
//	@Tags			console
//	@Accept			json
//	@Produce		json
//	@Param			body	body		object{source=string}	true	"Filter source"
//	@Success		200		{object}	object{problems=[]script.Problem}
//	@Failure		400		{object}	apiError	"Invalid request"
//	@Router			/filter/check [post]
func (s *Server) checkFilter(c *ada.Context) error {
	req, err := bind[struct {
		Source string `json:"source"`
	}](c)
	if err != nil {
		return err
	}

	problems := kafka.CheckFilter(req.Source)
	if problems == nil {
		problems = []script.Problem{}
	}

	return c.SendJSON(map[string]any{"problems": problems})
}
