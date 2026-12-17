package server

import (
	"fmt"
	"net/http"

	"github.com/rakunlabs/ada"

	"github.com/rakunlabs/kafka-console/internal/kafka"
)

// groups
//
//	@Summary	List consumer groups
//	@Tags		groups
//	@Produce	json
//	@Param		cluster	path		string	true	"Cluster name"
//	@Param		q		query		string	false	"Keep groups whose name contains this text"
//	@Param		sort	query		string	false	"Sort key"	Enums(name, lag, members)	default(name)
//	@Param		desc	query		bool	false	"Reverse the sort"
//	@Param		offset	query		int		false	"Items to skip"							minimum(0)
//	@Param		limit	query		int		false	"Page size, at most 500 (default 500)"	minimum(0)
//	@Success	200		{object}	kafka.GroupPage
//	@Failure	400		{object}	apiError	"Invalid request"
//	@Failure	403		{object}	apiError	"No access"
//	@Failure	404		{object}	apiError	"Unknown cluster"
//	@Failure	502		{object}	apiError	"Kafka error"
//	@Router		/clusters/{cluster}/groups [get]
func (s *Server) groups(c *ada.Context) error {
	q := c.Request.URL.Query()
	query := kafka.GroupQuery{Search: q.Get("q"), Sort: q.Get("sort"), Desc: q.Get("desc") == "true"}

	switch query.Sort {
	case "":
		query.Sort = "name"
	case "name", "lag", "members":
	default:
		return ada.WrapHTTPError(http.StatusBadRequest, fmt.Errorf("unknown sort %q", query.Sort))
	}

	var err error
	if query.Offset, query.Limit, err = pageParams(q); err != nil {
		return err
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) { return cl.Groups(c.Request.Context(), query) })
}

// group
//
//	@Summary		Get a consumer group
//	@Description	Members, assignments and per-partition lag.
//	@Tags			groups
//	@Produce		json
//	@Param			cluster	path		string	true	"Cluster name"
//	@Param			group	path		string	true	"Consumer group name"
//	@Success		200		{object}	kafka.GroupDetail
//	@Failure		403		{object}	apiError	"No access"
//	@Failure		404		{object}	apiError	"Unknown cluster or group"
//	@Failure		502		{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/groups/{group} [get]
func (s *Server) group(c *ada.Context) error {
	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return cl.Group(c.Request.Context(), c.Request.PathValue("group"))
	})
}

// deleteGroup
//
//	@Summary		Delete a consumer group
//	@Description	The group must have no active members. Feature: delete_group.
//	@Tags			groups
//	@Produce		json
//	@Param			cluster	path	string	true	"Cluster name"
//	@Param			group	path	string	true	"Consumer group name"
//	@Success		204
//	@Failure		403	{object}	apiError	"Read-only cluster or no access"
//	@Failure		404	{object}	apiError	"Unknown cluster or group, or the feature is off for it"
//	@Failure		409	{object}	apiError	"The group is not empty"
//	@Failure		502	{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/groups/{group} [delete]
func (s *Server) deleteGroup(c *ada.Context) error {
	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return nil, cl.DeleteGroup(c.Request.Context(), c.Request.PathValue("group"))
	})
}

// createGroup
//
//	@Summary		Create a consumer group
//	@Description	Starts a group by committing its first offsets on a topic. A group that already has state is refused.
//	@Tags			groups
//	@Accept			json
//	@Produce		json
//	@Param			cluster	path		string						true	"Cluster name"
//	@Param			body	body		kafka.CreateGroupRequest	true	"Group, topic and offsets"
//	@Success		200		{array}		kafka.ResetPlan
//	@Failure		400		{object}	apiError	"Invalid request"
//	@Failure		403		{object}	apiError	"Read-only cluster or no access"
//	@Failure		404		{object}	apiError	"Unknown cluster or topic"
//	@Failure		409		{object}	apiError	"The group exists"
//	@Failure		502		{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/groups [post]
func (s *Server) createGroup(c *ada.Context) error {
	req, err := bind[kafka.CreateGroupRequest](c)
	if err != nil {
		return err
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return cl.CreateGroup(c.Request.Context(), req)
	})
}

// addGroupTopic
//
//	@Summary		Add a topic to a consumer group
//	@Description	Commits the group's first offsets on a topic it has none on. The group in the body is ignored.
//	@Tags			groups
//	@Accept			json
//	@Produce		json
//	@Param			cluster	path		string						true	"Cluster name"
//	@Param			group	path		string						true	"Consumer group name"
//	@Param			body	body		kafka.CreateGroupRequest	true	"Topic and offsets"
//	@Success		200		{array}		kafka.ResetPlan
//	@Failure		400		{object}	apiError	"Invalid request"
//	@Failure		403		{object}	apiError	"Read-only cluster or no access"
//	@Failure		404		{object}	apiError	"Unknown cluster, group or topic"
//	@Failure		409		{object}	apiError	"Conflicting state in Kafka"
//	@Failure		502		{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/groups/{group}/topics [post]
func (s *Server) addGroupTopic(c *ada.Context) error {
	req, err := bind[kafka.CreateGroupRequest](c)
	if err != nil {
		return err
	}

	req.Group = c.Request.PathValue("group")

	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return cl.AddGroupTopic(c.Request.Context(), req)
	})
}

// resetOffsets
//
//	@Summary		Reset a group's offsets
//	@Description	Moves the group's committed offsets on a topic. With dry_run, returns the plan without committing. The group must have no active members.
//	@Tags			groups
//	@Accept			json
//	@Produce		json
//	@Param			cluster	path		string				true	"Cluster name"
//	@Param			group	path		string				true	"Consumer group name"
//	@Param			body	body		kafka.ResetRequest	true	"Topic and strategy"
//	@Success		200		{object}	object{dry_run=bool,partitions=[]kafka.ResetPlan}
//	@Failure		400		{object}	apiError	"Invalid request"
//	@Failure		403		{object}	apiError	"Read-only cluster or no access"
//	@Failure		404		{object}	apiError	"Unknown cluster, group or topic"
//	@Failure		409		{object}	apiError	"Conflicting state in Kafka"
//	@Failure		502		{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/groups/{group}/reset [post]
func (s *Server) resetOffsets(c *ada.Context) error {
	req, err := bind[kafka.ResetRequest](c)
	if err != nil {
		return err
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) {
		plan, err := cl.ResetOffsets(c.Request.Context(), c.Request.PathValue("group"), req)
		if err != nil {
			return nil, err
		}

		return map[string]any{"dry_run": req.DryRun, "partitions": plan}, nil
	})
}

// deleteGroupOffsets
//
//	@Summary		Delete a group's offsets on a topic
//	@Description	Removes the group's committed offsets for a topic's partitions. Feature: delete_group.
//	@Tags			groups
//	@Accept			json
//	@Produce		json
//	@Param			cluster	path	string									true	"Cluster name"
//	@Param			group	path	string									true	"Consumer group name"
//	@Param			body	body	object{topic=string,partitions=[]int}	true	"Topic and partitions; empty partitions means all"
//	@Success		204
//	@Failure		400	{object}	apiError	"Invalid request"
//	@Failure		403	{object}	apiError	"Read-only cluster or no access"
//	@Failure		404	{object}	apiError	"Unknown cluster or group, or the feature is off for it"
//	@Failure		409	{object}	apiError	"Conflicting state in Kafka"
//	@Failure		502	{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/groups/{group}/delete-offsets [post]
func (s *Server) deleteGroupOffsets(c *ada.Context) error {
	req, err := bind[struct {
		Topic      string  `json:"topic"`
		Partitions []int32 `json:"partitions"`
	}](c)
	if err != nil {
		return err
	}

	if req.Topic == "" {
		return ada.NewHTTPError(http.StatusBadRequest, "topic is required")
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return nil, cl.DeleteGroupOffsets(c.Request.Context(), c.Request.PathValue("group"), req.Topic, req.Partitions)
	})
}
