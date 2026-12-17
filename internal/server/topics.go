package server

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/rakunlabs/ada"

	"github.com/rakunlabs/kafka-console/internal/kafka"
)

// topics
//
//	@Summary	List topics
//	@Tags		topics
//	@Produce	json
//	@Param		cluster		path		string	true	"Cluster name"
//	@Param		q			query		string	false	"Keep topics whose name contains this text"
//	@Param		internal	query		bool	false	"Include internal topics"
//	@Param		sort		query		string	false	"Sort key"	Enums(name, partitions, messages, size, under_replicated)	default(name)
//	@Param		desc		query		bool	false	"Reverse the sort"
//	@Param		offset		query		int		false	"Items to skip"							minimum(0)
//	@Param		limit		query		int		false	"Page size, at most 500 (default 500)"	minimum(0)
//	@Success	200			{object}	kafka.TopicPage
//	@Failure	400			{object}	apiError	"Invalid request"
//	@Failure	403			{object}	apiError	"No access"
//	@Failure	404			{object}	apiError	"Unknown cluster"
//	@Failure	502			{object}	apiError	"Kafka error"
//	@Router		/clusters/{cluster}/topics [get]
func (s *Server) topics(c *ada.Context) error {
	q := c.Request.URL.Query()
	query := kafka.TopicQuery{
		Search:   q.Get("q"),
		Internal: q.Get("internal") == "true",
		Sort:     q.Get("sort"),
		Desc:     q.Get("desc") == "true",
	}

	switch query.Sort {
	case "":
		query.Sort = "name"
	case "name", "partitions", "messages", "size", "under_replicated":
	default:
		return ada.WrapHTTPError(http.StatusBadRequest, fmt.Errorf("unknown sort %q", query.Sort))
	}

	var err error
	if query.Offset, query.Limit, err = pageParams(q); err != nil {
		return err
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) { return cl.Topics(c.Request.Context(), query) })
}

// topic
//
//	@Summary		Get a topic
//	@Description	Partitions, offsets, replicas and configuration.
//	@Tags			topics
//	@Produce		json
//	@Param			cluster	path		string	true	"Cluster name"
//	@Param			topic	path		string	true	"Topic name"
//	@Success		200		{object}	kafka.TopicDetail
//	@Failure		403		{object}	apiError	"No access"
//	@Failure		404		{object}	apiError	"Unknown cluster or topic"
//	@Failure		502		{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/topics/{topic} [get]
func (s *Server) topic(c *ada.Context) error {
	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return cl.Topic(c.Request.Context(), c.Request.PathValue("topic"))
	})
}

// createTopic
//
//	@Summary		Create a topic
//	@Description	Partitions and replication factor 0 use the broker defaults. Feature: create_topic.
//	@Tags			topics
//	@Accept			json
//	@Produce		json
//	@Param			cluster	path		string						true	"Cluster name"
//	@Param			body	body		kafka.CreateTopicRequest	true	"Topic"
//	@Success		201		{object}	object{name=string}
//	@Failure		400		{object}	apiError	"Invalid request"
//	@Failure		403		{object}	apiError	"Read-only cluster or no access"
//	@Failure		404		{object}	apiError	"Unknown cluster, or the feature is off for it"
//	@Failure		409		{object}	apiError	"The topic exists"
//	@Failure		502		{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/topics [post]
func (s *Server) createTopic(c *ada.Context) error {
	req, err := bind[kafka.CreateTopicRequest](c)
	if err != nil {
		return err
	}

	if strings.TrimSpace(req.Name) == "" {
		return ada.NewHTTPError(http.StatusBadRequest, "topic name is required")
	}

	return s.created(c, func(cl *kafka.Client) (any, error) {
		return map[string]string{"name": req.Name}, cl.CreateTopic(c.Request.Context(), req)
	})
}

// deleteTopic
//
//	@Summary		Delete a topic
//	@Description	Feature: delete_topic.
//	@Tags			topics
//	@Produce		json
//	@Param			cluster	path	string	true	"Cluster name"
//	@Param			topic	path	string	true	"Topic name"
//	@Success		204
//	@Failure		403	{object}	apiError	"Read-only cluster or no access"
//	@Failure		404	{object}	apiError	"Unknown cluster or topic, or the feature is off for it"
//	@Failure		502	{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/topics/{topic} [delete]
func (s *Server) deleteTopic(c *ada.Context) error {
	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return nil, cl.DeleteTopic(c.Request.Context(), c.Request.PathValue("topic"))
	})
}

// alterTopicConfigs
//
//	@Summary		Change topic configuration
//	@Description	Sets or deletes topic config keys. Feature: alter_topic.
//	@Tags			topics
//	@Accept			json
//	@Produce		json
//	@Param			cluster	path	string					true	"Cluster name"
//	@Param			topic	path	string					true	"Topic name"
//	@Param			body	body	[]kafka.ConfigChange	true	"Changes"
//	@Success		204
//	@Failure		400	{object}	apiError	"Invalid request"
//	@Failure		403	{object}	apiError	"Read-only cluster or no access"
//	@Failure		404	{object}	apiError	"Unknown cluster or topic, or the feature is off for it"
//	@Failure		502	{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/topics/{topic}/configs [patch]
func (s *Server) alterTopicConfigs(c *ada.Context) error {
	req, err := bind[[]kafka.ConfigChange](c)
	if err != nil {
		return err
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return nil, cl.AlterTopicConfigs(c.Request.Context(), c.Request.PathValue("topic"), req)
	})
}

// addPartitions
//
//	@Summary		Add partitions
//	@Description	Raises the topic's partition count to total. Feature: alter_topic.
//	@Tags			topics
//	@Accept			json
//	@Produce		json
//	@Param			cluster	path	string				true	"Cluster name"
//	@Param			topic	path	string				true	"Topic name"
//	@Param			body	body	object{total=int}	true	"New total partition count"
//	@Success		204
//	@Failure		400	{object}	apiError	"Invalid request"
//	@Failure		403	{object}	apiError	"Read-only cluster or no access"
//	@Failure		404	{object}	apiError	"Unknown cluster or topic, or the feature is off for it"
//	@Failure		502	{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/topics/{topic}/partitions [post]
func (s *Server) addPartitions(c *ada.Context) error {
	req, err := bind[struct {
		Total int `json:"total"`
	}](c)
	if err != nil {
		return err
	}

	if req.Total <= 0 {
		return ada.NewHTTPError(http.StatusBadRequest, "total must be positive")
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return nil, cl.AddPartitions(c.Request.Context(), c.Request.PathValue("topic"), req.Total)
	})
}

// deleteRecords
//
//	@Summary		Delete records
//	@Description	Truncates partitions up to (excluding) an offset, a timestamp or the high watermark. Feature: delete_records.
//	@Tags			topics
//	@Accept			json
//	@Produce		json
//	@Param			cluster	path		string						true	"Cluster name"
//	@Param			topic	path		string						true	"Topic name"
//	@Param			body	body		kafka.DeleteRecordsRequest	true	"What to delete"
//	@Success		200		{array}		kafka.DeletedRecords
//	@Failure		400		{object}	apiError	"Invalid request"
//	@Failure		403		{object}	apiError	"Read-only cluster or no access"
//	@Failure		404		{object}	apiError	"Unknown cluster or topic, or the feature is off for it"
//	@Failure		502		{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/topics/{topic}/delete-records [post]
func (s *Server) deleteRecords(c *ada.Context) error {
	req, err := bind[kafka.DeleteRecordsRequest](c)
	if err != nil {
		return err
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return cl.DeleteRecords(c.Request.Context(), c.Request.PathValue("topic"), req)
	})
}

// topicConsumers
//
//	@Summary		Consumer groups of a topic
//	@Description	Groups with committed offsets on the topic, with their lag.
//	@Tags			topics
//	@Produce		json
//	@Param			cluster	path		string	true	"Cluster name"
//	@Param			topic	path		string	true	"Topic name"
//	@Success		200		{array}		kafka.TopicConsumer
//	@Failure		403		{object}	apiError	"No access"
//	@Failure		404		{object}	apiError	"Unknown cluster or topic"
//	@Failure		502		{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/topics/{topic}/consumers [get]
func (s *Server) topicConsumers(c *ada.Context) error {
	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return cl.TopicConsumers(c.Request.Context(), c.Request.PathValue("topic"))
	})
}

// countMessages
//
//	@Summary		Count messages in a topic
//	@Description	How many records a topic holds, from its offsets alone: no record is read, so it is cheap to poll (for example a dead letter topic).
//	@Description	With group, also how many of them that consumer group has not consumed yet.
//	@Description	On compacted or transactional topics the count is of offsets, so it includes removed records and transaction markers.
//	@Tags			topics
//	@Produce		json
//	@Param			cluster	path		string	true	"Cluster name"
//	@Param			topic	path		string	true	"Topic name"	example(orders-dlq)
//	@Param			group	query		string	false	"Consumer group to count unconsumed records for"
//	@Success		200		{object}	kafka.TopicCount
//	@Failure		403		{object}	apiError	"No access to the topic or group"
//	@Failure		404		{object}	apiError	"Unknown cluster, topic or group"
//	@Failure		502		{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/topics/{topic}/count [get]
func (s *Server) countMessages(c *ada.Context) error {
	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return cl.CountMessages(c.Request.Context(), c.Request.PathValue("topic"), c.Request.URL.Query().Get("group"))
	})
}

// topicDoc
//
//	@Summary		Topic documentation
//	@Description	The topic's Markdown documentation page, rendered to HTML. 404 when the topic has no page.
//	@Tags			topics
//	@Produce		json
//	@Param			cluster	path		string	true	"Cluster name"
//	@Param			topic	path		string	true	"Topic name"
//	@Success		200		{object}	kafka.TopicDoc
//	@Failure		404		{object}	apiError	"Unknown cluster or no page for the topic"
//	@Failure		501		{object}	apiError	"No documentation configured for the cluster"
//	@Router			/clusters/{cluster}/topics/{topic}/docs [get]
func (s *Server) topicDoc(c *ada.Context) error {
	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return cl.TopicDoc(c.Request.PathValue("topic"))
	})
}
