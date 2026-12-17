package server

import (
	"net/http"
	"strconv"

	"github.com/rakunlabs/ada"

	"github.com/rakunlabs/kafka-console/internal/kafka"
)

func brokerID(c *ada.Context) (int32, error) {
	n, err := strconv.ParseInt(c.Request.PathValue("broker"), 10, 32)
	if err != nil {
		return 0, ada.NewHTTPError(http.StatusBadRequest, "broker must be a number")
	}

	return int32(n), nil
}

// broker
//
//	@Summary		Get a broker
//	@Description	The broker's configuration and log directories.
//	@Tags			brokers
//	@Produce		json
//	@Param			cluster	path		string	true	"Cluster name"
//	@Param			broker	path		int		true	"Broker ID"
//	@Success		200		{object}	kafka.BrokerDetail
//	@Failure		400		{object}	apiError	"Invalid request"
//	@Failure		403		{object}	apiError	"No access"
//	@Failure		404		{object}	apiError	"Unknown cluster or broker"
//	@Failure		502		{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/brokers/{broker} [get]
func (s *Server) broker(c *ada.Context) error {
	id, err := brokerID(c)
	if err != nil {
		return err
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) { return cl.Broker(c.Request.Context(), id) })
}

// alterBrokerConfigs
//
//	@Summary		Change broker configuration
//	@Description	Sets or deletes dynamic broker config keys. Feature: alter_broker.
//	@Tags			brokers
//	@Accept			json
//	@Produce		json
//	@Param			cluster	path	string					true	"Cluster name"
//	@Param			broker	path	int						true	"Broker ID"
//	@Param			body	body	[]kafka.ConfigChange	true	"Changes"
//	@Success		204
//	@Failure		400	{object}	apiError	"Invalid request"
//	@Failure		403	{object}	apiError	"Read-only cluster or no access"
//	@Failure		404	{object}	apiError	"Unknown cluster, or the feature is off for it"
//	@Failure		502	{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/brokers/{broker}/configs [patch]
func (s *Server) alterBrokerConfigs(c *ada.Context) error {
	id, err := brokerID(c)
	if err != nil {
		return err
	}

	req, err := bind[[]kafka.ConfigChange](c)
	if err != nil {
		return err
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return nil, cl.AlterBrokerConfigs(c.Request.Context(), id, req)
	})
}

// ─── Partition placement ──────────────────────────────────

// reassign
//
//	@Summary		Reassign partition replicas
//	@Description	Moves replicas of a topic's partitions between brokers, or cancels moves in progress. Feature: alter_broker.
//	@Tags			brokers
//	@Accept			json
//	@Produce		json
//	@Param			cluster	path		string					true	"Cluster name"
//	@Param			topic	path		string					true	"Topic name"
//	@Param			body	body		kafka.ReassignRequest	true	"Reassignment"
//	@Success		200		{array}		kafka.ReassignResult
//	@Failure		400		{object}	apiError	"Invalid request"
//	@Failure		403		{object}	apiError	"Read-only cluster or no access"
//	@Failure		404		{object}	apiError	"Unknown cluster or topic, or the feature is off for it"
//	@Failure		409		{object}	apiError	"Conflicting state in Kafka"
//	@Failure		502		{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/topics/{topic}/reassign [post]
func (s *Server) reassign(c *ada.Context) error {
	req, err := bind[kafka.ReassignRequest](c)
	if err != nil {
		return err
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return cl.Reassign(c.Request.Context(), c.Request.PathValue("topic"), req)
	})
}

// reassignments
//
//	@Summary	Reassignments in progress
//	@Tags		brokers
//	@Produce	json
//	@Param		cluster	path		string	true	"Cluster name"
//	@Param		topic	path		string	true	"Topic name"
//	@Success	200		{array}		kafka.PartitionMove
//	@Failure	403		{object}	apiError	"No access"
//	@Failure	404		{object}	apiError	"Unknown cluster or topic"
//	@Failure	502		{object}	apiError	"Kafka error"
//	@Router		/clusters/{cluster}/topics/{topic}/reassignments [get]
func (s *Server) reassignments(c *ada.Context) error {
	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return cl.Reassignments(c.Request.Context(), c.Request.PathValue("topic"))
	})
}

// balancePlan
//
//	@Summary		Plan a balanced replica placement
//	@Description	Suggests a replica placement spreading the topic evenly over the brokers. Changes nothing. Feature: alter_broker.
//	@Tags			brokers
//	@Produce		json
//	@Param			cluster	path		string	true	"Cluster name"
//	@Param			topic	path		string	true	"Topic name"
//	@Success		200		{array}		kafka.Reassignment
//	@Failure		403		{object}	apiError	"No access"
//	@Failure		404		{object}	apiError	"Unknown cluster or topic, or the feature is off for it"
//	@Failure		502		{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/topics/{topic}/balance-plan [get]
func (s *Server) balancePlan(c *ada.Context) error {
	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return cl.BalancePlan(c.Request.Context(), c.Request.PathValue("topic"))
	})
}

// electLeaders
//
//	@Summary		Elect preferred leaders
//	@Description	Makes each partition's preferred replica its leader again. Feature: alter_broker.
//	@Tags			brokers
//	@Accept			json
//	@Produce		json
//	@Param			cluster	path		string						true	"Cluster name"
//	@Param			topic	path		string						true	"Topic name"
//	@Param			body	body		object{partitions=[]int}	true	"Partitions; empty means all"
//	@Success		200		{array}		kafka.ReassignResult
//	@Failure		400		{object}	apiError	"Invalid request"
//	@Failure		403		{object}	apiError	"Read-only cluster or no access"
//	@Failure		404		{object}	apiError	"Unknown cluster or topic, or the feature is off for it"
//	@Failure		502		{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/topics/{topic}/elect-leaders [post]
func (s *Server) electLeaders(c *ada.Context) error {
	req, err := bind[struct {
		Partitions []int32 `json:"partitions"`
	}](c)
	if err != nil {
		return err
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return cl.ElectPreferredLeaders(c.Request.Context(), c.Request.PathValue("topic"), req.Partitions)
	})
}
