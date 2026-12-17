package server

import (
	"net/http"
	"strconv"

	"github.com/rakunlabs/ada"

	"github.com/rakunlabs/kafka-console/internal/kafka"
)

// schemaRegistry
//
//	@Summary		List subjects
//	@Description	The registry's subjects with their latest version and compatibility.
//	@Tags			schemas
//	@Produce		json
//	@Param			cluster	path		string	true	"Cluster name"
//	@Param			q		query		string	false	"Keep subjects whose name contains this text"
//	@Param			type	query		string	false	"Keep subjects of this schema type"	Enums(AVRO, PROTOBUF, JSON)
//	@Param			context	query		string	false	"Registry context: . for the default, .name for a named one; empty keeps all"
//	@Param			deleted	query		bool	false	"Include soft-deleted subjects"
//	@Param			offset	query		int		false	"Items to skip"							minimum(0)
//	@Param			limit	query		int		false	"Page size, at most 500 (default 500)"	minimum(0)
//	@Success		200		{object}	kafka.RegistryOverview
//	@Failure		400		{object}	apiError	"Invalid request"
//	@Failure		404		{object}	apiError	"Unknown cluster"
//	@Failure		501		{object}	apiError	"No Schema Registry configured for the cluster"
//	@Failure		502		{object}	apiError	"Kafka or Schema Registry error"
//	@Router			/clusters/{cluster}/schemas [get]
func (s *Server) schemaRegistry(c *ada.Context) error {
	q := c.Request.URL.Query()
	query := kafka.RegistryQuery{ShowDeleted: q.Get("deleted") == "true", Search: q.Get("q"), Type: q.Get("type"), Context: q.Get("context")}

	var err error
	if query.Offset, query.Limit, err = pageParams(q); err != nil {
		return err
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return cl.Registry(c.Request.Context(), query)
	})
}

// subject
//
//	@Summary		Get a subject
//	@Description	Every version of the subject's schema and its compatibility.
//	@Tags			schemas
//	@Produce		json
//	@Param			cluster	path		string	true	"Cluster name"
//	@Param			subject	path		string	true	"Subject name"
//	@Success		200		{object}	kafka.SubjectDetail
//	@Failure		404		{object}	apiError	"Unknown cluster or subject"
//	@Failure		501		{object}	apiError	"No Schema Registry configured for the cluster"
//	@Failure		502		{object}	apiError	"Kafka or Schema Registry error"
//	@Router			/clusters/{cluster}/schemas/subjects/{subject} [get]
func (s *Server) subject(c *ada.Context) error {
	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return cl.Subject(c.Request.Context(), c.Request.PathValue("subject"))
	})
}

// createSchema
//
//	@Summary		Register a schema
//	@Description	Registers a schema under a subject; an identical one returns the existing version.
//	@Tags			schemas
//	@Accept			json
//	@Produce		json
//	@Param			cluster	path		string						true	"Cluster name"
//	@Param			body	body		kafka.CreateSchemaRequest	true	"Schema"
//	@Success		200		{object}	kafka.SchemaVersion
//	@Failure		400		{object}	apiError	"Invalid request"
//	@Failure		403		{object}	apiError	"Read-only cluster"
//	@Failure		404		{object}	apiError	"Unknown cluster"
//	@Failure		409		{object}	apiError	"Conflicting state in Kafka"
//	@Failure		501		{object}	apiError	"No Schema Registry configured for the cluster"
//	@Failure		502		{object}	apiError	"Kafka or Schema Registry error"
//	@Router			/clusters/{cluster}/schemas [post]
func (s *Server) createSchema(c *ada.Context) error {
	req, err := bind[kafka.CreateSchemaRequest](c)
	if err != nil {
		return err
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) { return cl.CreateSchema(c.Request.Context(), req) })
}

// checkCompatibility
//
//	@Summary		Check schema compatibility
//	@Description	Tests a schema against the subject's compatibility rules without registering it.
//	@Tags			schemas
//	@Accept			json
//	@Produce		json
//	@Param			cluster	path		string						true	"Cluster name"
//	@Param			body	body		kafka.CreateSchemaRequest	true	"Schema"
//	@Success		200		{object}	kafka.CompatibilityCheck
//	@Failure		400		{object}	apiError	"Invalid request"
//	@Failure		404		{object}	apiError	"Unknown cluster"
//	@Failure		501		{object}	apiError	"No Schema Registry configured for the cluster"
//	@Failure		502		{object}	apiError	"Kafka or Schema Registry error"
//	@Router			/clusters/{cluster}/schemas/check [post]
func (s *Server) checkCompatibility(c *ada.Context) error {
	req, err := bind[kafka.CreateSchemaRequest](c)
	if err != nil {
		return err
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) { return cl.CheckCompatibility(c.Request.Context(), req) })
}

type compatibilityBody struct {
	Level string `json:"level"`
}

// setGlobalCompatibility
//
//	@Summary	Set the global compatibility level
//	@Tags		schemas
//	@Accept		json
//	@Produce	json
//	@Param		cluster	path	string					true	"Cluster name"
//	@Param		body	body	object{level=string}	true	"Compatibility level: BACKWARD, BACKWARD_TRANSITIVE, FORWARD, FORWARD_TRANSITIVE, FULL, FULL_TRANSITIVE, NONE, or DEFAULT (empty) to remove the override"
//	@Success	204
//	@Failure	400	{object}	apiError	"Invalid request"
//	@Failure	403	{object}	apiError	"Read-only cluster"
//	@Failure	404	{object}	apiError	"Unknown cluster"
//	@Failure	501	{object}	apiError	"No Schema Registry configured for the cluster"
//	@Failure	502	{object}	apiError	"Kafka or Schema Registry error"
//	@Router		/clusters/{cluster}/schemas/compatibility [put]
func (s *Server) setGlobalCompatibility(c *ada.Context) error {
	req, err := bind[compatibilityBody](c)
	if err != nil {
		return err
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return nil, cl.SetCompatibility(c.Request.Context(), "", req.Level)
	})
}

// setCompatibility
//
//	@Summary	Set a subject's compatibility level
//	@Tags		schemas
//	@Accept		json
//	@Produce	json
//	@Param		cluster	path	string					true	"Cluster name"
//	@Param		subject	path	string					true	"Subject name"
//	@Param		body	body	object{level=string}	true	"Compatibility level: BACKWARD, BACKWARD_TRANSITIVE, FORWARD, FORWARD_TRANSITIVE, FULL, FULL_TRANSITIVE, NONE, or DEFAULT (empty) to remove the override"
//	@Success	204
//	@Failure	400	{object}	apiError	"Invalid request"
//	@Failure	403	{object}	apiError	"Read-only cluster"
//	@Failure	404	{object}	apiError	"Unknown cluster"
//	@Failure	501	{object}	apiError	"No Schema Registry configured for the cluster"
//	@Failure	502	{object}	apiError	"Kafka or Schema Registry error"
//	@Router		/clusters/{cluster}/schemas/subjects/{subject}/compatibility [put]
func (s *Server) setCompatibility(c *ada.Context) error {
	req, err := bind[compatibilityBody](c)
	if err != nil {
		return err
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return nil, cl.SetCompatibility(c.Request.Context(), c.Request.PathValue("subject"), req.Level)
	})
}

// deleteSubject
//
//	@Summary		Delete a subject
//	@Description	Soft-deletes every version; permanent removes a soft-deleted subject for good.
//	@Tags			schemas
//	@Produce		json
//	@Param			cluster		path	string	true	"Cluster name"
//	@Param			subject		path	string	true	"Subject name"
//	@Param			permanent	query	bool	false	"Hard delete"
//	@Success		204
//	@Failure		403	{object}	apiError	"Read-only cluster"
//	@Failure		404	{object}	apiError	"Unknown cluster or subject"
//	@Failure		501	{object}	apiError	"No Schema Registry configured for the cluster"
//	@Failure		502	{object}	apiError	"Kafka or Schema Registry error"
//	@Router			/clusters/{cluster}/schemas/subjects/{subject} [delete]
func (s *Server) deleteSubject(c *ada.Context) error {
	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return nil, cl.DeleteSubject(c.Request.Context(), c.Request.PathValue("subject"), c.Request.URL.Query().Get("permanent") == "true")
	})
}

// deleteSchemaVersion
//
//	@Summary		Delete a schema version
//	@Description	Soft-deletes one version; permanent removes a soft-deleted version for good.
//	@Tags			schemas
//	@Produce		json
//	@Param			cluster		path	string	true	"Cluster name"
//	@Param			subject		path	string	true	"Subject name"
//	@Param			version		path	int		true	"Version number"
//	@Param			permanent	query	bool	false	"Hard delete"
//	@Success		204
//	@Failure		400	{object}	apiError	"Invalid request"
//	@Failure		403	{object}	apiError	"Read-only cluster"
//	@Failure		404	{object}	apiError	"Unknown cluster, subject or version"
//	@Failure		501	{object}	apiError	"No Schema Registry configured for the cluster"
//	@Failure		502	{object}	apiError	"Kafka or Schema Registry error"
//	@Router			/clusters/{cluster}/schemas/subjects/{subject}/versions/{version} [delete]
func (s *Server) deleteSchemaVersion(c *ada.Context) error {
	version, err := strconv.Atoi(c.Request.PathValue("version"))
	if err != nil {
		return ada.NewHTTPError(http.StatusBadRequest, "version must be a number")
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return nil, cl.DeleteSchemaVersion(c.Request.Context(), c.Request.PathValue("subject"), version,
			c.Request.URL.Query().Get("permanent") == "true")
	})
}
