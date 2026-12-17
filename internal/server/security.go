package server

import (
	"github.com/rakunlabs/ada"

	"github.com/rakunlabs/kafka-console/internal/kafka"
)

// acls
//
//	@Summary		List ACLs
//	@Description	Every ACL, or with resource_type those that apply to one resource: its exact name, prefixes covering it and the * wildcard. Feature: security.
//	@Tags			security
//	@Produce		json
//	@Param			cluster			path		string	true	"Cluster name"
//	@Param			resource_type	query		string	false	"Resource type"	Enums(TOPIC, GROUP, CLUSTER, TRANSACTIONAL_ID)
//	@Param			resource_name	query		string	false	"Resource name, with resource_type"
//	@Success		200				{array}		kafka.ACL
//	@Failure		400				{object}	apiError	"Invalid request"
//	@Failure		403				{object}	apiError	"No access"
//	@Failure		404				{object}	apiError	"Unknown cluster, or the feature is off for it"
//	@Failure		502				{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/acls [get]
func (s *Server) acls(c *ada.Context) error {
	q := c.Request.URL.Query()
	if q.Has("resource_type") {
		r := kafka.ACLFor{Type: q.Get("resource_type"), Name: q.Get("resource_name")}

		return s.handle(c, func(cl *kafka.Client) (any, error) { return cl.ResourceACLs(c.Request.Context(), r) })
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) { return cl.ACLs(c.Request.Context()) })
}

// createACLs
//
//	@Summary		Create ACLs
//	@Description	Feature: security.
//	@Tags			security
//	@Accept			json
//	@Produce		json
//	@Param			cluster	path	string		true	"Cluster name"
//	@Param			body	body	[]kafka.ACL	true	"ACLs"
//	@Success		204
//	@Failure		400	{object}	apiError	"Invalid request"
//	@Failure		403	{object}	apiError	"Read-only cluster or no access"
//	@Failure		404	{object}	apiError	"Unknown cluster, or the feature is off for it"
//	@Failure		502	{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/acls [post]
func (s *Server) createACLs(c *ada.Context) error {
	req, err := bind[[]kafka.ACL](c)
	if err != nil {
		return err
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) { return nil, cl.CreateACLs(c.Request.Context(), req) })
}

// deleteACL
//
//	@Summary		Delete ACLs
//	@Description	Deletes the ACLs matching the given one. Feature: security.
//	@Tags			security
//	@Accept			json
//	@Produce		json
//	@Param			cluster	path		string		true	"Cluster name"
//	@Param			body	body		kafka.ACL	true	"ACL to match"
//	@Success		200		{object}	object{deleted=int}
//	@Failure		400		{object}	apiError	"Invalid request"
//	@Failure		403		{object}	apiError	"Read-only cluster or no access"
//	@Failure		404		{object}	apiError	"Unknown cluster, or the feature is off for it"
//	@Failure		502		{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/acls/delete [post]
func (s *Server) deleteACL(c *ada.Context) error {
	req, err := bind[kafka.ACL](c)
	if err != nil {
		return err
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) {
		n, err := cl.DeleteACL(c.Request.Context(), req)
		if err != nil {
			return nil, err
		}

		return map[string]int{"deleted": n}, nil
	})
}

// users
//
//	@Summary		List SCRAM users
//	@Description	Feature: security.
//	@Tags			security
//	@Produce		json
//	@Param			cluster	path		string	true	"Cluster name"
//	@Success		200		{array}		kafka.User
//	@Failure		403		{object}	apiError	"No access"
//	@Failure		404		{object}	apiError	"Unknown cluster, or the feature is off for it"
//	@Failure		502		{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/users [get]
func (s *Server) users(c *ada.Context) error {
	return s.handle(c, func(cl *kafka.Client) (any, error) { return cl.Users(c.Request.Context()) })
}

// upsertUser
//
//	@Summary		Create or update a SCRAM user
//	@Description	Feature: security.
//	@Tags			security
//	@Accept			json
//	@Produce		json
//	@Param			cluster	path	string					true	"Cluster name"
//	@Param			body	body	kafka.UpsertUserRequest	true	"User"
//	@Success		204
//	@Failure		400	{object}	apiError	"Invalid request"
//	@Failure		403	{object}	apiError	"Read-only cluster or no access"
//	@Failure		404	{object}	apiError	"Unknown cluster, or the feature is off for it"
//	@Failure		502	{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/users [post]
func (s *Server) upsertUser(c *ada.Context) error {
	req, err := bind[kafka.UpsertUserRequest](c)
	if err != nil {
		return err
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) { return nil, cl.UpsertUser(c.Request.Context(), req) })
}

// deleteUser
//
//	@Summary		Delete a SCRAM user
//	@Description	Without mechanism, removes every credential the user has. Feature: security.
//	@Tags			security
//	@Produce		json
//	@Param			cluster		path	string	true	"Cluster name"
//	@Param			user		path	string	true	"User name"
//	@Param			mechanism	query	string	false	"Credential to remove"	Enums(SCRAM-SHA-256, SCRAM-SHA-512)
//	@Success		204
//	@Failure		400	{object}	apiError	"Invalid request"
//	@Failure		403	{object}	apiError	"Read-only cluster or no access"
//	@Failure		404	{object}	apiError	"Unknown cluster, or the feature is off for it"
//	@Failure		502	{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/users/{user} [delete]
func (s *Server) deleteUser(c *ada.Context) error {
	return s.handle(c, func(cl *kafka.Client) (any, error) {
		return nil, cl.DeleteUser(c.Request.Context(), c.Request.PathValue("user"), c.Request.URL.Query().Get("mechanism"))
	})
}

// quotas
//
//	@Summary		List client quotas
//	@Description	Feature: security.
//	@Tags			security
//	@Produce		json
//	@Param			cluster	path		string	true	"Cluster name"
//	@Success		200		{array}		kafka.Quota
//	@Failure		403		{object}	apiError	"No access"
//	@Failure		404		{object}	apiError	"Unknown cluster, or the feature is off for it"
//	@Failure		502		{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/quotas [get]
func (s *Server) quotas(c *ada.Context) error {
	return s.handle(c, func(cl *kafka.Client) (any, error) { return cl.Quotas(c.Request.Context()) })
}

// alterQuota
//
//	@Summary		Change a client quota
//	@Description	Sets and removes quota keys of one entity. Feature: security.
//	@Tags			security
//	@Accept			json
//	@Produce		json
//	@Param			cluster	path	string					true	"Cluster name"
//	@Param			body	body	kafka.AlterQuotaRequest	true	"Entity and changes"
//	@Success		204
//	@Failure		400	{object}	apiError	"Invalid request"
//	@Failure		403	{object}	apiError	"Read-only cluster or no access"
//	@Failure		404	{object}	apiError	"Unknown cluster, or the feature is off for it"
//	@Failure		502	{object}	apiError	"Kafka error"
//	@Router			/clusters/{cluster}/quotas [post]
func (s *Server) alterQuota(c *ada.Context) error {
	req, err := bind[kafka.AlterQuotaRequest](c)
	if err != nil {
		return err
	}

	return s.handle(c, func(cl *kafka.Client) (any, error) { return nil, cl.AlterQuota(c.Request.Context(), req) })
}
