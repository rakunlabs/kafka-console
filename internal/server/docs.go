package server

import (
	"net/http"

	"github.com/rakunlabs/ada"
	"github.com/rakunlabs/ada/handler/swagger"

	"github.com/rakunlabs/kafka-console/internal/config"
	_ "github.com/rakunlabs/kafka-console/internal/server/docs" // the generated spec, registered for swagger
)

//go:generate go tool swag init --quiet --parseInternal --outputTypes go,json -g docs.go -d ./,../kafka,../script -o docs

// @title						kafka-console API
// @description				The JSON API the kafka-console UI uses. Every path is under a cluster name from the configuration.
// @description				Reads (GET) are safe to call from scripts. Writes are logged with the caller from the proxy's user header.
// @description				Errors are JSON: {"message": "..."}.
// @BasePath					/api/v1
// @tag.name					topics
// @tag.description			Topics, their configuration and record counts
// @tag.name					messages
// @tag.description			Reading, producing and replaying records
// @tag.name					groups
// @tag.description			Consumer groups, lag and offsets
// @tag.name					brokers
// @tag.name					security
// @tag.description			ACLs, SCRAM users and quotas (feature: security)
// @tag.name					schemas
// @tag.description			Schema Registry
// @tag.name					cluster
// @tag.name					console

// docsPath is where the Swagger UI is served, below the base path.
const docsPath = "/api/docs"

// mountDocs serves the Swagger UI and its spec. The spec's base path follows
// server.base_path, so Try it out calls the right URLs behind a proxy.
func mountDocs(root *ada.Mux, base string) {
	h := swagger.Handler(
		swagger.WithVersion(config.Version),
		swagger.WithBasePath(base+apiPrefix),
	)

	root.HandleFunc(docsPath, func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, base+docsPath+"/", http.StatusMovedPermanently)
	})
	root.HandleFuncWildcard(docsPath+"/", h)
}

// apiError is the body of every error answer. Only the annotations use it;
// ada writes the same shape itself.
type apiError struct { //nolint:unused // referenced by the swag annotations
	Message string `json:"message" example:"topic \"orders-dlq\"; not found"`
}
