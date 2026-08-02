package server

import (
	"net/http"
)

// openAPISpec is the canonical OpenAPI 3.0 contract the Go REST API
// exposes.  It is the source of truth for /openapi.json, the SPA
// client generator (openapi-typescript) and the curl smoke tests.
//
// Keep paths, methods and response shapes in lock-step with the chi
// router in server.go's routes() — when one moves, move the other.

const openAPISpec = `{
  "openapi": "3.0.3",
  "info": {
    "title": "绩效月结到数编排助手 REST API",
    "version": "phase4-t12",
    "description": "REST API for the dry-run orchestration assistant.  Submit trials, list scheduler adapters, fetch keep/discard logs, sign / promote trials through the dual-signature gate.",
    "license": { "name": "MIT" }
  },
  "servers": [
    { "url": "http://127.0.0.1:8080", "description": "Local development" }
  ],
  "tags": [
    { "name": "health", "description": "Liveness and readiness probes" },
    { "name": "schedulers", "description": "Scheduler adapter registry" },
    { "name": "trials", "description": "Trial submission, listing and inspection" },
    { "name": "gate", "description": "Dual-signature promotion gate" },
    { "name": "docs", "description": "Self-describing API contract" }
  ],
  "paths": {
    "/health": {
      "get": {
        "tags": ["health"],
        "summary": "Liveness probe",
        "responses": {
          "200": {
            "description": "Process is alive",
            "content": {
              "application/json": {
                "schema": { "$ref": "#/components/schemas/Health" }
              }
            }
          }
        }
      }
    },
    "/ready": {
      "get": {
        "tags": ["health"],
        "summary": "Readiness probe — verifies all adapters resolve",
        "responses": {
          "200": { "description": "Ready to accept trials" },
          "503": { "description": "Degraded — at least one adapter failed to resolve" }
        }
      }
    },
    "/v1/schedulers": {
      "get": {
        "tags": ["schedulers"],
        "summary": "List scheduler adapters",
        "responses": {
          "200": {
            "description": "List of known scheduler names",
            "content": {
              "application/json": {
                "schema": {
                  "type": "object",
                  "properties": {
                    "schedulers": {
                      "type": "array",
                      "items": { "type": "string" }
                    }
                  }
                }
              }
            }
          }
        }
      }
    },
    "/v1/trials": {
      "get": {
        "tags": ["trials"],
        "summary": "List trials with filter, sort, pagination",
        "parameters": [
          { "name": "state",   "in": "query", "schema": { "type": "string" }, "description": "Filter by trial state (accepted|running|completed|failed)" },
          { "name": "trigger", "in": "query", "schema": { "type": "string" }, "description": "Filter by trigger source (manual|fail_webhook|scheduled)" },
          { "name": "gate",    "in": "query", "schema": { "type": "string" }, "description": "Filter by gate state (draft|statistician_signed|ops_signed|approved)" },
          { "name": "min_score", "in": "query", "schema": { "type": "number" } },
          { "name": "max_score", "in": "query", "schema": { "type": "number" } },
          { "name": "sort",    "in": "query", "schema": { "type": "string" }, "description": "score|started_at|updated_at" },
          { "name": "dir",     "in": "query", "schema": { "type": "string" }, "description": "asc|desc" },
          { "name": "limit",   "in": "query", "schema": { "type": "integer", "minimum": 1, "maximum": 200 } },
          { "name": "offset",  "in": "query", "schema": { "type": "integer", "minimum": 0 } }
        ],
        "responses": { "200": { "description": "List of trials" } }
      },
      "post": {
        "tags": ["trials"],
        "summary": "Submit a new trial",
        "requestBody": {
          "required": true,
          "content": {
            "application/json": {
              "schema": { "$ref": "#/components/schemas/TrialRequest" }
            }
          }
        },
        "responses": {
          "201": { "description": "Trial created and processed synchronously" },
          "400": { "description": "Invalid request body" },
          "502": { "description": "Worker bridge failed — runs/<id>/keep_discard.log is preserved" }
        }
      }
    },
    "/v1/trials/{id}": {
      "get": {
        "tags": ["trials"],
        "summary": "Get trial status",
        "parameters": [
          { "name": "id", "in": "path", "required": true, "schema": { "type": "string" } }
        ],
        "responses": {
          "200": { "description": "Trial record" },
          "404": { "description": "Trial not found" }
        }
      }
    },
    "/v1/trials/{id}/patch": {
      "get": {
        "tags": ["trials"],
        "summary": "Get the dry-run patch for a trial",
        "parameters": [
          { "name": "id", "in": "path", "required": true, "schema": { "type": "string" } }
        ],
        "responses": {
          "200": { "description": "Dry-run patch" },
          "404": { "description": "Trial or patch not found" },
          "409": { "description": "Trial state does not allow patch retrieval" }
        }
      }
    },
    "/v1/trials/{id}/log": {
      "get": {
        "tags": ["trials"],
        "summary": "Read the keep/discard log for a trial",
        "parameters": [
          { "name": "id", "in": "path", "required": true, "schema": { "type": "string" } }
        ],
        "responses": {
          "200": { "description": "Array of keep/discard log rows" }
        }
      }
    },
    "/v1/trials/{id}/dryrun": {
      "get": {
        "tags": ["trials"],
        "summary": "Render the dry-run via the adapter",
        "parameters": [
          { "name": "id", "in": "path", "required": true, "schema": { "type": "string" } }
        ],
        "responses": {
          "200": { "description": "Adapter dry-run output" },
          "404": { "description": "Trial or patch not found" },
          "422": { "description": "Adapter unsupported for this scheduler" }
        }
      }
    },
    "/v1/trials/{id}/sign": {
      "post": {
        "tags": ["gate"],
        "summary": "Record one reviewer signature",
        "parameters": [
          { "name": "id", "in": "path", "required": true, "schema": { "type": "string" } }
        ],
        "requestBody": {
          "required": true,
          "content": {
            "application/json": {
              "schema": { "$ref": "#/components/schemas/SignRequest" }
            }
          }
        },
        "responses": {
          "200": { "description": "Signature recorded" },
          "403": { "description": "Missing or invalid API key" },
          "409": { "description": "Illegal state transition (out-of-order or duplicate signature)" }
        }
      }
    },
    "/v1/trials/{id}/promote": {
      "post": {
        "tags": ["gate"],
        "summary": "Promote to execution patch after both signatures are present",
        "parameters": [
          { "name": "id", "in": "path", "required": true, "schema": { "type": "string" } }
        ],
        "requestBody": {
          "required": true,
          "content": {
            "application/json": {
              "schema": { "$ref": "#/components/schemas/PromoteRequest" }
            }
          }
        },
        "responses": {
          "200": { "description": "Execution patch generated and notifications rendered" },
          "403": { "description": "Signoff incomplete or plan_hash mismatch" }
        }
      }
    },
    "/docs": {
      "get": {
        "tags": ["docs"],
        "summary": "Swagger UI for this API",
        "responses": {
          "200": {
            "description": "HTML page rendering /openapi.json",
            "content": { "text/html": { "schema": { "type": "string" } } }
          }
        }
      }
    },
    "/openapi.json": {
      "get": {
        "tags": ["docs"],
        "summary": "OpenAPI 3.0 JSON contract",
        "responses": {
          "200": {
            "description": "OpenAPI document",
            "content": { "application/json": { "schema": { "type": "object" } } }
          }
        }
      }
    }
  },
  "components": {
    "schemas": {
      "Health": {
        "type": "object",
        "properties": {
          "status":       { "type": "string" },
          "service":      { "type": "string" },
          "build":        { "type": "string" },
          "started_at":   { "type": "string", "format": "date-time" },
          "dependencies": { "type": "object", "additionalProperties": { "type": "string" } }
        }
      },
      "TrialRequest": {
        "type": "object",
        "required": ["target_scheduler", "op", "baseline_node_id", "candidate_node_id", "mutation_key"],
        "properties": {
          "target_scheduler":  { "type": "string", "enum": ["airflow", "dolphinscheduler", "tds"] },
          "op":                { "type": "string", "enum": ["patch_dag_node", "patch_retry_edge", "patch_skip_until"] },
          "baseline_node_id":  { "type": "string" },
          "candidate_node_id": { "type": "string" },
          "mutation_key":      { "type": "string", "enum": ["wait_seconds", "retry_edge", "skip_until"] },
          "mutation_value":    { "type": ["string", "number", "array", "object", "null"] },
          "time_budget_sec":   { "type": "integer", "minimum": 0, "maximum": 60 },
          "trigger":           { "type": "string", "enum": ["manual", "fail_webhook", "scheduled"] }
        }
      },
      "SignRequest": {
        "type": "object",
        "required": ["api_key", "role", "plan_hash"],
        "properties": {
          "api_key":   { "type": "string", "description": "Reviewer API key (header X-KCO-API-Key also accepted)" },
          "role":      { "type": "string", "enum": ["statistician", "ops"] },
          "signer":    { "type": "string" },
          "plan_hash": { "type": "string", "pattern": "^[0-9a-f]{64}$" }
        }
      },
      "PromoteRequest": {
        "type": "object",
        "required": ["api_key", "plan_hash"],
        "properties": {
          "api_key":   { "type": "string" },
          "plan_hash": { "type": "string", "pattern": "^[0-9a-f]{64}$" },
          "statistician_signature": { "type": "string" },
          "ops_signature":          { "type": "string" }
        }
      }
    }
  }
}`

// handleOpenAPISpec returns the full OpenAPI 3.0 JSON contract.  The
// SPA's openapi-typescript generator points at this URL; the curl
// smoke test asserts a valid JSON response with the canonical paths.
func (s *Server) handleOpenAPISpec(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(openAPISpec))
}