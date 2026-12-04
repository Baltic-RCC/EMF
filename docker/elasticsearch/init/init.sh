#!/usr/bin/env bash
# Provisions Elasticsearch for EMF: reference indices and their data, enrich policies, ingest pipelines, index templates,
# kibana_system password and an API key of the elastic superuser for EMF tools, which authenticate
# with API keys only (written to ${SECRETS_DIR}/elasticsearch_api_key).
# Idempotent - safe to run on every "compose up"; an existing valid API key is reused.
set -euo pipefail

INIT_DIR="$(cd "$(dirname "$0")" && pwd)"
API_KEY_FILE="${SECRETS_DIR}/elasticsearch_api_key"

log() { echo "[elasticsearch-init] $*"; }

# es <METHOD> <PATH> [curl args...] - call Elasticsearch as the elastic superuser, fail on HTTP errors
es() {
    local method="$1" path="$2" body status
    shift 2
    # Error body goes to stderr, so it is shown even when the caller discards the output
    body="$(curl -sS --fail-with-body -u "elastic:${ELASTIC_PASSWORD}" -H "Content-Type: application/json" \
        -X "${method}" "${ELASTICSEARCH_URL}${path}" "$@")" || { status=$?; echo "${body}" >&2; return "${status}"; }
    echo "${body}"
}

# put_each <API PATH PREFIX> <DIR> - PUT every <name>.json in DIR to <PREFIX>/<name> (empty DIR is skipped)
put_each() {
    local prefix="$1" dir="$2" file name
    for file in "${dir}"/*.json; do
        [ -e "${file}" ] || continue
        name="$(basename "${file}" .json)"
        log "PUT ${prefix}/${name}"
        es PUT "${prefix}/${name}" --data-binary "@${file}" > /dev/null
    done
}

# json_array_to_bulk <FILE> - convert a JSON array of objects to a _bulk body, one "index" action per object
# (the image has no jq or python; whitespace outside strings is dropped, strings are copied as they are)
json_array_to_bulk() {
    tr -d '\r' < "$1" | awk '
        BEGIN { depth = 0; in_str = 0; esc = 0; doc = "" }
        {
            line = $0 "\n"
            for (i = 1; i <= length(line); i++) {
                c = substr(line, i, 1)
                if (in_str) {
                    doc = doc c
                    if (esc) esc = 0
                    else if (c == "\\") esc = 1
                    else if (c == "\"") in_str = 0
                    continue
                }
                if (c ~ /[ \t\n]/) continue
                if (c == "[" || c == "{") depth++
                if (depth >= 2) doc = doc c
                if (c == "\"") in_str = 1
                if (c == "]" || c == "}") {
                    depth--
                    if (depth == 1 && c == "}") { print "{\"index\":{}}"; print doc; doc = "" }
                }
            }
        }'
}

log "Waiting for cluster at ${ELASTICSEARCH_URL}"
# Wait up to 5 minutes - containers may be started all at once (e.g. Podman Desktop group start),
# without compose waiting for the service healthcheck first
for attempt in $(seq 1 150); do
    if es GET "/_cluster/health?wait_for_status=yellow&timeout=5s" > /dev/null 2>&1; then
        break
    fi
    if [ "${attempt}" -eq 150 ]; then
        log "Elasticsearch did not become available"
        exit 1
    fi
    sleep 2
done

# Order matters: enrich policies read reference indices, ingest pipelines need executed enrich policies,
# index templates can reference pipelines via "index.default_pipeline"

# Empty reference indices, created only when missing - existing ones (and data loaded into them) are kept.
# Fields are mapped dynamically when data comes in; a line may add the body of PUT /<index> after the name
# (e.g. a mapping an enrich policy needs before the index has data)
log "Creating reference indices"
tr -d '\r' < "${INIT_DIR}/reference-indices.txt" | grep -Ev '^\s*(#|$)' | while read -r index body; do
    status="$(curl -s -o /dev/null -w '%{http_code}' -u "elastic:${ELASTIC_PASSWORD}" -I "${ELASTICSEARCH_URL}/${index}")"
    if [ "${status}" = "200" ]; then
        log "Index ${index} already exists"
    else
        log "PUT /${index}"
        es PUT "/${index}" ${body:+--data-binary "${body}"} > /dev/null
    fi
done

# Reference data indices are recreated from their files on every run (dynamic mappings), so changes to the
# files under config/ are picked up
log "Loading reference data"
# Files use dotted keys ("area.name") - stored as nested objects, the form enrich processors and pipelines expect
es PUT "/_ingest/pipeline/emf-reference-data" --data-binary \
    '{"description": "Reference data load by elasticsearch-init", "processors": [{"dot_expander": {"field": "*"}}]}' > /dev/null
while read -r index file; do
    log "Recreating ${index} from config/${file}"
    es DELETE "/${index}?ignore_unavailable=true" > /dev/null
    response="$(json_array_to_bulk "${CONFIG_DIR}/${file}" | es POST "/${index}/_bulk?refresh=true&pipeline=emf-reference-data" --data-binary @-)"
    if echo "${response}" | grep -q '"errors":true'; then
        log "Bulk load into ${index} failed: ${response}"
        exit 1
    fi
    log "Loaded $(es GET "/${index}/_count" | sed -n 's/.*"count":\([0-9]*\).*/\1/p') documents into ${index}"
done < <(tr -d '\r' < "${INIT_DIR}/reference-data.txt" | grep -Ev '^\s*(#|$)')

# Enrich policies cannot be updated - an existing one is kept, only executed again to pick up data
# loaded into its source indices since the last run.
# Policies and pipelines only warn on failure: a policy whose source index has no data (so no mapping) can't be
# created, and pipelines using it neither - that must not stop the rest of the provisioning
log "Creating enrich policies"
for file in "${INIT_DIR}"/enrich-policies/*.json; do
    [ -e "${file}" ] || continue
    policy="$(basename "${file}" .json)"
    if es GET "/_enrich/policy/${policy}" | grep -q '"config"'; then
        log "Enrich policy ${policy} already exists"
    else
        log "PUT /_enrich/policy/${policy}"
        if ! es PUT "/_enrich/policy/${policy}" --data-binary "@${file}" > /dev/null; then
            log "WARNING: enrich policy ${policy} not created - does its source index have data?"
            continue
        fi
    fi
    log "POST /_enrich/policy/${policy}/_execute"
    es POST "/_enrich/policy/${policy}/_execute?wait_for_completion=true" > /dev/null \
        || log "WARNING: enrich policy ${policy} not executed - does its source index have data?"
done

log "Creating ingest pipelines"
for file in "${INIT_DIR}"/ingest-pipelines/*.json; do
    [ -e "${file}" ] || continue
    pipeline="$(basename "${file}" .json)"
    log "PUT /_ingest/pipeline/${pipeline}"
    es PUT "/_ingest/pipeline/${pipeline}" --data-binary "@${file}" > /dev/null \
        || log "WARNING: ingest pipeline ${pipeline} not created - are its enrich policies executed?"
done

log "Creating index templates"
put_each "/_index_template" "${INIT_DIR}/index-templates"

log "Setting password of built-in user 'kibana_system' (used by Kibana to connect)"
es POST "/_security/user/kibana_system/_password" --data-binary "{\"password\": \"${KIBANA_SYSTEM_PASSWORD}\"}" > /dev/null

log "Ensuring API key '${ELASTICSEARCH_API_KEY_NAME}' for EMF tools"
mkdir -p "${SECRETS_DIR}"
api_key=""
if [ -s "${API_KEY_FILE}" ]; then
    existing_key="$(tr -d '\r\n' < "${API_KEY_FILE}")"
    if curl -sf -o /dev/null -H "Authorization: ApiKey ${existing_key}" "${ELASTICSEARCH_URL}/_security/_authenticate"; then
        log "Existing API key in ${API_KEY_FILE} is valid, reusing it"
        api_key="${existing_key}"
    else
        log "Existing API key in ${API_KEY_FILE} is not valid (data volume recreated?), creating a new one"
    fi
fi
if [ -z "${api_key}" ]; then
    # No role descriptors - the key inherits the full (superuser) privileges of the elastic user
    response="$(es POST "/_security/api_key" --data-binary "{\"name\": \"${ELASTICSEARCH_API_KEY_NAME}\"}")"
    api_key="$(echo "${response}" | sed -n 's/.*"encoded" *: *"\([^"]*\)".*/\1/p')"
    if [ -z "${api_key}" ]; then
        log "Could not parse API key from response: ${response}"
        exit 1
    fi
    printf '%s\n' "${api_key}" > "${API_KEY_FILE}"
    # Best effort - not supported on every bind-mounted filesystem (e.g. Windows drives)
    chmod 600 "${API_KEY_FILE}" || true
    log "New API key written to ${API_KEY_FILE}"
fi

log "Provisioned index templates:"
es GET "/_cat/templates/emfos*?v&s=name"
log "Provisioned indices:"
es GET "/_cat/indices?v&s=index&expand_wildcards=open"
log "Done - use the key from docker/.secrets/elasticsearch_api_key as ELK_TOKEN"
