#!/usr/bin/env bash
set -Eeuo pipefail

# Resolve repository root relative to script location (compatible with Linux, macOS, WSL, Git Bash)
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
cd "$SCRIPT_DIR"

log() {
    printf '[run.sh] %s\n' "$*"
}

err() {
    printf '[run.sh] ERROR: %s\n' "$*" >&2
}

trap 'err "Command failed at line $LINENO (exit $?)"' ERR

# Read a single non-secret key from .env or .env.example safely (falls back to provided default)
read_env_value() {
    local key="$1"
    local default_val="$2"
    local file=""
    if [[ -f "$SCRIPT_DIR/.env" ]]; then
        file="$SCRIPT_DIR/.env"
    elif [[ -f "$SCRIPT_DIR/.env.example" ]]; then
        file="$SCRIPT_DIR/.env.example"
    fi

    if [[ -n "$file" ]]; then
        local line
        line="$(grep -E "^${key}=" "$file" | tail -n 1 || true)"
        if [[ -n "$line" ]]; then
            local val="${line#*=}"
            val="${val%$'\r'}"
            val="${val%\"}"
            val="${val#\"}"
            val="${val%\'}"
            val="${val#\'}"
            if [[ -n "$val" ]]; then
                printf '%s' "$val"
                return 0
            fi
        fi
    fi
    printf '%s' "$default_val"
}

check_docker() {
    if ! command -v docker >/dev/null 2>&1; then
        err "docker CLI not found. Install Docker Engine / Docker Desktop first."
        exit 1
    fi
    if ! docker compose version >/dev/null 2>&1; then
        err "Docker Compose v2 ('docker compose') is required."
        exit 1
    fi
    if ! docker info >/dev/null 2>&1; then
        err "Docker daemon does not appear to be running. Start Docker and retry."
        exit 1
    fi
}

ensure_env_file() {
    if [[ -f "$SCRIPT_DIR/.env" ]]; then
        log "Preserving existing .env file."
        return 0
    fi
    if [[ ! -f "$SCRIPT_DIR/.env.example" ]]; then
        err "Missing .env.example; cannot bootstrap .env."
        exit 1
    fi
    cp "$SCRIPT_DIR/.env.example" "$SCRIPT_DIR/.env"
    log "Created .env from .env.example."
}

resolve_host_python312() {
    local candidate
    for candidate in python3.12 python3 python; do
        if command -v "$candidate" >/dev/null 2>&1; then
            if "$candidate" -c 'import sys; sys.exit(0 if sys.version_info[:2] == (3, 12) else 1)' >/dev/null 2>&1; then
                printf '%s' "$candidate"
                return 0
            fi
        fi
    done
    if command -v py >/dev/null 2>&1; then
        if py -3.12 -c 'import sys; sys.exit(0 if sys.version_info[:2] == (3, 12) else 1)' >/dev/null 2>&1; then
            printf '%s' "py -3.12"
            return 0
        fi
    fi
    return 1
}

ensure_venv() {
    local venv_py=""
    if [[ -x "$SCRIPT_DIR/.venv/bin/python" ]]; then
        venv_py="$SCRIPT_DIR/.venv/bin/python"
    elif [[ -x "$SCRIPT_DIR/.venv/Scripts/python.exe" ]]; then
        venv_py="$SCRIPT_DIR/.venv/Scripts/python.exe"
    fi

    if [[ -z "$venv_py" ]]; then
        local host_py
        if ! host_py="$(resolve_host_python312)"; then
            err "Python 3.12 is required on the host to initialize .venv for verify/harness."
            exit 1
        fi
        log "Creating .venv with Python 3.12..."
        # shellcheck disable=SC2086
        $host_py -m venv "$SCRIPT_DIR/.venv"
        if [[ -x "$SCRIPT_DIR/.venv/bin/python" ]]; then
            venv_py="$SCRIPT_DIR/.venv/bin/python"
        elif [[ -x "$SCRIPT_DIR/.venv/Scripts/python.exe" ]]; then
            venv_py="$SCRIPT_DIR/.venv/Scripts/python.exe"
        else
            err "Failed to locate Python executable inside .venv."
            exit 1
        fi
    fi

    if ! "$venv_py" -c 'import sys; sys.exit(0 if sys.version_info[:2] == (3, 12) else 1)' >/dev/null 2>&1; then
        err "Existing .venv is not Python 3.12."
        exit 1
    fi

    if ! "$venv_py" -c 'import pytest, httpx, hypothesis, alembic, sqlalchemy, psycopg, fastapi' >/dev/null 2>&1; then
        log "Installing project and development dependencies into .venv..."
        "$venv_py" -m pip install -e ".[dev]"
    fi

    VENV_PYTHON="$venv_py"
}

wait_for_stack() {
    local api_port pg_user pg_db cid state health
    api_port="$(read_env_value API_PORT 8000)"
    pg_user="$(read_env_value POSTGRES_USER postgres)"
    pg_db="$(read_env_value POSTGRES_DB pos_ledger)"

    log "Waiting for PostgreSQL health check..."
    local attempts=45
    local i
    for ((i = 1; i <= attempts; i++)); do
        if docker compose exec -T db pg_isready -U "$pg_user" -d "$pg_db" >/dev/null 2>&1; then
            break
        fi
        if ((i == attempts)); then
            err "PostgreSQL did not become ready in time."
            exit 1
        fi
        sleep 2
    done

    log "Waiting for Alembic migration job to complete..."
    for ((i = 1; i <= 45; i++)); do
        cid="$(docker compose ps -q -a migrate || true)"
        if [[ -n "$cid" ]]; then
            state="$(docker inspect -f '{{.State.Status}}:{{.State.ExitCode}}' "$cid" 2>/dev/null || true)"
            if [[ "$state" == "exited:0" ]]; then
                break
            fi
            if [[ "$state" == exited:* ]]; then
                err "Migration container exited unexpectedly ($state). Check: docker compose logs migrate"
                exit 1
            fi
        fi
        if ((i == 45)); then
            err "Migration container did not finish in time."
            exit 1
        fi
        sleep 2
    done

    log "Waiting for api1, api2, and nginx health checks..."
    local svc
    for svc in api1 api2 nginx; do
        for ((i = 1; i <= 45; i++)); do
            cid="$(docker compose ps -q "$svc" || true)"
            if [[ -n "$cid" ]]; then
                health="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$cid" 2>/dev/null || true)"
                if [[ "$health" == "healthy" ]]; then
                    break
                fi
            fi
            if ((i == 45)); then
                err "Service '$svc' failed to become healthy."
                exit 1
            fi
            sleep 2
        done
    done

    if ! command -v curl >/dev/null 2>&1; then
        err "curl is required to verify HTTP health endpoints."
        exit 1
    fi

    local base_url="http://localhost:${api_port}"
    log "Verifying GET ${base_url}/health/live and GET ${base_url}/health/ready ..."
    curl -fsS "${base_url}/health/live" >/dev/null
    curl -fsS "${base_url}/health/ready" >/dev/null
}

print_status_and_urls() {
    local api_port
    api_port="$(read_env_value API_PORT 8000)"
    local base_url="http://localhost:${api_port}"

    printf '\n=== Docker Compose Services ===\n'
    docker compose ps -a
    printf '\n=== Health Probes ===\n'
    if command -v curl >/dev/null 2>&1; then
        printf 'GET %s/health/live  -> ' "$base_url"
        curl -fsS "${base_url}/health/live" || printf 'UNREACHABLE'
        printf '\nGET %s/health/ready -> ' "$base_url"
        curl -fsS "${base_url}/health/ready" || printf 'UNREACHABLE'
        printf '\n'
    fi
    printf '\n=== Evaluator URLs ===\n'
    printf '  API Base:     %s\n' "$base_url"
    printf '  Swagger UI:   %s/docs\n' "$base_url"
    printf '  ReDoc:        %s/redoc\n' "$base_url"
    printf '  OpenAPI JSON: %s/openapi.json\n' "$base_url"
    printf '  Health Live:  %s/health/live\n' "$base_url"
    printf '  Health Ready: %s/health/ready\n\n' "$base_url"
}

build_db_url() {
    local db_name="$1"
    local pg_port pg_user pg_pass
    pg_port="$(read_env_value POSTGRES_PORT 5433)"
    pg_user="$(read_env_value POSTGRES_USER postgres)"
    pg_pass="$(read_env_value POSTGRES_PASSWORD postgres)"
    printf 'postgresql+psycopg://%s:%s@localhost:%s/%s' "$pg_user" "$pg_pass" "$pg_port" "$db_name"
}

ensure_test_database() {
    local pg_user pg_db test_db exists
    pg_user="$(read_env_value POSTGRES_USER postgres)"
    pg_db="$(read_env_value POSTGRES_DB pos_ledger)"
    test_db="${POSTGRES_TEST_DB:-pos_ledger_test}"

    if [[ ! "$test_db" =~ ^[A-Za-z0-9_]+$ ]]; then
        err "Invalid test database identifier: $test_db"
        exit 1
    fi

    exists="$(docker compose exec -T db psql -U "$pg_user" -d "$pg_db" -tAc "SELECT 1 FROM pg_database WHERE datname = '${test_db}'" | tr -d '[:space:]')"
    if [[ "$exists" != "1" ]]; then
        log "Creating dedicated integration test database '${test_db}'..."
        docker compose exec -T db psql -U "$pg_user" -d "$pg_db" -v ON_ERROR_STOP=1 -c "CREATE DATABASE \"${test_db}\"" >/dev/null
    else
        log "Using dedicated integration test database '${test_db}'."
    fi
}

ensure_stack_reachable_for_tests() {
    local api_port
    api_port="$(read_env_value API_PORT 8000)"
    if ! command -v curl >/dev/null 2>&1 || ! curl -fsS "http://localhost:${api_port}/health/ready" >/dev/null 2>&1; then
        err "Stack is not ready on http://localhost:${api_port}. Run './run.sh' first so PostgreSQL and both API replicas are running."
        exit 1
    fi
}

cmd_up() {
    check_docker
    ensure_env_file
    log "Validating Docker Compose configuration..."
    docker compose config -q
    log "Building and starting Offline POS Ledger stack..."
    docker compose up -d --build
    wait_for_stack
    print_status_and_urls
}

cmd_status() {
    check_docker
    print_status_and_urls
}

cmd_logs() {
    check_docker
    docker compose logs --tail=100 db migrate api1 api2 nginx scheduler
}

cmd_verify() {
    check_docker
    ensure_env_file
    ensure_stack_reachable_for_tests
    ensure_venv
    ensure_test_database

    local api_port pg_db test_db runtime_pass live_db_url int_db_url
    api_port="$(read_env_value API_PORT 8000)"
    pg_db="$(read_env_value POSTGRES_DB pos_ledger)"
    test_db="${POSTGRES_TEST_DB:-pos_ledger_test}"
    runtime_pass="$(read_env_value RUNTIME_DB_PASSWORD ledger_runtime_dev)"
    live_db_url="$(build_db_url "$pg_db")"
    int_db_url="${TEST_DATABASE_URL:-$(build_db_url "$test_db")}"

    export RUNTIME_DB_PASSWORD="${RUNTIME_DB_PASSWORD:-$runtime_pass}"
    export E2E_BASE_URL="${E2E_BASE_URL:-http://localhost:${api_port}}"

    log "Running unit and property tests..."
    "$VENV_PYTHON" -m pytest -v tests/unit tests/property

    log "Running PostgreSQL integration tests against dedicated database '${test_db}' (live '${pg_db}' untouched)..."
    TEST_DATABASE_URL="$int_db_url" "$VENV_PYTHON" -m pytest -v tests/integration

    log "Running multi-replica Nginx E2E tests (isolated test entities, no migration resets)..."
    TEST_DATABASE_URL="$live_db_url" "$VENV_PYTHON" -m pytest -v tests/e2e

    log "All test suites (unit, property, integration, E2E) passed."
}

cmd_harness() {
    local confirmed="false"
    local arg
    for arg in "$@"; do
        case "$arg" in
            --confirm-destructive)
                confirmed="true"
                ;;
            *)
                err "Unknown argument for harness: $arg"
                exit 2
                ;;
        esac
    done
    if [[ "${ALLOW_DESTRUCTIVE_HARNESS:-false}" == "true" ]]; then
        confirmed="true"
    fi

    if [[ "$confirmed" != "true" ]]; then
        err "Refusing destructive harness execution without explicit authorization."
        err "The 100k harness executes 'alembic downgrade base && upgrade head' against the active Compose database and injects replica/DB faults."
        err "Re-run explicitly with: ./run.sh harness --confirm-destructive  (or ALLOW_DESTRUCTIVE_HARNESS=true ./run.sh harness)"
        exit 1
    fi

    check_docker
    ensure_env_file
    ensure_stack_reachable_for_tests
    ensure_venv

    local api_port pg_port pg_db runtime_pass live_db_url
    api_port="$(read_env_value API_PORT 8000)"
    pg_port="$(read_env_value POSTGRES_PORT 5433)"
    pg_db="$(read_env_value POSTGRES_DB pos_ledger)"
    runtime_pass="$(read_env_value RUNTIME_DB_PASSWORD ledger_runtime_dev)"
    live_db_url="$(build_db_url "$pg_db")"

    export RUNTIME_DB_PASSWORD="${RUNTIME_DB_PASSWORD:-$runtime_pass}"
    export TEST_DATABASE_URL="${TEST_DATABASE_URL:-$live_db_url}"
    export RUNTIME_DATABASE_URL="${RUNTIME_DATABASE_URL:-postgresql+psycopg://ledger_runtime:${runtime_pass}@localhost:${pg_port}/${pg_db}}"
    export E2E_BASE_URL="${E2E_BASE_URL:-http://localhost:${api_port}}"

    log "Executing full 100,000-event verification harness (seed=42)..."
    set +e
    "$VENV_PYTHON" -m harness.run --events 100000 --seed 42
    local rc=$?
    set -e
    log "Harness finished with exit code ${rc}."
    return "$rc"
}

cmd_down() {
    check_docker
    log "Stopping Compose services (preserving persistent pg_data volume)..."
    docker compose down --remove-orphans
    log "Services stopped cleanly; PostgreSQL volume preserved."
}

cmd_help() {
    cat <<'EOF'
Offline POS Ledger — Evaluator & Operations CLI

Usage: ./run.sh [command]

Commands:
  (default)   Bootstrap .env if missing, validate Compose, build/start stack,
              wait for PostgreSQL/migrations/replicas/Nginx, and print URLs.
  status      Show container status, /health/live, /health/ready, and URLs.
  logs        Print recent logs across db, migrate, api1, api2, nginx, scheduler.
  verify      Ensure Python 3.12 .venv + dev deps, provision dedicated 'pos_ledger_test',
              and run unit, property, PostgreSQL integration (isolated DB), and E2E suites.
  harness     Run the 100,000-event chaos/load harness (seed=42). Requires explicit
              '--confirm-destructive' (or ALLOW_DESTRUCTIVE_HARNESS=true) because it resets DB.
  down        Stop Compose services cleanly without deleting PostgreSQL volumes.
  help        Show this help message.

Database Safety:
  - './run.sh' and './run.sh down' never reset 'pos_ledger'.
  - './run.sh verify' isolates Alembic downgrade/upgrade cycles inside 'pos_ledger_test'.
  - './run.sh harness' refuses to reset 'pos_ledger' unless explicitly confirmed.
EOF
}

main() {
    local cmd="${1:-up}"
    shift || true
    case "$cmd" in
        up|"")
            cmd_up
            ;;
        status)
            cmd_status
            ;;
        logs)
            cmd_logs
            ;;
        verify)
            cmd_verify
            ;;
        harness)
            cmd_harness "$@"
            ;;
        down)
            cmd_down
            ;;
        help|-h|--help)
            cmd_help
            ;;
        *)
            err "Unknown command: $cmd"
            cmd_help
            exit 2
            ;;
    esac
}

main "$@"
