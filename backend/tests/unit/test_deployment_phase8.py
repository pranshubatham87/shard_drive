"""
Phase 8 — Deployment hardening tests.

These tests verify static properties of deployment artefacts:
- Dockerfiles use multi-stage builds and run as a non-root user
- .dockerignore excludes secrets and test code from the image context
- nginx.conf restricts /metrics to internal networks
- nginx.conf sets security headers at the proxy layer
- docker-compose.yml has no dev source-code volume mount in the api service
- docker-compose.yml includes alertmanager and mounts Grafana provisioning
- docker-compose.prod.yml requires all secrets via env-var substitution
- backup.sh exists and contains essential pg_dump flags
"""
import os
import re

import pytest
import yaml

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(__file__))))


def _read(path: str) -> str:
    full = os.path.join(REPO, path)
    with open(full) as f:
        return f.read()


def _load_yaml(path: str):
    return yaml.safe_load(_read(path))


# ---------------------------------------------------------------------------
# .dockerignore
# ---------------------------------------------------------------------------

class TestDockerignore:
    def _entries(self):
        text = _read("backend/.containerignore")
        return [line.strip() for line in text.splitlines()
                if line.strip() and not line.startswith("#")]

    def test_excludes_dotenv(self):
        assert ".env" in self._entries()

    def test_excludes_tests_directory(self):
        entries = self._entries()
        assert any(e.startswith("tests") for e in entries)

    def test_excludes_pycache(self):
        entries = self._entries()
        assert any("__pycache__" in e for e in entries)

    def test_excludes_git_directory(self):
        entries = self._entries()
        assert any(".git" in e for e in entries)


# ---------------------------------------------------------------------------
# Dockerfile (API) — multi-stage, non-root
# ---------------------------------------------------------------------------

class TestAPIDockerfile:
    def _lines(self):
        return _read("backend/Containerfile").splitlines()

    def test_has_multiple_from_stages(self):
        from_lines = [l for l in self._lines() if l.upper().startswith("FROM")]
        assert len(from_lines) >= 2, "Expected multi-stage build (at least 2 FROM lines)"

    def test_final_stage_is_not_builder(self):
        from_lines = [l for l in self._lines() if l.upper().startswith("FROM")]
        final = from_lines[-1].lower()
        assert "builder" not in final, "Final stage must not be the builder stage"

    def test_runs_as_non_root_user(self):
        user_lines = [l.strip() for l in self._lines() if l.strip().upper().startswith("USER")]
        assert user_lines, "Dockerfile must have a USER directive"
        last_user = user_lines[-1].split()[-1].lower()
        assert last_user != "root", f"Final USER must not be root, got: {last_user}"

    def test_does_not_copy_everything(self):
        copy_lines = [l.strip() for l in self._lines() if l.strip().upper().startswith("COPY")]
        for line in copy_lines:
            assert "COPY . ." not in line, (
                "Dockerfile must not use 'COPY . .' — use targeted COPY for each directory"
            )

    def test_exposes_correct_port(self):
        expose_lines = [l for l in self._lines() if l.strip().upper().startswith("EXPOSE")]
        assert any("8000" in l for l in expose_lines)


# ---------------------------------------------------------------------------
# Storage node Dockerfile — same requirements
# ---------------------------------------------------------------------------

class TestStorageNodeDockerfile:
    def _lines(self):
        return _read("backend/docker/storage_nodes/Containerfile").splitlines()

    def test_has_multiple_from_stages(self):
        from_lines = [l for l in self._lines() if l.upper().startswith("FROM")]
        assert len(from_lines) >= 2

    def test_runs_as_non_root_user(self):
        user_lines = [l.strip() for l in self._lines() if l.strip().upper().startswith("USER")]
        assert user_lines
        last_user = user_lines[-1].split()[-1].lower()
        assert last_user != "root"

    def test_does_not_copy_everything(self):
        copy_lines = [l.strip() for l in self._lines() if l.strip().upper().startswith("COPY")]
        for line in copy_lines:
            assert "COPY . ." not in line


# ---------------------------------------------------------------------------
# nginx.conf — metrics access control, security headers
# ---------------------------------------------------------------------------

class TestNginxConfig:
    def _text(self):
        return _read("nginx/nginx.conf")

    def test_metrics_location_has_deny_all(self):
        text = self._text()
        # Find the /metrics block and confirm deny all is present inside it
        metrics_block = re.search(
            r"location\s+/metrics\s*\{([^}]+)\}", text, re.DOTALL
        )
        assert metrics_block, "/metrics location block not found"
        block = metrics_block.group(1)
        assert "deny  all" in block or "deny all" in block, (
            "/metrics block must contain 'deny all'"
        )

    def test_metrics_location_allows_private_ranges(self):
        text = self._text()
        metrics_block = re.search(
            r"location\s+/metrics\s*\{([^}]+)\}", text, re.DOTALL
        )
        assert metrics_block
        block = metrics_block.group(1)
        assert "10.0.0.0/8" in block
        assert "172.16.0.0/12" in block
        assert "192.168.0.0/16" in block

    def test_server_tokens_off(self):
        assert "server_tokens off" in self._text()

    def test_x_content_type_options_header(self):
        assert "X-Content-Type-Options" in self._text()

    def test_x_frame_options_header(self):
        assert "X-Frame-Options" in self._text()

    def test_forwards_real_ip(self):
        text = self._text()
        assert "X-Real-IP" in text
        assert "X-Forwarded-For" in text


# ---------------------------------------------------------------------------
# docker-compose.yml — dev-safe defaults
# ---------------------------------------------------------------------------

class TestDockerCompose:
    def _compose(self):
        return _load_yaml("compose.yml")

    def test_api_service_has_no_source_volume_mount(self):
        services = self._compose()["services"]
        api_volumes = services.get("api", {}).get("volumes", [])
        for vol in api_volumes:
            vol_str = vol if isinstance(vol, str) else vol.get("source", "")
            assert "./app" not in vol_str, (
                "api service must not mount ./app in compose.yml; "
                "use compose.override.yml for hot-reload"
            )

    def test_alertmanager_service_present(self):
        services = self._compose()["services"]
        assert "alertmanager" in services, "alertmanager service must be defined"

    def test_grafana_mounts_provisioning_datasources(self):
        services = self._compose()["services"]
        grafana_volumes = services.get("grafana", {}).get("volumes", [])
        mounted = " ".join(str(v) for v in grafana_volumes)
        assert "provisioning/datasources" in mounted

    def test_grafana_mounts_provisioning_dashboards(self):
        services = self._compose()["services"]
        grafana_volumes = services.get("grafana", {}).get("volumes", [])
        mounted = " ".join(str(v) for v in grafana_volumes)
        assert "provisioning/dashboards" in mounted

    def test_prometheus_mounts_alerts_yml(self):
        services = self._compose()["services"]
        prom_volumes = services.get("prometheus", {}).get("volumes", [])
        mounted = " ".join(str(v) for v in prom_volumes)
        assert "alerts.yml" in mounted

    def test_workers_do_not_use_production_environment(self):
        """Workers must not set ENVIRONMENT=production in the base compose file.
        That would trigger the SECRET_KEY validator at dev startup."""
        services = self._compose()["services"]
        worker_names = ["replication-worker", "outbox-worker", "health-worker"]
        for name in worker_names:
            envs = services.get(name, {}).get("environment", [])
            env_str = " ".join(str(e) for e in envs)
            assert "ENVIRONMENT=production" not in env_str, (
                f"{name} must not set ENVIRONMENT=production in base compose"
            )


# ---------------------------------------------------------------------------
# docker-compose.prod.yml — secrets required
# ---------------------------------------------------------------------------

class TestProdCompose:
    def _text(self):
        return _read("compose.prod.yml")

    def test_requires_secret_key(self):
        assert "SECRET_KEY" in self._text()
        # Must use the ${VAR:?...} required-variable syntax, not just ${VAR}
        assert "SECRET_KEY:?" in self._text()

    def test_requires_storage_node_secret(self):
        assert "STORAGE_NODE_SECRET:?" in self._text()

    def test_requires_postgres_password(self):
        assert "POSTGRES_PASSWORD:?" in self._text()

    def test_api_sets_production_environment(self):
        assert "ENVIRONMENT=production" in self._text()

    def test_grafana_password_required(self):
        assert "GF_SECURITY_ADMIN_PASSWORD:?" in self._text()


# ---------------------------------------------------------------------------
# backup.sh
# ---------------------------------------------------------------------------

class TestBackupScript:
    def _text(self):
        return _read("backend/scripts/backup.sh")

    def test_uses_pg_dump(self):
        assert "pg_dump" in self._text()

    def test_uses_custom_format(self):
        assert "--format=custom" in self._text()

    def test_has_retention_cleanup(self):
        text = self._text()
        assert "RETENTION_DAYS" in text
        assert "find" in text

    def test_has_set_euo_pipefail(self):
        assert "set -euo pipefail" in self._text()

    def test_backup_dir_configurable(self):
        assert "BACKUP_DIR" in self._text()
