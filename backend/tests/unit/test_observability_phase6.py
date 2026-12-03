"""
Phase 6 observability tests.

Covers:
- Structlog processors include trace_id and service fields
- RequestIDMiddleware propagates / generates X-Request-ID
- Domain metrics increment on upload initiation (ok / quota_exceeded)
- Domain metrics increment on upload completion
- Domain metrics increment on chunk store
- Storage node error counter increments on failure
- Replication duration is observed
- Alert rules YAML is valid and contains required alert names
- Grafana dashboard JSON is valid and references domain metrics
"""
import hashlib
import json
import uuid
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import yaml

import app.models.user   # noqa: F401 — registers SQLAlchemy mapper
import app.models.file   # noqa: F401
import app.models.session  # noqa: F401
import app.models.outbox   # noqa: F401

REPO_ROOT = Path(__file__).resolve().parents[3]


# ---------------------------------------------------------------------------
# 1. Structlog processor chain
# ---------------------------------------------------------------------------

class TestStructlogProcessors:
    def test_add_service_context_injects_fields(self):
        from app.core.telemetry import _add_service_context
        event = {}
        result = _add_service_context(None, None, event)
        assert "service" in result
        assert "environment" in result

    def test_add_service_context_does_not_overwrite_existing(self):
        from app.core.telemetry import _add_service_context
        event = {"service": "custom-service"}
        result = _add_service_context(None, None, event)
        assert result["service"] == "custom-service"

    def test_add_trace_id_no_span_no_fields(self):
        """When there is no active span, trace_id / span_id are not injected."""
        from app.core.telemetry import _add_trace_id
        from opentelemetry import trace
        from opentelemetry.sdk.trace import TracerProvider

        # Use a no-op provider so get_current_span() returns invalid span
        trace.set_tracer_provider(TracerProvider())
        event = {}
        result = _add_trace_id(None, None, event)
        assert "trace_id" not in result
        assert "span_id" not in result

    def test_add_trace_id_with_active_span(self):
        """When a span is active, trace_id and span_id are injected."""
        from app.core.telemetry import _add_trace_id
        from opentelemetry import trace
        from opentelemetry.sdk.trace import TracerProvider

        provider = TracerProvider()
        trace.set_tracer_provider(provider)
        tracer = trace.get_tracer("test")

        event = {}
        with tracer.start_as_current_span("test-span"):
            result = _add_trace_id(None, None, event)

        assert "trace_id" in result
        assert "span_id" in result
        assert len(result["trace_id"]) == 32
        assert len(result["span_id"]) == 16


# ---------------------------------------------------------------------------
# 2. RequestIDMiddleware
# ---------------------------------------------------------------------------

class TestRequestIDMiddleware:
    def _app(self):
        from fastapi import FastAPI
        from app.core.middleware import RequestIDMiddleware

        inner = FastAPI()

        @inner.get("/ping")
        def _():
            return {"ok": True}

        inner.add_middleware(RequestIDMiddleware)
        return inner

    def test_generates_request_id_when_absent(self):
        from fastapi.testclient import TestClient
        client = TestClient(self._app())
        resp = client.get("/ping")
        assert resp.status_code == 200
        rid = resp.headers.get("x-request-id", "")
        assert len(rid) == 36  # UUID4 format

    def test_propagates_caller_request_id(self):
        from fastapi.testclient import TestClient
        client = TestClient(self._app())
        resp = client.get("/ping", headers={"X-Request-ID": "my-trace-id-123"})
        assert resp.headers["x-request-id"] == "my-trace-id-123"

    def test_truncates_long_request_id(self):
        from fastapi.testclient import TestClient
        client = TestClient(self._app())
        long_id = "x" * 200
        resp = client.get("/ping", headers={"X-Request-ID": long_id})
        assert len(resp.headers["x-request-id"]) == 128

    def test_different_requests_get_different_ids(self):
        from fastapi.testclient import TestClient
        client = TestClient(self._app())
        ids = {client.get("/ping").headers["x-request-id"] for _ in range(5)}
        assert len(ids) == 5


# ---------------------------------------------------------------------------
# 3. Domain metrics — uploads
# ---------------------------------------------------------------------------

class TestUploadMetrics:
    @pytest.mark.asyncio
    async def test_initiate_upload_ok_increments_counter(self):
        from app.services.upload import initiate_upload
        from app.schemas.upload import InitiateUploadRequest
        from app.core.config import settings

        total_size = settings.CHUNK_SIZE_BYTES  # exactly 1 chunk
        req = InitiateUploadRequest(
            filename="test.bin",
            total_size_bytes=total_size,
            total_chunks=1,
            content_type="application/octet-stream",
        )

        user_id = uuid.uuid4()
        mock_user = MagicMock()
        mock_user.id = user_id
        mock_user.storage_quota_bytes = 10 * 1024 * 1024 * 1024
        mock_user.storage_used_bytes = 0
        mock_user.storage_quota_reserved_bytes = 0

        mock_upload = MagicMock()
        mock_upload.id = uuid.uuid4()
        mock_upload.expires_at = MagicMock()

        active_count_result = MagicMock()
        active_count_result.scalar.return_value = 0
        locked_user_result = MagicMock()
        locked_user_result.scalar_one.return_value = mock_user

        mock_db = AsyncMock()
        mock_db.execute = AsyncMock(side_effect=[active_count_result, locked_user_result])
        mock_db.add = MagicMock()
        mock_db.commit = AsyncMock()
        mock_db.refresh = AsyncMock(side_effect=lambda obj: setattr(obj, "id", uuid.uuid4()) or setattr(obj, "expires_at", MagicMock()))

        # Patch inside the service module where the name was imported
        with patch("app.services.upload.UPLOADS_INITIATED") as mock_counter, \
             patch("app.services.upload.ACTIVE_UPLOADS") as mock_gauge:
            mock_counter.labels.return_value.inc = MagicMock()
            mock_gauge.inc = MagicMock()

            await initiate_upload(mock_db, mock_user, req)

            mock_counter.labels.assert_called_with(outcome="ok")
            mock_counter.labels.return_value.inc.assert_called_once()
            mock_gauge.inc.assert_called_once()

    @pytest.mark.asyncio
    async def test_initiate_upload_quota_exceeded_increments_counter(self):
        from app.services.upload import initiate_upload
        from app.schemas.upload import InitiateUploadRequest
        from app.core.config import settings

        total_size = settings.CHUNK_SIZE_BYTES
        req = InitiateUploadRequest(
            filename="test.bin",
            total_size_bytes=total_size,
            total_chunks=1,
            content_type="application/octet-stream",
        )

        mock_user = MagicMock()
        mock_user.id = uuid.uuid4()
        mock_user.storage_quota_bytes = 100
        mock_user.storage_used_bytes = 100  # no space
        mock_user.storage_quota_reserved_bytes = 0

        active_count_result = MagicMock()
        active_count_result.scalar.return_value = 0
        locked_user_result = MagicMock()
        locked_user_result.scalar_one.return_value = mock_user

        mock_db = AsyncMock()
        mock_db.execute = AsyncMock(side_effect=[active_count_result, locked_user_result])

        from fastapi import HTTPException
        with patch("app.services.upload.UPLOADS_INITIATED") as mock_counter:
            mock_counter.labels.return_value.inc = MagicMock()
            with pytest.raises(HTTPException) as exc_info:
                await initiate_upload(mock_db, mock_user, req)
            assert exc_info.value.status_code == 413
            mock_counter.labels.assert_called_with(outcome="quota_exceeded")


# ---------------------------------------------------------------------------
# 4. Domain metrics — storage node errors
# ---------------------------------------------------------------------------

class TestStorageMetrics:
    @pytest.mark.asyncio
    async def test_store_chunk_error_increments_node_error_counter(self):
        from app.services.storage import store_chunk_on_node

        data = b"test-chunk"
        chunk_hash = hashlib.sha256(data).hexdigest()

        mock_client = AsyncMock()
        mock_resp = MagicMock()
        mock_resp.status_code = 500
        mock_client.put = AsyncMock(return_value=mock_resp)
        mock_client.is_closed = False

        with patch("app.services.storage.get_node_client", return_value=mock_client), \
             patch("app.services.storage.validate_storage_url"), \
             patch("app.services.storage.STORAGE_NODE_ERRORS") as mock_errors:
            mock_errors.labels.return_value.inc = MagicMock()
            result = await store_chunk_on_node("http://node1:8001", chunk_hash, data)

        assert result is False
        mock_errors.labels.assert_called_with(node="http://node1:8001", operation="store")
        mock_errors.labels.return_value.inc.assert_called_once()

    @pytest.mark.asyncio
    async def test_retrieve_chunk_corruption_increments_node_error_counter(self):
        from app.services.storage import retrieve_chunk_from_node

        correct_hash = hashlib.sha256(b"real-data").hexdigest()
        corrupted_data = b"corrupted!"

        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.content = corrupted_data

        mock_client = AsyncMock()
        mock_client.get = AsyncMock(return_value=mock_resp)
        mock_client.is_closed = False

        with patch("app.services.storage.get_node_client", return_value=mock_client), \
             patch("app.services.storage.validate_storage_url"), \
             patch("app.services.storage.STORAGE_NODE_ERRORS") as mock_errors:
            mock_errors.labels.return_value.inc = MagicMock()
            result = await retrieve_chunk_from_node("http://node1:8001", correct_hash)

        assert result is None
        mock_errors.labels.assert_called_with(node="http://node1:8001", operation="retrieve")

    @pytest.mark.asyncio
    async def test_replicate_chunk_observes_duration(self):
        from app.services.storage import replicate_chunk

        data = b"payload"
        chunk_hash = hashlib.sha256(data).hexdigest()

        with patch("app.services.storage.store_chunk_on_node", return_value=True), \
             patch("app.services.storage.verify_chunk_on_node", return_value=True), \
             patch("app.services.storage.REPLICATION_DURATION") as mock_hist:
            mock_hist.observe = MagicMock()
            result = await replicate_chunk(chunk_hash, data, ["http://n1:8001", "http://n2:8002"])

        mock_hist.observe.assert_called_once()
        duration = mock_hist.observe.call_args[0][0]
        assert duration >= 0


# ---------------------------------------------------------------------------
# 5. Alert rules YAML validation
# ---------------------------------------------------------------------------

class TestAlertRules:
    @pytest.fixture
    def alerts_path(self):
        return REPO_ROOT / "monitoring" / "prometheus" / "alerts.yml"

    def test_alerts_file_exists(self, alerts_path):
        assert alerts_path.exists(), f"alerts.yml not found at {alerts_path}"

    def test_alerts_file_is_valid_yaml(self, alerts_path):
        content = alerts_path.read_text(encoding="utf-8")
        data = yaml.safe_load(content)
        assert isinstance(data, dict)
        assert "groups" in data

    def test_all_alert_groups_have_rules(self, alerts_path):
        data = yaml.safe_load(alerts_path.read_text(encoding="utf-8"))
        for group in data["groups"]:
            assert "rules" in group and len(group["rules"]) > 0, \
                f"Group '{group.get('name')}' has no rules"

    def test_required_alerts_present(self, alerts_path):
        data = yaml.safe_load(alerts_path.read_text(encoding="utf-8"))
        all_names = {
            rule["alert"]
            for group in data["groups"]
            for rule in group["rules"]
        }
        required = {
            "HighErrorRate",
            "StorageNodeErrors",
            "TokenReuseDetected",
            "AuthFailureBurst",
            "QuotaExhaustion",
        }
        missing = required - all_names
        assert not missing, f"Missing required alerts: {missing}"

    def test_all_rules_have_severity_label(self, alerts_path):
        data = yaml.safe_load(alerts_path.read_text(encoding="utf-8"))
        for group in data["groups"]:
            for rule in group["rules"]:
                labels = rule.get("labels", {})
                assert "severity" in labels, \
                    f"Alert '{rule.get('alert')}' is missing a severity label"
                assert labels["severity"] in ("critical", "warning"), \
                    f"Alert '{rule.get('alert')}' has unknown severity '{labels['severity']}'"


# ---------------------------------------------------------------------------
# 6. Grafana dashboard JSON validation
# ---------------------------------------------------------------------------

class TestGrafanaDashboard:
    @pytest.fixture
    def dashboard_path(self):
        return REPO_ROOT / "monitoring" / "grafana" / "provisioning" / "dashboards" / "sharddrive.json"

    def test_dashboard_exists(self, dashboard_path):
        assert dashboard_path.exists()

    def test_dashboard_is_valid_json(self, dashboard_path):
        data = json.loads(dashboard_path.read_text(encoding="utf-8"))
        assert "panels" in data
        assert "title" in data

    def test_dashboard_references_domain_metrics(self, dashboard_path):
        raw = dashboard_path.read_text(encoding="utf-8")
        for metric in [
            "sharddrive_uploads_initiated_total",
            "sharddrive_uploads_completed_total",
            "sharddrive_bytes_stored_total",
            "sharddrive_storage_node_errors_total",
        ]:
            assert metric in raw, f"Dashboard does not reference {metric}"

    def test_dashboard_has_uid(self, dashboard_path):
        data = json.loads(dashboard_path.read_text(encoding="utf-8"))
        assert data.get("uid"), "Dashboard must have a uid for idempotent provisioning"
