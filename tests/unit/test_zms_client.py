"""Tests for rfobserver.zms.client."""

from __future__ import annotations

from unittest.mock import AsyncMock

import httpx
import pytest

from rfobserver.zms.client import ZmsClient


@pytest.fixture
def client():
    return ZmsClient(
        dst_http="http://dst.test",
        api_token="tok-123",
        monitor_id="mon-1",
        zmc_http="http://zmc.test",
    )


class TestZmsClient:
    @pytest.mark.asyncio
    async def test_initial_connection_state(self, client):
        assert client.connection_state == "unset"

    @pytest.mark.asyncio
    async def test_test_connection_both_ok(self, client):
        async def mock_get(url, **kw):
            resp = httpx.Response(200, request=httpx.Request("GET", url))
            return resp

        client._client = AsyncMock()
        client._client.get = mock_get
        zmc_ok, dst_ok = await client.test_connection()
        assert zmc_ok is True
        assert dst_ok is True
        assert client.connection_state == "up"

    @pytest.mark.asyncio
    async def test_test_connection_dst_down(self, client):
        call_count = 0

        async def mock_get(url, **kw):
            nonlocal call_count
            call_count += 1
            if "version" in url:
                raise httpx.ConnectError("refused")
            return httpx.Response(200, request=httpx.Request("GET", url))

        client._client = AsyncMock()
        client._client.get = mock_get
        zmc_ok, dst_ok = await client.test_connection()
        assert zmc_ok is True
        assert dst_ok is False
        assert client.connection_state == "down"

    @pytest.mark.asyncio
    async def test_send_sigmf_archive_success(self, client):
        async def mock_post(url, **kw):
            return httpx.Response(
                201, json={"id": "obs-9", "monitor_id": "mon-1"}, request=httpx.Request("POST", url)
            )

        client._client = AsyncMock()
        client._client.post = mock_post
        ok = await client.send_sigmf_archive(b"\x00" * 100)
        assert ok and ok.status == 201 and ok.id == "obs-9"
        assert client.connection_state == "up"

    @pytest.mark.asyncio
    async def test_send_sigmf_archive_failure(self, client):
        async def mock_post(url, **kw):
            return httpx.Response(400, text="bad request", request=httpx.Request("POST", url))

        client._client = AsyncMock()
        client._client.post = mock_post
        ok = await client.send_sigmf_archive(b"\x00")
        assert not ok and ok.status == 400 and ok.id is None and ok.error == "bad request"

    @pytest.mark.asyncio
    async def test_send_sigmf_archive_transport_error(self, client):
        async def mock_post(url, **kw):
            raise httpx.ConnectError("refused")

        client._client = AsyncMock()
        client._client.post = mock_post
        ok = await client.send_sigmf_archive(b"\x00")
        assert not ok and ok.status is None and ok.error == "refused"

    @pytest.mark.asyncio
    async def test_post_annotations_sends_one_batch_to_the_observation(self, client):
        seen = {}

        async def mock_post(url, **kw):
            seen["url"], seen["json"], seen["headers"] = url, kw["json"], kw["headers"]
            return httpx.Response(201, json={"annotations": []}, request=httpx.Request("POST", url))

        client._client = AsyncMock()
        client._client.post = mock_post
        anns = [{"type": "rfobs-burst"}, {"type": "rfobs-burst"}]
        r = await client.post_annotations("obs-9", anns)
        assert r and r.status == 201
        assert seen["url"] == "http://dst.test/observations/obs-9/annotations"
        assert seen["json"] == {"annotations": anns}
        assert seen["headers"]["X-Api-Token"] == "tok-123"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", [400, 404, 500])
    async def test_post_annotations_reports_the_status_on_rejection(self, client, status):
        async def mock_post(url, **kw):
            return httpx.Response(status, text="nope", request=httpx.Request("POST", url))

        client._client = AsyncMock()
        client._client.post = mock_post
        r = await client.post_annotations("obs-9", [{"type": "x"}])
        assert not r and r.status == status and r.error == "nope"

    @pytest.mark.asyncio
    async def test_close(self, client):
        client._client = AsyncMock()
        await client.close()
        client._client.aclose.assert_called_once()
