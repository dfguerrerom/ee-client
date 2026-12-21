"""Paging of ``listAssets`` in the recursive asset listing."""

from unittest.mock import AsyncMock, MagicMock

import pytest

from eeclient.cache import ResponseCache
from eeclient.data import _list_assets_concurrently, get_assets_async

_ROOT = "projects/ee-project/assets"


def _url(folder):
    return f"https://earthengine.googleapis.com/v1alpha/{folder}/:listAssets"


def _asset(name, type_="IMAGE"):
    return {"type": type_, "name": f"{_ROOT}/{name}", "id": f"{_ROOT}/{name}"}


def _client(pages):
    """A client whose ``rest_call`` answers from ``pages[(url, pageToken)]``."""

    async def rest_call(method, url, data=None, params=None, **kwargs):
        return pages[(url, (params or {}).get("pageToken"))]

    client = MagicMock()
    client.rest_call = AsyncMock(side_effect=rest_call)
    client._assets_cache = ResponseCache(ttl=10.0, max_size=100)
    return client


@pytest.mark.asyncio
async def test_list_assets_follows_next_page_token():
    client = _client(
        {
            (_url(_ROOT), None): {
                "assets": [_asset("a")],
                "nextPageToken": "page-2",
            },
            (_url(_ROOT), "page-2"): {"nextPageToken": "page-3"},
            (_url(_ROOT), "page-3"): {"assets": [_asset("c")]},
        }
    )

    groups = await _list_assets_concurrently(client, [_ROOT])

    assert [[a["name"] for a in group] for group in groups] == [
        [f"{_ROOT}/a", f"{_ROOT}/c"]
    ]
    assert client.rest_call.await_count == 3


@pytest.mark.asyncio
async def test_get_assets_lists_folders_found_past_the_first_page():
    folder = f"{_ROOT}/later"
    client = _client(
        {
            (_url(_ROOT), None): {
                "assets": [_asset("a")],
                "nextPageToken": "page-2",
            },
            (_url(_ROOT), "page-2"): {"assets": [_asset("later", "FOLDER")]},
            (_url(folder), None): {
                "assets": [_asset("later/b")],
                "nextPageToken": "page-2",
            },
            (_url(folder), "page-2"): {"assets": [_asset("later/c")]},
        }
    )

    assets = await get_assets_async(client, _ROOT)

    assert sorted(a["name"] for a in assets) == [
        f"{_ROOT}/a",
        f"{_ROOT}/later",
        f"{_ROOT}/later/b",
        f"{_ROOT}/later/c",
    ]


@pytest.mark.asyncio
async def test_list_assets_skips_empty_folders():
    client = _client({(_url(_ROOT), None): {}})

    assert await _list_assets_concurrently(client, [_ROOT]) == []
