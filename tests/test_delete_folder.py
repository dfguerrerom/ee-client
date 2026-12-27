"""Recursive folder deletion against a fake server that refuses non-empty ones."""

from unittest.mock import AsyncMock, MagicMock

import pytest

from eeclient.cache import ResponseCache
from eeclient.data import delete_folder_async, get_assets_async
from eeclient.exceptions import EERestException

_ROOT = "projects/ee-project/assets"
_FOLDER = f"{_ROOT}/folder"


def _client(assets):
    """A client over ``assets`` (name -> type), which the deletions change."""

    def children(parent):
        return [name for name in assets if name.rpartition("/")[0] == parent]

    async def rest_call(method, url, data=None, params=None, **kwargs):
        if method == "GET":
            parent = url.split("/v1alpha/")[1].removesuffix("/:listAssets")
            return {
                "assets": [
                    {"type": assets[name], "name": name, "id": name}
                    for name in children(parent)
                ]
            }
        name = url.removeprefix("{earth_engine_api_url}/")
        if children(name):
            raise EERestException({"code": 400, "message": f"{name} is not empty"})
        del assets[name]

    client = MagicMock()
    client.rest_call = AsyncMock(side_effect=rest_call)
    client._assets_cache = ResponseCache(ttl=10.0, max_size=100)
    return client


@pytest.mark.asyncio
async def test_recursive_delete_empties_image_collections():
    assets = {
        _FOLDER: "FOLDER",
        f"{_FOLDER}/image": "IMAGE",
        f"{_FOLDER}/collection": "IMAGE_COLLECTION",
        f"{_FOLDER}/collection/a": "IMAGE",
        f"{_FOLDER}/sub": "FOLDER",
        f"{_FOLDER}/sub/collection": "IMAGE_COLLECTION",
        f"{_FOLDER}/sub/collection/b": "IMAGE",
        f"{_ROOT}/other": "IMAGE",
    }

    await delete_folder_async(_client(assets), _FOLDER, recursive=True)

    assert assets == {f"{_ROOT}/other": "IMAGE"}


@pytest.mark.asyncio
async def test_recursive_delete_sees_assets_newer_than_the_cached_listing():
    assets = {_FOLDER: "FOLDER"}
    client = _client(assets)
    assert await get_assets_async(client, _FOLDER) == []
    assets[f"{_FOLDER}/new"] = "IMAGE"

    await delete_folder_async(client, _FOLDER, recursive=True)

    assert assets == {}


@pytest.mark.asyncio
async def test_non_recursive_delete_leaves_a_folder_with_assets():
    assets = {_FOLDER: "FOLDER", f"{_FOLDER}/image": "IMAGE"}
    client = _client(assets)

    with pytest.raises(EERestException):
        await delete_folder_async(client, _FOLDER)

    assert set(assets) == {_FOLDER, f"{_FOLDER}/image"}


@pytest.mark.asyncio
async def test_get_assets_does_not_list_the_images_of_a_collection():
    collection = f"{_FOLDER}/collection"
    client = _client({collection: "IMAGE_COLLECTION", f"{collection}/a": "IMAGE"})

    assets = await get_assets_async(client, _FOLDER)

    assert [a["name"] for a in assets] == [collection]
