from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from eeclient.export.image import (
    AffineTransform,
    DriveDestination,
    DriveOptions,
    ImageFileFormat,
    _export_image,
)


def test_drive_options_accepts_legacy_geotiff_alias():
    opts = DriveOptions(
        file_format="GeoTIFF",
        drive_destination=DriveDestination(filename_prefix="out"),
    )
    assert opts.file_format == ImageFileFormat.GEO_TIFF


def test_drive_options_accepts_canonical_value():
    opts = DriveOptions(
        file_format="GEO_TIFF",
        drive_destination=DriveDestination(filename_prefix="out"),
    )
    assert opts.file_format == ImageFileFormat.GEO_TIFF


def test_drive_options_rejects_unknown_string():
    with pytest.raises(ValueError):
        DriveOptions(
            file_format="NotAFormat",
            drive_destination=DriveDestination(filename_prefix="out"),
        )


@pytest.mark.asyncio
async def test_export_image_uses_clipped_image_from_selection_and_scale():
    """Regression test for issue #20.

    `ee.Image._apply_selection_and_scale` returns a new image wrapped in
    `clipToBoundsAndScale(geometry=region)`. The export flow must serialize
    that clipped image, not the original, or GEE rejects the task as
    "Unable to export unbounded image".
    """
    original_image = MagicMock(name="original_image")
    crs_applied_image = MagicMock(name="crs_applied_image")
    clipped_image = MagicMock(name="clipped_image")

    original_image._apply_crs_and_affine.return_value = (
        crs_applied_image,
        {"region": "geom", "scale": 30},
        False,
    )
    crs_applied_image._apply_selection_and_scale.return_value = (
        clipped_image,
        {},
    )

    client = MagicMock()
    client.rest_call = AsyncMock(
        return_value={"name": "projects/p/operations/op", "metadata": {}}
    )

    drive_options = DriveOptions(
        file_format=ImageFileFormat.GEO_TIFF,
        drive_destination=DriveDestination(filename_prefix="out"),
    )

    with (
        patch("eeclient.export.image.serializer.encode") as mock_encode,
        patch("eeclient.export.image.Task.model_validate") as mock_validate,
    ):
        mock_encode.return_value = {"result": "encoded"}
        mock_validate.return_value = MagicMock()

        await _export_image(
            client=client,
            image=original_image,
            drive_options=drive_options,
            region="geom",
            scale=30,
        )

    # The serialized expression must be the clipped image, not the original
    # or the intermediate crs-applied image.
    mock_encode.assert_called_once()
    encoded_image = mock_encode.call_args.args[0]
    assert encoded_image is clipped_image


def _mock_image():
    """An image whose spatial helpers pass their params through unchanged."""
    image = MagicMock(name="image")
    image._apply_crs_and_affine.side_effect = lambda params: (image, params, False)
    image._apply_selection_and_scale.side_effect = lambda params, _: (image, {})
    return image


async def _export_with(**kwargs):
    """Run an image export and return the params given to the ee helpers."""
    image = _mock_image()
    client = MagicMock()
    client.rest_call = AsyncMock(
        return_value={"name": "projects/p/operations/op", "metadata": {}}
    )
    drive_options = DriveOptions(
        file_format=ImageFileFormat.GEO_TIFF,
        drive_destination=DriveDestination(filename_prefix="out"),
    )
    with (
        patch("eeclient.export.image.serializer.encode", return_value={}),
        patch("eeclient.export.image.Task.model_validate"),
    ):
        await _export_image(
            client=client, image=image, drive_options=drive_options, **kwargs
        )
    return image._apply_crs_and_affine.call_args.args[0]


# ee.Image.reproject takes crsTransform as six numbers in this order.
SIX = [30.0, 0.0, 500000.0, 0.0, -30.0, 4000000.0]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "crs_transform",
    [
        SIX,
        tuple(SIX),
        AffineTransform(
            scaleX=30,
            shearX=0,
            translateX=500000,
            shearY=0,
            scaleY=-30,
            translateY=4000000,
        ),
        {
            "scaleX": 30,
            "shearX": 0,
            "translateX": 500000,
            "shearY": 0,
            "scaleY": -30,
            "translateY": 4000000,
        },
    ],
    ids=["list", "tuple", "model", "dict"],
)
async def test_crs_transform_reaches_ee_as_six_numbers(crs_transform):
    """ee builds ``reproject(crsTransform=...)`` from this value and only takes
    a list: a dict failed in ``ee.List()`` before the request was sent, and a
    list failed pydantic validation."""
    params = await _export_with(crs="EPSG:32630", crs_transform=crs_transform)

    assert params["crs"] == "EPSG:32630"
    assert params["crs_transform"] == SIX


@pytest.mark.asyncio
async def test_crs_transform_rejects_a_list_that_is_not_six_numbers():
    with pytest.raises(ValueError, match="6 numbers"):
        await _export_with(crs="EPSG:32630", crs_transform=[30, 0, 500000])


@pytest.mark.asyncio
async def test_no_region_is_left_out_of_the_ee_params():
    """ee reads a ``region`` key of None as GeoJSON and fails with "Invalid
    GeoJSON geometry", so an export without a region could not be started."""
    params = await _export_with(scale=30)

    assert "region" not in params
    assert params["scale"] == 30


@pytest.mark.asyncio
async def test_a_given_region_is_passed_to_ee():
    params = await _export_with(region="geom", scale=30)

    assert params["region"] == "geom"
