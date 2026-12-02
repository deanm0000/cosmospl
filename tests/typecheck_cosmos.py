"""Static checks for inferred default and overridden return formats."""

from typing import Any, assert_type

import httpx
import polars as pl

from cosmospl import ALLOWED_RETURNS, Cosmos


async def check_return_types() -> None:
    """Validate inferred formats without running a query."""
    default = Cosmos("db", "container")
    assert_type(await default.query("select * from c"), list[Any])
    assert_type(await default.read("id", partition_key="key"), dict[str, Any] | None)
    assert_type(await default.get_container_meta(), dict[str, Any])
    assert_type(await default.get_pk_ranges(), dict[str, Any])
    assert_type(
        await default.query("select * from c", return_as="raw"), bytes | list[bytes]
    )

    frames = Cosmos("db", "container", return_as="pl")
    assert_type(await frames.query("select * from c"), pl.DataFrame)
    assert_type(await frames.read("id", partition_key="key"), pl.DataFrame | None)
    assert_type(await frames.get_container_meta(), pl.DataFrame)
    assert_type(await frames.get_pk_ranges(), pl.DataFrame)
    assert_type(
        await frames.query("select * from c", return_as="raw"), bytes | list[bytes]
    )
    assert_type(
        await frames.read("id", partition_key="key", return_as="dict"),
        dict[str, Any] | None,
    )
    assert_type(await frames.get_container_meta(return_as="raw"), bytes)
    assert_type(await frames.get_pk_ranges(return_as="resp"), httpx.Response)
    async with frames as entered:
        assert_type(await entered.query("select * from c"), pl.DataFrame)

    raw = Cosmos("db", "container", return_as="raw")
    assert_type(await raw.query("select * from c"), bytes | list[bytes])
    assert_type(await raw.read("id", partition_key="key"), bytes | None)
    assert_type(await raw.get_container_meta(), bytes)
    assert_type(await raw.get_pk_ranges(), bytes)

    responses = Cosmos("db", "container", return_as="resp")
    assert_type(await responses.query("select * from c"), list[httpx.Response])
    assert_type(await responses.read("id", partition_key="key"), httpx.Response | None)
    assert_type(await responses.get_container_meta(), httpx.Response)
    assert_type(await responses.get_pk_ranges(), httpx.Response)


async def check_dynamic_return_types(fmt: ALLOWED_RETURNS) -> None:
    """Validate the union returned for a dynamically selected format."""
    client = Cosmos("db", "container", return_as=fmt)
    assert_type(await client.query("select * from c"), list[Any] | bytes | pl.DataFrame)
    assert_type(
        await client.read("id", partition_key="key"),
        dict[str, Any] | pl.DataFrame | bytes | httpx.Response | None,
    )
    assert_type(
        await client.get_container_meta(),
        dict[str, Any] | pl.DataFrame | bytes | httpx.Response,
    )
    assert_type(
        await client.get_pk_ranges(),
        dict[str, Any] | pl.DataFrame | bytes | httpx.Response,
    )
    assert_type(
        await client.query("select * from c", return_as=fmt),
        list[Any] | bytes | pl.DataFrame,
    )
