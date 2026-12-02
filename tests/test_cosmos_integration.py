"""Integration tests against a dedicated Azure Cosmos DB container."""

import os
import uuid
from contextlib import AsyncExitStack
from typing import TYPE_CHECKING

import httpx
import orjson
import polars as pl
import pytest
import pytest_asyncio

from cosmospl import Cosmos, MustSpecifyPartitionKey

if TYPE_CHECKING:
    from cosmospl import ALLOWED_RETURNS


@pytest.mark.asyncio
class TestCosmosIntegration:
    """Exercise Cosmos against a dedicated live container."""

    @pytest_asyncio.fixture(autouse=True)
    async def setup_client(self):
        """Create a client and verify the test container configuration."""
        names = ("cosmos", "COSMOS_TEST_DB", "COSMOS_TEST_CONTAINER")
        missing = [name for name in names if not os.environ.get(name)]
        if missing:
            msg = f"Missing integration test settings: {', '.join(missing)}"
            raise RuntimeError(msg)
        async with AsyncExitStack() as self.cleanup_stack:
            self.client = Cosmos(
                os.environ["COSMOS_TEST_DB"],
                os.environ["COSMOS_TEST_CONTAINER"],
                os.environ["cosmos"],  # noqa: SIM112
                global_client=None,
            )
            self.cleanup_stack.push_async_callback(self.client.aclose)
            metadata = await self.client.get_container_meta()
            paths = metadata["partitionKey"]["paths"]
            if (
                len(paths) != 1
                or not paths[0].startswith("/")
                or paths[0].count("/") != 1
                or len(paths[0]) == 1
            ):
                msg = "The test container must use a single top-level partition key"
                raise RuntimeError(msg)
            self.partition_key_name = paths[0][1:]
            if self.partition_key_name in {"id", "testRun", "value", "text"}:
                msg = "The partition key must not conflict with a test document field"
                raise RuntimeError(msg)
            self.run_id = uuid.uuid4().hex
            yield

    async def make_document(self, pk, value):
        """Create a test document and register its cleanup."""
        document = {
            "id": f"cosmospl-test-{uuid.uuid4().hex}",
            self.partition_key_name: pk,
            "testRun": self.run_id,
            "value": value,
            "text": 'quotes " and brackets [] and unicode \u2603',
        }
        await self.client.create(document)
        self.cleanup_stack.push_async_callback(self.client.delete, document["id"], pk)
        return document

    async def test_crud_raw_and_missing_item(self):
        """Verify writes, raw reads, and missing-item handling."""
        pk = f'test-{self.run_id}-"\\-\u2603-\U0001f600'
        document = await self.make_document(pk, 1)

        result = await self.client.read(document["id"], partition_key=pk)
        assert result is not None
        assert result["value"] == 1
        raw = await self.client.read(document["id"], partition_key=pk, return_as="raw")
        assert isinstance(raw, bytes)
        assert orjson.loads(raw)["id"] == document["id"]

        document["value"] = 2
        await self.client.upsert(document)
        updated = await self.client.read(document["id"], partition_key=pk)
        assert updated is not None
        assert updated["value"] == 2
        assert (
            await self.client.read(f"missing-{uuid.uuid4().hex}", partition_key=pk)
            is None
        )

    async def test_paginated_query_and_stream(self):
        """Verify pagination and streaming return all test documents."""
        pk = f"test-{self.run_id}"
        documents = [await self.make_document(pk, i) for i in range(4)]
        expected = {document["id"] for document in documents}
        query = "SELECT * FROM c WHERE c.testRun = @run"
        params = [{"name": "@run", "value": self.run_id}]

        records = await self.client.query(
            query, params=params, partition_key=pk, max_item=1
        )
        assert {record["id"] for record in records} == expected
        raw = await self.client.query(
            query, params=params, partition_key=pk, max_item=1, return_as="raw"
        )
        pages = raw if isinstance(raw, list) else [raw]
        assert len(pages) >= 2
        assert {
            record["id"] for page in pages for record in orjson.loads(page)
        } == expected
        streamed = b"".join(
            [
                chunk
                async for chunk in self.client.query_stream(
                    query, params=params, partition_key=pk, max_item=1
                )
            ]
        )
        assert {record["id"] for record in orjson.loads(streamed)} == expected

        empty = b"".join(
            [
                chunk
                async for chunk in self.client.query_stream(
                    query,
                    params=[{"name": "@run", "value": "missing-" + self.run_id}],
                    partition_key=pk,
                    max_item=1,
                )
            ]
        )
        assert orjson.loads(empty) == []

    async def test_null_partition_key(self):
        """Use an explicit null key in a single-key container."""
        document = {
            "id": f"cosmospl-test-{uuid.uuid4().hex}",
            self.partition_key_name: None,
            "testRun": self.run_id,
        }
        await self.client.create(document)
        self.cleanup_stack.push_async_callback(
            self.client.delete, document["id"], [None]
        )
        result = await self.client.read(document["id"], partition_key=[None])
        assert result is not None
        assert result[self.partition_key_name] is None

    async def test_cross_partition_filter(self):
        """Verify a query across distinct logical partition keys."""
        documents = [
            await self.make_document(f"test-{self.run_id}-{index}", index)
            for index in range(4)
        ]
        query = "SELECT * FROM c WHERE c.testRun = @run"
        params = [{"name": "@run", "value": self.run_id}]
        records = await self.client.query(query, params=params, max_item=1)
        assert {record["id"] for record in records} == {
            document["id"] for document in documents
        }

    async def test_multiple_physical_partitions(self):
        """Verify filtering across populated physical partitions."""
        ranges = (await self.client.get_pk_ranges())["PartitionKeyRanges"]
        if len(ranges) < 2:
            pytest.skip("The test container needs at least two physical partitions")
        documents = [
            await self.make_document(f"test-{self.run_id}-{index}", index)
            for index in range(8)
        ]
        query = "SELECT * FROM c WHERE c.testRun = @run"
        params = [{"name": "@run", "value": self.run_id}]
        populated_ranges = 0
        for partition_range in ranges:
            items = await self.client.query(
                query, params=params, pk_id=partition_range["id"], max_item=1
            )
            populated_ranges += bool(items)
        if populated_ranges < 2:
            pytest.skip("Test documents did not land in multiple physical partitions")
        records = await self.client.query(query, params=params, max_item=1)
        assert {record["id"] for record in records} == {
            document["id"] for document in documents
        }

    async def test_client_instances_do_not_share_clients(self):
        """Verify separate Cosmos instances own separate HTTP clients."""
        other = Cosmos(
            os.environ["COSMOS_TEST_DB"],
            os.environ["COSMOS_TEST_CONTAINER"],
            os.environ["cosmos"],  # noqa: SIM112
            global_client=None,
        )
        self.cleanup_stack.push_async_callback(other.aclose)
        assert other.client is not self.client.client
        metadata = await other.get_container_meta()
        assert metadata["id"] == self.client.container

    @pytest.mark.parametrize(
        "default_return_as", ["dict", "raw", "pl", "pljson", "resp"]
    )
    async def test_default_return_format(self, default_return_as: "ALLOWED_RETURNS"):
        """Use the client default for each method and override it per call."""
        pk = f"test-{self.run_id}"
        document = await self.make_document(pk, 1)
        query = "SELECT * FROM c WHERE c.testRun = @run"
        params = [{"name": "@run", "value": self.run_id}]
        async with Cosmos(
            os.environ["COSMOS_TEST_DB"],
            os.environ["COSMOS_TEST_CONTAINER"],
            os.environ["cosmos"],  # noqa: SIM112
            global_client=None,
            return_as=default_return_as,
        ) as client:
            results = await client.query(query, params=params, partition_key=pk)
            item = await client.read(document["id"], partition_key=pk)
            metadata = await client.get_container_meta()
            ranges = await client.get_pk_ranges()
            if default_return_as == "dict":
                assert isinstance(results, list)
                assert isinstance(item, dict)
                assert isinstance(metadata, dict)
                assert isinstance(ranges, dict)
                assert results[0]["id"] == document["id"]
                assert item["id"] == document["id"]
                assert metadata["id"] == self.client.container
                assert "PartitionKeyRanges" in ranges
            elif default_return_as == "raw":
                assert isinstance(results, bytes)
                assert isinstance(item, bytes)
                assert isinstance(metadata, bytes)
                assert isinstance(ranges, bytes)
                assert orjson.loads(results)[0]["id"] == document["id"]
                assert orjson.loads(item)["id"] == document["id"]
                assert orjson.loads(metadata)["id"] == self.client.container
                assert "PartitionKeyRanges" in orjson.loads(ranges)
            elif default_return_as == "resp":
                assert isinstance(results, list)
                assert all(isinstance(result, httpx.Response) for result in results)
                assert isinstance(item, httpx.Response)
                assert isinstance(metadata, httpx.Response)
                assert isinstance(ranges, httpx.Response)
            else:
                assert isinstance(results, pl.DataFrame)
                assert results["id"].to_list() == [document["id"]]
                assert isinstance(item, pl.DataFrame)
                assert isinstance(metadata, pl.DataFrame)
                assert isinstance(ranges, pl.DataFrame)

            raw = await client.query(
                query, params=params, partition_key=pk, return_as="raw"
            )
            assert isinstance(raw, bytes)
            assert orjson.loads(raw)[0]["id"] == document["id"]
            explicit_item = await client.read(
                document["id"], partition_key=pk, return_as="dict"
            )
            assert explicit_item is not None
            assert explicit_item["id"] == document["id"]
            assert isinstance(await client.get_container_meta(return_as="raw"), bytes)
            assert isinstance(
                await client.get_pk_ranges(return_as="resp"), httpx.Response
            )
            assert (
                await client.read(f"missing-{uuid.uuid4().hex}", partition_key=pk)
                is None
            )


@pytest.mark.asyncio
class TestHierarchicalPartitionIntegration:
    """Exercise a container with a hierarchical partition key."""

    @pytest_asyncio.fixture(autouse=True)
    async def setup_client(self):
        """Connect to the configured hierarchical-key container."""
        container = os.environ.get("COSMOS_TEST_HIERARCHICAL_CONTAINER")
        if not container:
            pytest.skip("COSMOS_TEST_HIERARCHICAL_CONTAINER is not configured")
        names = ("cosmos", "COSMOS_TEST_DB")
        missing = [name for name in names if not os.environ.get(name)]
        if missing:
            msg = f"Missing integration test settings: {', '.join(missing)}"
            raise RuntimeError(msg)
        async with AsyncExitStack() as self.cleanup_stack:
            self.client = Cosmos(
                os.environ["COSMOS_TEST_DB"],
                container,
                os.environ["cosmos"],  # noqa: SIM112
                global_client=None,
            )
            self.cleanup_stack.push_async_callback(self.client.aclose)
            metadata = await self.client.get_container_meta()
            if metadata["partitionKey"]["kind"] != "MultiHash":
                msg = (
                    "The hierarchical test container must use a MultiHash partition key"
                )
                raise RuntimeError(msg)
            self.paths = metadata["partitionKey"]["paths"]
            if self.paths != ["/part", "/part1", "/part2"]:
                msg = "The hierarchical test container must use /part, /part1, /part2"
                raise RuntimeError(msg)
            self.run_id = uuid.uuid4().hex
            yield

    async def make_document(self, key, value):
        """Create a document and register its cleanup."""
        document = {
            "id": f"cosmospl-test-{uuid.uuid4().hex}",
            "part": key[0],
            "part1": key[1],
            "part2": key[2],
            "testRun": self.run_id,
            "value": value,
        }
        await self.client.create(document)
        self.cleanup_stack.push_async_callback(
            self.cleanup_document, document["id"], key
        )
        return document

    async def cleanup_document(self, document_id, key):
        """Delete a test document if it still exists."""
        if await self.client.read(document_id, partition_key=key) is not None:
            await self.client.delete(document_id, key)

    async def test_hierarchical_crud(self):
        """Create, read, update and delete with a full hierarchical key."""
        key = [f'tenant-{self.run_id}-"\\-\u2603', "user-\U0001f600", "session"]
        document = await self.make_document(key, 1)

        result = await self.client.read(document["id"], partition_key=tuple(key))
        assert result is not None
        assert result["value"] == 1
        document["value"] = 2
        await self.client.upsert(document)
        updated = await self.client.read(document["id"], partition_key=key)
        assert updated is not None
        assert updated["value"] == 2
        with pytest.raises(ValueError, match="full partition key"):
            await self.client.read(document["id"], partition_key=key[:2])
        with pytest.raises(ValueError, match="full partition key"):
            await self.client.delete(document["id"], key[:2])
        with pytest.raises(MustSpecifyPartitionKey):
            await self.client.create(
                {"id": "missing-" + uuid.uuid4().hex, "part": key[0]}
            )
        assert (
            await self.client.read(f"missing-{uuid.uuid4().hex}", partition_key=key)
            is None
        )

    async def test_hierarchical_mixed_types_and_defaults(self):
        """Use numeric, boolean and null components and a default key."""
        key = [f"tenant-{self.run_id}", True, None]
        document = await self.make_document(key, 1)
        await self.make_document([f"tenant-{self.run_id}", 42, 1.5], 2)
        numeric_key = range(1, 4)
        numeric_document = await self.make_document(numeric_key, 3)
        assert (
            await self.client.read(numeric_document["id"], partition_key=numeric_key)
            is not None
        )
        self.client.set_default_partition_key(key)
        result = await self.client.read(document["id"], partition_key=key)
        assert result is not None
        assert result["part2"] is None
        assert await self.client.read(document["id"], partition_key=None) is not None
        await self.client.delete(document["id"])
        assert await self.client.read(document["id"], partition_key=key) is None

    async def test_hierarchical_prefix_queries(self):
        """Reject prefix headers and allow equivalent cross-partition filters."""
        tenant = f"tenant-{self.run_id}"
        keys = [
            [tenant, "user-a", "one"],
            [tenant, "user-a", "two"],
            [tenant, "user-b", "three"],
        ]
        documents = [await self.make_document(key, i) for i, key in enumerate(keys)]
        query = "SELECT * FROM c WHERE c.testRun = @run"
        params = [{"name": "@run", "value": self.run_id}]
        results = await self.client.query(query, params=params, partition_key=keys[0])
        assert [item["id"] for item in results] == [documents[0]["id"]]
        with pytest.raises(ValueError, match="at least one component"):
            await self.client.query(query, params=params, partition_key=[])
        for prefix in (keys[0][:1], keys[0][:2]):
            with pytest.raises(NotImplementedError, match="prefixes are not supported"):
                await self.client.query(query, params=params, partition_key=prefix)
            with pytest.raises(NotImplementedError, match="prefixes are not supported"):
                async for _ in self.client.query_stream(
                    query, params=params, partition_key=prefix
                ):
                    pass
        filtered_query = (
            "SELECT * FROM c WHERE c.testRun = @run "
            "AND c.part = @tenant AND c.part1 = @user"
        )
        filtered_params = params + [
            {"name": "@tenant", "value": tenant},
            {"name": "@user", "value": "user-a"},
        ]
        results = await self.client.query(filtered_query, params=filtered_params)
        assert {item["id"] for item in results} == {
            item["id"] for item in documents[:2]
        }
        streamed = b"".join(
            [
                chunk
                async for chunk in self.client.query_stream(
                    filtered_query, params=filtered_params, max_item=1
                )
            ]
        )
        assert {item["id"] for item in orjson.loads(streamed)} == {
            item["id"] for item in documents[:2]
        }

    async def test_cross_partition_query(self):
        """Verify a query without a key against the hierarchical container."""
        run_id = f"cosmospl-test-{uuid.uuid4().hex}"
        records = await self.client.query(
            "SELECT * FROM c WHERE c.testRun = @run",
            params=[{"name": "@run", "value": run_id}],
        )
        assert records == []
