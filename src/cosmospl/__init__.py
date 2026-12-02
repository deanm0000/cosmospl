from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import hmac
import logging
import math
import os
import warnings
from collections.abc import AsyncGenerator, Sequence  # noqa: TC003
from datetime import UTC, datetime
from typing import (
    TYPE_CHECKING,
    Any,
    Generic,
    Literal,
    Self,
    TypeAlias,
    TypeVar,
    overload,
)
from urllib.parse import quote

import httpx
import orjson

from cosmospl.exceptions import (
    MustSpecifyPartitionKey,
    NoDocuments,
    Resp401,
    RespFail,
    UnsupportedPartitionKey,
)

__all__ = [
    "ALLOWED_RETURNS",
    "RESOURCE_TYPES",
    "CosAuth",
    "Cosmos",
    "CosmosLog",
    "MustSpecifyPartitionKey",
    "NoDocuments",
    "PartitionKey",
    "PartitionKeyValue",
    "Resp401",
    "RespFail",
    "UnsupportedPartitionKey",
    "cosmos_logger",
    "get_inner_content",
]

# Import polars for type checking only
if TYPE_CHECKING:
    import polars as plt

# Attempt to import polars at runtime
pl = None
with contextlib.suppress(ModuleNotFoundError):
    import polars as pl

ALLOWED_RETURNS: TypeAlias = Literal["dict", "pl", "raw", "pljson", "resp"]
ReturnFormat = TypeVar("ReturnFormat", bound=ALLOWED_RETURNS, covariant=True)
PartitionKeyValue: TypeAlias = str | int | float | bool | None
PartitionKey: TypeAlias = PartitionKeyValue | Sequence[PartitionKeyValue]
RESOURCE_TYPES: TypeAlias = Literal[
    "dbs",
    "colls",
    "sprocs",
    "udfs",
    "triggers",
    "users",
    "permissions",
    "docs",
    "pkranges",
]


class CosAuth(httpx.Auth):  # noqa: D101
    def __init__(self, master_key):
        self.master_key = master_key

    async def async_auth_flow(
        self, request: httpx.Request
    ) -> AsyncGenerator[httpx.Request, httpx.Response]:
        """
        Make auth_flow for httpx Auth.

        Args:
            request (httpx.Request): _description_

        Returns
        -------
            asyncio.Generator[httpx.Request]: _description_
        """
        verb = request.method.lower()
        assert isinstance(verb, str)
        resource_type = request.headers.get("resource_type")
        request.headers.pop("resource_type")

        resource_id = request.url.path
        while resource_id[0] == "/":
            resource_id = resource_id[1:]
        resource_id_split = resource_id.split("/")
        if resource_id_split[-1] == "docs" or resource_id_split[-1] == "pkranges":
            resource_id = "/".join(resource_id_split[:-1])
        working_dt = datetime.now(tz=UTC)
        # while True:
        x_date = working_dt.strftime("%a, %d %b %Y %H:%M:%S GMT").lower()
        auth = _gen_sig(verb, resource_type, resource_id, x_date, self.master_key)
        # if "+" in auth:
        #     working_dt = working_dt - timedelta(seconds=1)
        # else:
        #     break
        request.headers["x-ms-date"] = x_date
        request.headers["authorization"] = auth
        yield request

    def auth_flow(self, request: httpx.Request):
        """
        Make auth_flow for httpx Auth.

        Args:
            request (httpx.Request): _description_

        Returns
        -------
            asyncio.Generator[httpx.Request, httpx.Response, None]: _description_
        """
        verb = request.method.lower()
        assert isinstance(verb, str)
        resource_type = request.headers.get("resource_type")
        request.headers.pop("resource_type")

        resource_id = request.url.path
        while resource_id[0] == "/":
            resource_id = resource_id[1:]
        resource_id_split = resource_id.split("/")
        if resource_id_split[-1] == "docs" or resource_id_split[-1] == "pkranges":
            resource_id = "/".join(resource_id_split[:-1])
        working_dt = datetime.now(tz=UTC)
        # while True:
        x_date = working_dt.strftime("%a, %d %b %Y %H:%M:%S GMT").lower()
        auth = _gen_sig(verb, resource_type, resource_id, x_date, self.master_key)
        # if "+" in auth:
        #     working_dt = working_dt - timedelta(seconds=1)
        # else:
        #     break
        request.headers["x-ms-date"] = x_date
        request.headers["authorization"] = auth
        yield request


def get_inner_content(resp: bytes, check_docs=True, check_count=True) -> bytes:
    """
    Extract Documents from json without fully parsing.

    The Cosmos responses is json with the data inside a Documents key and other
    superfluous meta data. This function takes out the Documents section
    without fully parsing the json.

    Args:
        resp (bytes): The response contents after concat

    Returns
    -------
    bytes: The Documents only response as a list
    """
    if not check_docs or not check_count:
        msg = "Extracting partial response chunks is not supported"
        raise ValueError(msg)

    depth = 0
    index = 0
    while index < len(resp):
        byte = resp[index]
        if byte == ord('"'):
            start = index
            index += 1
            while index < len(resp):
                if resp[index] == ord("\\"):
                    index += 2
                elif resp[index] == ord('"'):
                    break
                else:
                    index += 1
            if index >= len(resp):
                msg = "Unterminated JSON string"
                raise NoDocuments(msg)
            if depth == 1 and orjson.loads(resp[start : index + 1]) == "Documents":
                value = index + 1
                while value < len(resp) and resp[value] in b" \t\r\n":
                    value += 1
                if value < len(resp) and resp[value] == ord(":"):
                    value += 1
                    while value < len(resp) and resp[value] in b" \t\r\n":
                        value += 1
                    if value >= len(resp) or resp[value] != ord("["):
                        msg = "Documents is not an array"
                        raise NoDocuments(msg)
                    start = value
                    arrays = 0
                    in_string = False
                    escaped = False
                    for end in range(start, len(resp)):
                        current = resp[end]
                        if in_string:
                            if escaped:
                                escaped = False
                            elif current == ord("\\"):
                                escaped = True
                            elif current == ord('"'):
                                in_string = False
                        elif current == ord('"'):
                            in_string = True
                        elif current == ord("["):
                            arrays += 1
                        elif current == ord("]"):
                            arrays -= 1
                            if arrays == 0:
                                return resp[start : end + 1]
                    msg = "Unterminated Documents array"
                    raise NoDocuments(msg)
        elif byte in (ord("{"), ord("[")):
            depth += 1
        elif byte in (ord("}"), ord("]")):
            depth -= 1
        index += 1
    msg = "Cannot find Documents in response"
    raise NoDocuments(msg)


def _gen_sig(
    verb: str,
    resource_type: str,
    resource_id_or_fullname: str,
    x_date: str,
    master_key: str,
    http_date: str = "",
):
    key = base64.b64decode(master_key)

    verb = verb.lower() or ""
    resource_type = resource_type.lower() or ""
    resource_id_or_fullname = resource_id_or_fullname or ""
    x_date = x_date.lower()
    http_date = http_date.lower()

    text = (
        f"{verb}\n{resource_type}\n{resource_id_or_fullname}\n{x_date}\n{http_date}\n"
    )

    body = text.encode("utf-8")
    digest = hmac.new(key, body, hashlib.sha256).digest()
    signature = base64.encodebytes(digest).decode("utf-8")

    master_token = "master"
    token_version = "1.0"
    secret = f"type={master_token}&ver={token_version}&sig={signature[:-1]}"
    return quote(secret, "-_.!~*'()")


class Cosmos(Generic[ReturnFormat]):
    """Class for interacting with Cosmos container."""

    @overload
    def __init__(
        self: Cosmos[Literal["dict"]],
        db: str,
        container: str,
        conn_str: str | None = ...,
        default_partition_key: PartitionKey = ...,
        global_client: str | None = ...,
        max_retries: int = ...,
        *,
        return_as: Literal["dict"] = ...,
    ) -> None: ...

    @overload
    def __init__(
        self,
        db: str,
        container: str,
        conn_str: str | None = ...,
        default_partition_key: PartitionKey = ...,
        global_client: str | None = ...,
        max_retries: int = ...,
        *,
        return_as: ReturnFormat,
    ) -> None: ...

    def __init__(
        self,
        db: str,
        container: str,
        conn_str: str | None = None,
        default_partition_key: PartitionKey = None,
        global_client: str | None = "__COSMOS",
        max_retries: int = 5,
        *,
        return_as: ALLOWED_RETURNS = "dict",
    ):
        if return_as not in ("dict", "pl", "pljson", "raw", "resp"):
            msg = f"Unsupported return_as: {return_as}"
            raise ValueError(msg)
        self._return_as: ALLOWED_RETURNS = return_as
        self.max_retries = max_retries
        if conn_str is None and "cosmos" in os.environ:
            conn_str = os.environ["cosmos"]  # noqa: SIM112
        if conn_str is None:
            msg = "A Cosmos connection string is required"
            raise ValueError(msg)
        self.db = db

        self.container = container
        self.session = None
        self.partition_key = default_partition_key

        if global_client is not None:
            warnings.warn(
                "global_client is deprecated; each Cosmos instance owns its client",
                DeprecationWarning,
                stacklevel=2,
            )
        account_dict = dict(part.split("=", 1) for part in conn_str.split(";") if part)
        url = account_dict["AccountEndpoint"].rstrip("/")
        if not url:
            msg = "The Cosmos account endpoint must not be empty"
            raise ValueError(msg)
        self.base_url = url
        self.client = httpx.AsyncClient(
            auth=CosAuth(account_dict["AccountKey"]), http2=True
        )
        self.meta: dict[str, Any] | None = None
        self.partition_key_name: str | None = None

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, exc_type, exc_value, traceback):
        await self.aclose()

    async def aclose(self):
        """Close the HTTP client owned by this instance."""
        await self.client.aclose()

    def set_default_partition_key(self, default_partition_key: PartitionKey = None):
        """Set the default partition key, or clear it with None."""
        self.partition_key = default_partition_key

    def _make_headers(
        self,
        *,
        is_query: bool | None = None,
        is_upsert: bool | None = None,
        resource_type: RESOURCE_TYPES = "docs",
        max_item: int | str | None = None,
        continuation: str | None = None,
        partition_key: PartitionKey = None,
        pk_id: str | int | None = None,
    ):
        headers = {
            "x-ms-version": "2020-07-15",
            "resource_type": resource_type,
            "user-agent": "python-cosmospl",
        }
        # The resource_type header is for the auth class and is popped before sending
        if pk_id is not None:
            headers["x-ms-documentdb-partitionkeyrangeid"] = str(pk_id)
        if is_upsert is not None:
            headers["x-ms-documentdb-is-upsert"] = str(is_upsert).lower()
        if partition_key is None and resource_type == "docs":
            partition_key = self.partition_key
        if partition_key is not None:
            values = (
                list(partition_key)
                if isinstance(partition_key, Sequence)
                and not isinstance(partition_key, str)
                else [partition_key]
            )
            if not 1 <= len(values) <= 3:
                msg = "A partition key must have between one and three components"
                raise ValueError(msg)
            for value in values:
                if value is not None and not isinstance(
                    value, str | int | float | bool
                ):
                    msg = "Partition key components must be strings, numbers, booleans, or null"
                    raise TypeError(msg)
                if isinstance(value, float) and not math.isfinite(value):
                    msg = "Partition key numbers must be finite"
                    raise ValueError(msg)
            partition_header = orjson.dumps(values).decode("utf-8")
            if not partition_header.isascii():
                # HTTP headers must be ASCII; JSON uses UTF-16 escapes for non-ASCII.
                parts = []
                for char in partition_header:
                    if char.isascii():
                        parts.append(char)
                    else:
                        code_units = char.encode("utf-16-be").hex()
                        parts.extend(
                            f"\\u{code_units[i : i + 4]}"
                            for i in range(0, len(code_units), 4)
                        )
                partition_header = "".join(parts)
            headers["x-ms-documentdb-partitionkey"] = partition_header
        if is_query is not None:
            headers["x-ms-documentdb-isquery"] = str(is_query).lower()
            if is_query is True:
                headers["Content-Type"] = "application/query+json"
                if partition_key is None:
                    headers["x-ms-documentdb-query-enablecrosspartition"] = "true"
                else:
                    headers["x-ms-documentdb-query-enablecrosspartition"] = "false"
        if max_item is not None:
            headers["x-ms-max-item-count"] = str(max_item)
        if self.session is not None and resource_type == "docs":
            headers["x-ms-session-token"] = self.session
        if continuation is not None:
            headers["x-ms-continuation"] = continuation

        return headers

    @overload
    async def query(
        self: Cosmos[Literal["dict"]],
        query: str,
        *,
        params: list[dict[str, Any]] | None = ...,
        partition_key: PartitionKey = ...,
        max_item: int | str | None = ...,
        max_retries: int | None = ...,
        pk_id: str | list[str] | None = ...,
    ) -> list[Any]: ...

    @overload
    async def query(
        self: Cosmos[Literal["pl", "pljson"]],
        query: str,
        *,
        params: list[dict[str, Any]] | None = ...,
        partition_key: PartitionKey = ...,
        max_item: int | str | None = ...,
        max_retries: int | None = ...,
        pk_id: str | list[str] | None = ...,
    ) -> plt.DataFrame: ...

    @overload
    async def query(
        self: Cosmos[Literal["raw"]],
        query: str,
        *,
        params: list[dict[str, Any]] | None = ...,
        partition_key: PartitionKey = ...,
        max_item: int | str | None = ...,
        max_retries: int | None = ...,
        pk_id: str | list[str] | None = ...,
    ) -> bytes | list[bytes]: ...

    @overload
    async def query(
        self: Cosmos[Literal["resp"]],
        query: str,
        *,
        params: list[dict[str, Any]] | None = ...,
        partition_key: PartitionKey = ...,
        max_item: int | str | None = ...,
        max_retries: int | None = ...,
        pk_id: str | list[str] | None = ...,
    ) -> list[httpx.Response]: ...

    @overload
    async def query(
        self: Cosmos[ALLOWED_RETURNS],
        query: str,
        *,
        params: list[dict[str, Any]] | None = ...,
        partition_key: PartitionKey = ...,
        max_item: int | str | None = ...,
        max_retries: int | None = ...,
        pk_id: str | list[str] | None = ...,
    ) -> list[Any] | bytes | plt.DataFrame: ...

    @overload
    async def query(
        self,
        query: str,
        *,
        params: list[dict[str, Any]] | None = ...,
        partition_key: PartitionKey = ...,
        max_item: int | str | None = ...,
        max_retries: int | None = ...,
        pk_id: str | list[str] | None = ...,
        return_as: Literal["dict"],
    ) -> list[Any]: ...

    @overload
    async def query(
        self,
        query: str,
        *,
        params: list[dict[str, Any]] | None = ...,
        partition_key: PartitionKey = ...,
        max_item: int | str | None = ...,
        max_retries: int | None = ...,
        pk_id: str | list[str] | None = ...,
        return_as: Literal["pl", "pljson"],
    ) -> plt.DataFrame: ...

    @overload
    async def query(
        self,
        query: str,
        *,
        params: list[dict[str, Any]] | None = ...,
        partition_key: PartitionKey = ...,
        max_item: int | str | None = ...,
        max_retries: int | None = ...,
        pk_id: str | list[str] | None = ...,
        return_as: Literal["raw"],
    ) -> bytes | list[bytes]: ...

    @overload
    async def query(
        self,
        query: str,
        *,
        params: list[dict[str, Any]] | None = ...,
        partition_key: PartitionKey = ...,
        max_item: int | str | None = ...,
        max_retries: int | None = ...,
        pk_id: str | list[str] | None = ...,
        return_as: Literal["resp"],
    ) -> list[httpx.Response]: ...

    @overload
    async def query(
        self,
        query: str,
        *,
        params: list[dict[str, Any]] | None = ...,
        partition_key: PartitionKey = ...,
        max_item: int | str | None = ...,
        max_retries: int | None = ...,
        pk_id: str | list[str] | None = ...,
        return_as: ALLOWED_RETURNS,
    ) -> list[Any] | bytes | plt.DataFrame: ...

    async def query(
        self,
        query: str,
        *,
        params: list[dict[str, Any]] | None = None,
        partition_key: PartitionKey = None,
        return_as: ALLOWED_RETURNS | None = None,
        max_item: int | str | None = None,
        max_retries: int | None = None,
        pk_id: str | list[str] | None = None,
    ):
        """
        Perform query and return all results.

        Args:
            query (str): SQL query
            params (List[Dict[str, str]], optional): Params for query or None.
            partition_key: A full key, or None to use the default if set.
            return_as: Overrides the client's default return format.
            max_item (int | str, optional): Max items per request.
            max_retries: Maximum number of retries for each request.

        Returns
        -------
            _type_: _description_
        """
        if return_as is None:
            return_as = self._return_as
        if return_as in ["pl", "pljson"] and pl is None:
            msg = f"can't use return_as={return_as} without polars installed"
            raise ValueError(msg)
        if max_retries is None:
            max_retries = self.max_retries

        if isinstance(pk_id, list):
            if len(pk_id) != 1:
                msg_0 = "Querying multiple physical ranges is not supported"
                raise ValueError(msg_0)
            pk_id = pk_id[0]
        return await self._query(
            query, params, partition_key, return_as, max_item, max_retries, pk_id
        )

    async def _query(
        self,
        query: str,
        params: list[dict[str, Any]] | None = None,
        partition_key: PartitionKey = None,
        return_as: ALLOWED_RETURNS = "dict",
        max_item: int | str | None = None,
        max_retries: int = 5,
        pk_id: str | int | None = None,
    ):
        pages = [
            resp
            async for resp in self._query_pages(
                query, params, partition_key, max_item, max_retries, pk_id
            )
        ]
        if return_as == "resp":
            return pages
        if return_as == "raw":
            raw = [get_inner_content(resp.content) for resp in pages]
            return raw[0] if len(raw) == 1 else raw
        if return_as == "dict":
            final_return = []
            for resp in pages:
                loaded = orjson.loads(resp.content)
                final_return.extend(loaded["Documents"])
            return final_return
        if return_as == "pljson" or return_as == "pl":
            assert pl is not None
            final_return = []
            for resp in pages:
                if not get_inner_content(resp.content)[1:-1].strip():
                    continue
                if return_as == "pljson":
                    final_return.append(
                        pl.read_json(resp.content)
                        .select(pl.col("Documents").explode())
                        .unnest("Documents")
                    )
                else:
                    final_return.append(pl.read_json(get_inner_content(resp.content)))
            return pl.concat(final_return) if final_return else pl.DataFrame()
        msg = f"Unsupported return_as: {return_as}"
        raise ValueError(msg)

    async def _query_pages(
        self,
        query: str,
        params: list[dict[str, Any]] | None,
        partition_key: PartitionKey,
        max_item: int | str | None,
        max_retries: int,
        pk_id: str | int | None = None,
    ) -> AsyncGenerator[httpx.Response, None]:
        effective_key = self.partition_key if partition_key is None else partition_key
        if effective_key is not None:
            paths = await self._partition_paths()
            values = (
                effective_key
                if isinstance(effective_key, Sequence)
                and not isinstance(effective_key, str)
                else [effective_key]
            )
            if not values:
                msg = "A partition key must have at least one component"
                raise ValueError(msg)
            if len(values) < len(paths):
                msg = (
                    "Hierarchical partition-key prefixes are not supported; "
                    "query without a partition key and filter in SQL instead"
                )
                raise NotImplementedError(msg)
            if len(values) > len(paths):
                msg = "Partition key has more components than the container"
                raise ValueError(msg)
        continuation = None
        while True:
            _, body, headers, url = self._prep_query(
                query, params, partition_key, max_item, pk_id, continuation
            )
            resp = await self._request(
                "POST",
                url,
                headers=headers,
                json=body,
                max_retries=max_retries,
                retry_transport=True,
            )
            yield resp
            continuation = resp.headers.get("x-ms-continuation")
            if not continuation:
                break

    def _prep_query(
        self,
        query: str,
        params: list[dict[str, Any]] | None = None,
        partition_key: PartitionKey = None,
        max_item: int | str | None = None,
        pk_id: int | str | None = None,
        continuation: str | None = None,
    ):
        if params is None:
            params = []
        body = {"query": query, "parameters": params}
        # resource_link = f"dbs/{self.db}/colls/{self.container}"

        headers = self._make_headers(
            is_query=True,
            resource_type="docs",
            max_item=max_item,
            partition_key=partition_key,
            pk_id=pk_id,
        )
        if continuation is not None:
            headers["x-ms-continuation"] = continuation

        url = self.base_url + f"/dbs/{self.db}/colls/{self.container}/docs"
        return (params, body, headers, url)

    async def query_stream(
        self,
        query: str,
        params: list[dict[str, Any]] | None = None,
        partition_key: PartitionKey = None,
        max_item: int | str | None = None,
    ) -> AsyncGenerator[bytes, None]:
        """
        Perform query and return all results as a generator.

        Args:
            query (str): SQL query
            params (List[Dict[str, str]], optional): Params for query or None.
            partition_key: A full key, or None to use the default if set.
            max_item (int | str, optional): Max items per request.

        Returns
        -------
            bytes: Generator response
        """
        first_page = True
        emitted_items = False
        async for resp in self._query_pages(
            query, params, partition_key, max_item, self.max_retries
        ):
            content = get_inner_content(resp.content)[1:-1].strip()
            if first_page:
                yield b"["
                first_page = False
            if content:
                if emitted_items:
                    yield b","
                yield content
                emitted_items = True
        yield b"]"

    async def _request(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str],
        json: Any = None,
        max_retries: int | None = None,
        retry_transport: bool = False,
        allow_not_found: bool = False,
    ) -> httpx.Response:
        if max_retries is None:
            max_retries = self.max_retries
        if max_retries < 0:
            msg = "max_retries must be non-negative"
            raise ValueError(msg)
        for attempt in range(max_retries + 1):
            try:
                resp = await self.client.request(
                    method, url, headers=headers, json=json
                )
            except httpx.TransportError:
                if not retry_transport or attempt == max_retries:
                    raise
                await asyncio.sleep(min(2**attempt, 30))
                continue
            if resp.status_code == 401:
                raise Resp401(resp.text)
            if (
                resp.status_code == 404
                and allow_not_found
                and resp.headers.get("x-ms-substatus", "0") == "0"
            ):
                return resp
            retryable = resp.status_code == 429 or (
                retry_transport and resp.status_code in (408, 500, 502, 503, 504)
            )
            if retryable and attempt < max_retries:
                retry_after = resp.headers.get("x-ms-retry-after-ms")
                delay = (
                    float(retry_after) / 1000 if retry_after else min(2**attempt, 30)
                )
                await asyncio.sleep(delay)
                continue
            resp.raise_for_status()
            if (
                headers.get("resource_type") == "docs"
                and "x-ms-session-token" in resp.headers
            ):
                self.session = resp.headers["x-ms-session-token"]
            return resp
        msg = "Request retry loop ended unexpectedly"
        raise RuntimeError(msg)

    async def _partition_paths(self) -> list[str]:
        if self.meta is None:
            self.meta = await self.get_container_meta(return_as="dict")
        definition = self.meta.get("partitionKey", {})
        paths = definition.get("paths", [])
        if (
            not isinstance(paths, list)
            or not 1 <= len(paths) <= 3
            or any(
                not isinstance(path, str)
                or not path.startswith("/")
                or any(not part for part in path.split("/")[1:])
                for path in paths
            )
        ):
            msg = "Unsupported container partition key paths"
            raise ValueError(msg)
        if len(paths) > 1 and definition.get("kind") != "MultiHash":
            msg = "Multiple partition key paths require MultiHash"
            raise ValueError(msg)
        if len(paths) == 1 and paths[0].count("/") == 1:
            self.partition_key_name = paths[0][1:]
        return paths

    async def _ensure_full_partition_key(self, partition_key: PartitionKey) -> None:
        paths = await self._partition_paths()
        effective_key = self.partition_key if partition_key is None else partition_key
        if effective_key is None:
            raise MustSpecifyPartitionKey
        values = (
            effective_key
            if isinstance(effective_key, Sequence)
            and not isinstance(effective_key, str)
            else [effective_key]
        )
        if len(values) != len(paths):
            msg = "Point operations require the full partition key"
            raise ValueError(msg)

    async def _create_or_upsert(self, record, is_upsert=False, max_retries=None):
        if not isinstance(record, dict):
            msg = "A document must be a dictionary"
            raise TypeError(msg)
        paths = await self._partition_paths()
        url = self.base_url + f"/dbs/{self.db}/colls/{self.container}/docs"
        partition_values = []
        for path in paths:
            value: Any = record
            for name in path.split("/")[1:]:
                if not isinstance(value, dict) or name not in value:
                    if self.partition_key is None:
                        raise MustSpecifyPartitionKey(path)
                    await self._ensure_full_partition_key(self.partition_key)
                    partition_values = (
                        list(self.partition_key)
                        if isinstance(self.partition_key, Sequence)
                        and not isinstance(self.partition_key, str)
                        else [self.partition_key]
                    )
                    break
                value = value[name]
            else:
                partition_values.append(value)
                continue
            break
        headers = self._make_headers(
            resource_type="docs", is_upsert=is_upsert, partition_key=partition_values
        )
        return await self._request(
            "POST", url, headers=headers, json=record, max_retries=max_retries
        )

    async def create(self, record: dict):
        """
        Creates a record in the cosmos container.

        Args:
            record dict: The record to add

        Returns
        -------
            _type_: _description_
        """
        return await self._create_or_upsert(record, is_upsert=False)

    async def upsert(self, record: dict):
        """
        Upserts a record in the cosmos container.

        Args:
            record dict: The record to add

        Returns
        -------
            _type_: _description_
        """
        return await self._create_or_upsert(record, is_upsert=True)

    async def delete(
        self,
        id: str,
        partition_key: PartitionKey = None,
        retries: int = 0,
        max_retries: int | None = None,
    ):
        """
        Delete a record in the cosmos container.

        Args:
            id (str): The id to be deleted
            partition_key: The full partition key of the item.
        """
        await self._ensure_full_partition_key(partition_key)
        headers = self._make_headers(partition_key=partition_key)

        url = (
            f"{self.base_url}/dbs/{self.db}/colls/{self.container}"
            f"/docs/{quote(id, safe='')}"
        )
        if retries < 0:
            msg = "retries must be non-negative"
            raise ValueError(msg)
        if max_retries is None:
            max_retries = self.max_retries
        if max_retries < 0:
            msg = "max_retries must be non-negative"
            raise ValueError(msg)
        remaining_retries = max(0, max_retries - retries)
        resp = await self._request(
            "DELETE", url, headers=headers, max_retries=remaining_retries
        )
        return resp.content

    @overload
    async def read(
        self,
        id: str,
        *,
        partition_key: PartitionKey,
        return_as: Literal["dict"],
        max_retries: int | None = ...,
    ) -> dict[str, Any] | None: ...
    @overload
    async def read(
        self: Cosmos[Literal["dict"]],
        id: str,
        *,
        partition_key: PartitionKey,
        max_retries: int | None = ...,
    ) -> dict[str, Any] | None: ...

    @overload
    async def read(
        self: Cosmos[Literal["pl", "pljson"]],
        id: str,
        *,
        partition_key: PartitionKey,
        max_retries: int | None = ...,
    ) -> plt.DataFrame | None: ...

    @overload
    async def read(
        self: Cosmos[Literal["raw"]],
        id: str,
        *,
        partition_key: PartitionKey,
        max_retries: int | None = ...,
    ) -> bytes | None: ...

    @overload
    async def read(
        self: Cosmos[Literal["resp"]],
        id: str,
        *,
        partition_key: PartitionKey,
        max_retries: int | None = ...,
    ) -> httpx.Response | None: ...

    @overload
    async def read(
        self: Cosmos[ALLOWED_RETURNS],
        id: str,
        *,
        partition_key: PartitionKey,
        max_retries: int | None = ...,
    ) -> dict[str, Any] | plt.DataFrame | bytes | httpx.Response | None: ...

    @overload
    async def read(
        self,
        id: str,
        *,
        partition_key: PartitionKey,
        return_as: Literal["pl", "pljson"],
        max_retries: int | None = ...,
    ) -> plt.DataFrame | None: ...

    @overload
    async def read(
        self,
        id: str,
        *,
        partition_key: PartitionKey,
        return_as: Literal["raw"],
        max_retries: int | None = ...,
    ) -> bytes | None: ...

    @overload
    async def read(
        self,
        id: str,
        *,
        partition_key: PartitionKey,
        return_as: Literal["resp"],
        max_retries: int | None = ...,
    ) -> httpx.Response | None: ...

    @overload
    async def read(
        self,
        id: str,
        *,
        partition_key: PartitionKey,
        return_as: ALLOWED_RETURNS,
        max_retries: int | None = ...,
    ) -> dict[str, Any] | plt.DataFrame | bytes | httpx.Response | None: ...

    async def read(
        self,
        id: str,
        *,
        partition_key: PartitionKey,
        return_as: ALLOWED_RETURNS | None = None,
        max_retries: int | None = None,
    ):
        """
        Read a record in the cosmos container.

        Args:
            id (str): The id to be read
            partition_key: The full partition key of the item.
            return_as: Overrides the client's default return format.
        """
        await self._ensure_full_partition_key(partition_key)
        resp = await self._read(id, partition_key, max_retries=max_retries)
        if resp.status_code == 404:
            await self.get_container_meta(return_as="dict")
            return None
        return self._apply_return_as(
            resp, self._return_as if return_as is None else return_as
        )

    async def _read(
        self,
        id: str,
        partition_key: PartitionKey = None,
        max_retries: int | None = None,
    ):
        resource_type = "docs"
        headers = self._make_headers(
            resource_type=resource_type, partition_key=partition_key
        )

        url = (
            f"{self.base_url}/dbs/{self.db}/colls/{self.container}"
            f"/docs/{quote(id, safe='')}"
        )
        return await self._request(
            "GET",
            url,
            headers=headers,
            max_retries=max_retries,
            retry_transport=True,
            allow_not_found=True,
        )

    def _apply_return_as(self, resp: httpx.Response, return_as: ALLOWED_RETURNS):
        if return_as == "resp":
            return resp
        elif return_as == "raw":
            return resp.content
        elif return_as == "dict":
            return orjson.loads(resp.content)
        elif return_as in ["pljson", "pl"]:
            if pl is None:
                msg = f"can't use return_as={return_as} without polars installed"
                raise ValueError(msg)
            return pl.read_json(resp.content)
        msg = f"Unsupported return_as: {return_as}"
        raise ValueError(msg)

    @overload
    async def get_container_meta(
        self, return_as: Literal["dict"]
    ) -> dict[str, Any]: ...
    @overload
    async def get_container_meta(
        self: Cosmos[Literal["dict"]],
    ) -> dict[str, Any]: ...
    @overload
    async def get_container_meta(
        self: Cosmos[Literal["pl", "pljson"]],
    ) -> plt.DataFrame: ...
    @overload
    async def get_container_meta(self: Cosmos[Literal["raw"]]) -> bytes: ...
    @overload
    async def get_container_meta(self: Cosmos[Literal["resp"]]) -> httpx.Response: ...
    @overload
    async def get_container_meta(
        self: Cosmos[ALLOWED_RETURNS],
    ) -> dict[str, Any] | plt.DataFrame | bytes | httpx.Response: ...
    @overload
    async def get_container_meta(
        self, return_as: Literal["pl", "pljson"]
    ) -> plt.DataFrame: ...
    @overload
    async def get_container_meta(self, return_as: Literal["raw"]) -> bytes: ...
    @overload
    async def get_container_meta(
        self, return_as: Literal["resp"]
    ) -> httpx.Response: ...
    @overload
    async def get_container_meta(
        self, return_as: ALLOWED_RETURNS
    ) -> dict[str, Any] | plt.DataFrame | bytes | httpx.Response: ...

    async def get_container_meta(self, return_as: ALLOWED_RETURNS | None = None):
        """
        Get Container meta data.

        Args:
            return_as: Overrides the client's default return format.

        Returns
        -------
            _type_: _description_
        """
        url = f"{self.base_url}/dbs/{self.db}/colls/{self.container}"
        headers = self._make_headers(resource_type="colls")
        resp = await self._request("GET", url, headers=headers, retry_transport=True)
        return self._apply_return_as(
            resp, self._return_as if return_as is None else return_as
        )

    @overload
    async def get_pk_ranges(self, return_as: Literal["dict"]) -> dict[str, Any]: ...
    @overload
    async def get_pk_ranges(self: Cosmos[Literal["dict"]]) -> dict[str, Any]: ...
    @overload
    async def get_pk_ranges(
        self: Cosmos[Literal["pl", "pljson"]],
    ) -> plt.DataFrame: ...
    @overload
    async def get_pk_ranges(self: Cosmos[Literal["raw"]]) -> bytes: ...
    @overload
    async def get_pk_ranges(self: Cosmos[Literal["resp"]]) -> httpx.Response: ...
    @overload
    async def get_pk_ranges(
        self: Cosmos[ALLOWED_RETURNS],
    ) -> dict[str, Any] | plt.DataFrame | bytes | httpx.Response: ...
    @overload
    async def get_pk_ranges(
        self, return_as: Literal["pl", "pljson"]
    ) -> plt.DataFrame: ...
    @overload
    async def get_pk_ranges(self, return_as: Literal["raw"]) -> bytes: ...
    @overload
    async def get_pk_ranges(self, return_as: Literal["resp"]) -> httpx.Response: ...
    @overload
    async def get_pk_ranges(
        self, return_as: ALLOWED_RETURNS
    ) -> dict[str, Any] | plt.DataFrame | bytes | httpx.Response: ...

    async def get_pk_ranges(self, return_as: ALLOWED_RETURNS | None = None):
        """
        Get Container pk ranges.

        Returns
        -------
            _type_: _description_
        """
        url = f"{self.base_url}/dbs/{self.db}/colls/{self.container}/pkranges"
        headers = self._make_headers(resource_type="pkranges")
        resp = await self._request("GET", url, headers=headers, retry_transport=True)
        return self._apply_return_as(
            resp, self._return_as if return_as is None else return_as
        )


class CosmosLog(logging.Handler):
    """Custom logger use the cosmos_logger function to get a logger."""

    def __init__(
        self,
        db: str,
        container: str,
        conn_str: str | None = None,
        default_partition_key: PartitionKey = None,
        global_client: str | None = None,
        max_retries: int = 5,
    ):
        self.cosdb = Cosmos(
            db, container, conn_str, default_partition_key, global_client, max_retries
        )
        super().__init__()
        try:
            self.loop = asyncio.get_running_loop()
        except RuntimeError:
            self.loop = asyncio.new_event_loop()

    async def async_emit(self, record):  # noqa: D102
        await self.cosdb.create(
            {
                "id": datetime.now(tz=UTC).isoformat(),
                "msg": self.format(record),
                "type": "test",
            }
        )

    def emit(self, record):  # noqa: D102
        self.loop.create_task(self.async_emit(record))

    def close(self):  # noqa: D102
        self.loop.run_until_complete(asyncio.gather(*asyncio.all_tasks(self.loop)))
        self.loop.close()


def cosmos_logger(
    logger_name: str,
    db: str,
    container: str,
    conn_str: str | None = None,
    default_partition_key: PartitionKey = None,
    global_client: str | None = None,
    max_retries: int = 5,
    logger_level: int | None = None,
) -> logging.Logger:
    """
    Makes a logger that writes to cosmos db.

    Args:
        logger_name (str): _description_
        db (str): _description_
        container (str): _description_
        conn_str (str | None, optional): _description_. Defaults to None.
        default_partition_key: Default partition key, if configured.
        global_client (str | None, optional): _description_. Defaults to None.
        max_retries (int, optional): _description_. Defaults to 5.
        logger_level (int | None, optional): _description_. Defaults to None.

    Returns
    -------
        logging.Logger: _description_
    """
    logger = logging.getLogger(logger_name)
    handler = CosmosLog(
        db, container, conn_str, default_partition_key, global_client, max_retries
    )
    if logger_level is None:
        logger_level = logging.DEBUG
    logger.setLevel(logger_level)
    logger.addHandler(handler)
    return logger
