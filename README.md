## Cosmos PL: Alternative Azure Cosmos library

### What this library addresses that I don't like about MS library.

* The MS library does excessive logging so (in my case), Azure Functions logs have to be turned off or are too costly
https://github.com/Azure/azure-sdk-for-python/issues/12776

* The MS library always converts the raw json into python lists and dicts immediately using built-in base `json`.

* If running FastAPI then there is often no point to parsing cosmos results to python objects only for FastAPI to convert them right back to json.

* Other libraries can parse json faster such as [orjson](https://github.com/ijl/orjson) for python lists and dicts or [polars](https://github.com/pola-rs/polars) to DataFrames. In my experience, polars is better at parsing raw json then row oriented python objects anyway. 

* When you try to read an item that doesn't exist, the MS lib raises an Error so checking if an item exists requires try/except blocks. I'd rather it return None or an empty list.

### Quick use example

Create a Cosmos DB instance
```
from cosmospl import Cosmos

# If the `cosmos` environment variable is set, omit the connection string.
async with Cosmos('your_db_name', 'your_container_name', 'your_connection_string') as cosdb:
    df = await cosdb.query("select * from c", return_as='pl')
```
### Usage overview and differences from MS

All functionality is inside the `Cosmos` class which is similar to the container client in the MS SDK.

For details please refer to the source.

To initialize the class pass a database name, container name, and (optionally) the connection string to `Cosmos` as ordered arguments. If the connection string is omitted it'll use the `cosmos` environment variable. Construction does not contact the service. Each instance owns its HTTP client; use `async with` or call `await cosdb.aclose()`. The old `global_client` argument is deprecated and no longer shares clients.

Set `return_as` on the client to choose the default for `query`, `read`, `get_container_meta`, and `get_pk_ranges` (the default is `"dict"`). Any of those methods can override it with their own `return_as`. Type checkers infer the return type from a literal client default and from per-call overrides:

```python
async with Cosmos("db", "container", return_as="pl") as cosdb:
    df = await cosdb.query("select * from c")
    raw = await cosdb.query("select * from c", return_as="raw")
```

The methods in that class are:

`query`: execute a query against the container. Use `return_as` to select `pl` for a Polars DataFrame, `dict` for a list of results, `raw` for JSON array bytes, or `resp` for HTTP responses. The raw form returns bytes for one page or a list of bytes for multiple pages; the response form always returns a list. Unlike MS, this method collects all pages before returning.

`query_stream`: executes a query against the container. It returns an async generator of raw JSON array bytes, suitable for FastAPI streaming responses. It buffers one complete Cosmos page at a time, without accumulating the whole result or parsing the documents.

Both query methods use the Cosmos REST gateway rather than merging physical partition results themselves. The gateway supports simple cross-partition projections and filters, but [does not directly serve](https://learn.microsoft.com/en-us/rest/api/cosmos-db/querying-cosmosdb-resources-using-the-rest-api#queries-that-cannot-be-served-by-gateway) cross-partition queries requiring state, including `ORDER BY`, `TOP`, aggregates, `DISTINCT`, `GROUP BY`, and `OFFSET LIMIT`. These raise an HTTP error rather than returning incorrect merged results. Full support for these queries is deferred. Passing multiple physical partition IDs is also unsupported.

`create`: creates (not upserts) a record

`upsert`: upserts a record

`delete`: deletes a record

`read`: reads one record based on input id and partition_key; returns `None` when the item does not exist. `return_as="raw"` returns bytes.

`get_container_meta`: returns meta data about the container

`get_pk_ranges`: returns the physical partition ranges of the container. A single range can be selected using the `pk_id` query parameter.

For hierarchical partition keys, pass the full ordered key as a sequence such as a list or tuple, for example `partition_key=["tenant", "user", "session"]`. Reads, deletes, and keyed queries require the full key. `create` and `upsert` extract key values from the document, including nested paths. Components may be strings, finite numbers, booleans, or null; use `[None]` for a single null key because `None` alone means no key was supplied.

Set a default with `default_partition_key` when constructing the client or with `set_default_partition_key`. A `None` partition-key argument uses that default, if set. `read` still requires its `partition_key` keyword; pass `None` to use the default.

Hierarchical prefix queries are rejected explicitly because the REST gateway did not accept prefix keys in testing. To query by a prefix, omit `partition_key` and include the prefix fields in the SQL `WHERE` clause instead; this uses a cross-partition query. Clear any default key first with `set_default_partition_key(None)`. Prefix routing and complex cross-partition query support are deferred.

Read and query requests retry transient transport errors and selected transient statuses. Throttled requests honor `x-ms-retry-after-ms`; writes are retried on throttling but not on uncertain transport or server failures.

Session tokens are stored as the most recently received document token, not merged across requests or physical partitions. Session consistency is therefore not guaranteed for concurrent or cross-partition workloads. The legacy `CosmosLog` handler also does not yet support safe shutdown on a running event loop; prefer another logging handler in async applications.

### Integration tests

The tests use a real, dedicated Cosmos DB for NoSQL container with a single top-level string partition key. The key must not be `id`, `testRun`, `value`, or `text`. They create and delete their own uniquely named documents and incur request-unit charges. Set these environment variables securely:

* `cosmos`: the account connection string
* `COSMOS_TEST_DB`: the test database
* `COSMOS_TEST_CONTAINER`: the test container
* `COSMOS_TEST_HIERARCHICAL_CONTAINER`: optional container with a hierarchical key

Install the test dependencies and run:

```sh
python -m pip install -e '.[test]'
python -m pytest -v
```

The pytest suite also runs Pyright against the static return-type assertions; this check does not connect to Cosmos.

The physical-partition test needs a container with multiple physical partitions; otherwise it is skipped. A separate cross-partition query test runs against distinct logical partition keys. The tests do not deliberately induce throttling or network failures.
When `COSMOS_TEST_HIERARCHICAL_CONTAINER` is set, the tests also exercise hierarchical-key CRUD and queries. The container must use the paths `/part`, `/part1`, and `/part2`, in that order.

### Warning

On the Cosmos python sdk page it says:

> [WARNING] Using the asynchronous client for concurrent operations like shown in this sample will consume a lot of RUs very fast. We strongly recommend testing this out against the cosmos emulator first to verify your code works well and avoid incurring charges.

### Future polars enhancements (maybe)

1. (optionally) detect datetime columns and automatically convert to pl.Date or pl.Datetime
2. save a df to cosmos directly (possibly) with metadata so columns can be restored to same types when loaded

### Future General Enhancements (maybe)

1. Add top level and database classes