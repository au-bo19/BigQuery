# BigQuery.jl

## Overview

BigQuery.jl is a client for Google BigQuery. It has a small set of functions that take
you from SQL to a `DataFrame`, and from a `DataFrame` back to a table:

- `bq_connect()` opens a connection to a billing project with your Google credentials.
- `bq_query()` runs a query and returns the whole result as a `DataFrame`.
- `bq_read_table()` downloads a table directly, without a query.
- `bq_write_table()` uploads a `DataFrame`, or any other table, to a BigQuery
  table.
- `bq_param()` gives a query parameter an explicit BigQuery type.

They work the same way whether a table has ten rows or ten million. The package also
implements [DBInterface.jl](https://github.com/JuliaDatabases/DBInterface.jl), so
`DBInterface.connect()` and `DBInterface.execute()` work as they do for other databases.

BigQuery.jl is written entirely in Julia. It needs no other language runtime, no
command-line tool and no storage bucket. The only compiled libraries it uses are
libcurl, OpenSSL and zlib, which ship with Julia. The package does not manage datasets.

## Download methods

Results of up to 10,000 rows come back with the query itself. The package downloads
larger results in bulk, with one of two methods:

- [Storage Read API](https://cloud.google.com/bigquery/docs/reference/storage)
  (`method = :arrow`) streams rows as compressed Arrow record batches over several
  parallel gRPC connections. This is the fast path. It needs the
  `bigquery.readsessions.create` permission on the billing project, and HTTP/2 access
  to `bigquerystorage.googleapis.com`.

- [REST paging](https://cloud.google.com/bigquery/docs/reference/rest/v2/tabledata/list)
  (`method = :rest`) fetches and decodes JSON pages on several tasks at once. It is
  slower, but it needs only the permission to run the query.

The default, `method = :auto`, uses the Storage Read API. If that is not possible, it
shows a warning and switches to REST paging. Both methods return identical data frames.

## Uploads

`bq_write_table()` sends a table to BigQuery as a
[load job](https://cloud.google.com/bigquery/docs/loading-data-local). The package
encodes the rows as newline-delimited JSON, compresses them with gzip, and uploads them
in chunks of 8 MB. The encoded table is never all in memory, so you can send a table of
any size. If the connection breaks, the upload resumes where it stopped. Load jobs are
free. They are also atomic: either every row arrives, or the table stays as it was.

Compression makes the upload several times smaller. A million rows of four columns are
90 MB as JSON and 14 MB on the wire. BigQuery accepts at most 4 GB for a compressed
upload, and 5 TB for an uncompressed one. If a table is larger than 4 GB even after
compression, the package sends it uncompressed. You do not need to do anything. To turn
compression off, set `compress = false`.

An upload needs these permissions:

- `bigquery.jobs.create` on the billing project
- permission to create or update the table (the "BigQuery Data Editor" role on the
  dataset includes this)

The dataset must already exist.

## Installation

``` julia
# BigQuery.jl is not in the General registry yet. Install it from its folder:
using Pkg
Pkg.develop(path = "path/to/package")

# Or from a Git repository:
# Pkg.add(url = "https://github.com/...")
```

The package needs Julia 1.10 or newer. So far, development and testing have been on
Julia 1.13 on Windows.

### Checking your setup

The tests need no Google account. You can also run them against the real service:

- To test queries, set `BIGQUERY_TEST_PROJECT` to a project you can run queries in. The
  tests compare both download methods on a 300,000 row result. This bills a few
  megabytes of queries to the project.
- To test uploads as well, also set `BIGQUERY_TEST_DATASET` to a dataset you can create
  tables in. The tests create one table there, upload about 25 MB to it, and drop it
  again.

``` julia
# ENV["BIGQUERY_TEST_PROJECT"] = "my-project"
# ENV["BIGQUERY_TEST_DATASET"] = "my_dataset"      # optional: test uploads too
using Pkg
Pkg.test("BigQuery")
```

## Usage

``` julia
using BigQuery

# The package finds the credentials automatically: the GOOGLE_APPLICATION_CREDENTIALS
# variable, a `gcloud auth application-default login`, or the service account
# of a Google Cloud VM.
con = bq_connect("my-project")
con
#> BigQuery.Connection(project = "my-project", auth = user credentials (refresh token))

# Or point to a service account key, or pass an access token:
# con = bq_connect("my-project"; credentials = "path/to/key.json")
# con = bq_connect("my-project"; token = "ya29...")

bq_query(con, """
    SELECT country, COUNT(*) AS orders, ROUND(AVG(amount), 2) AS avg_amount
    FROM shop.orders
    GROUP BY country
    ORDER BY orders DESC
""")
#> 4×3 DataFrame
#>  Row │ country  orders  avg_amount
#>      │ String   Int64   Float64
#> ─────┼─────────────────────────────
#>    1 │ DE       400000      500.01
#>    2 │ PL       300000      500.0
#>    3 │ FR       200000      499.98
#>    4 │ SE       100000      499.96

orders = bq_query(con, "SELECT * FROM shop.orders")
#> 1000000×4 DataFrame
#>      Row │ order_id  country  amount   placed_at
#>          │ Int64     String   Float64  DateTime
#> ─────────┼─────────────────────────────────────────────────
#>        1 │        1  DE         79.19  2024-01-01T00:00:31
#>        2 │        2  DE        158.38  2024-01-01T00:01:02
#>        3 │        3  DE        237.57  2024-01-01T00:01:33
#>        4 │        4  PL        316.76  2024-01-01T00:02:04
#>     ⋮    │    ⋮         ⋮        ⋮              ⋮
#>   999998 │   999998  FR        841.62  2024-12-24T19:05:38
#>   999999 │   999999  SE        920.81  2024-12-24T19:06:09
#>  1000000 │  1000000  SE          0.0   2024-12-24T19:06:40
#>                                         999993 rows omitted

using Dates

bq_query(con, """
    SELECT order_id, country, amount
    FROM shop.orders
    WHERE country = @country AND placed_at >= @since
    ORDER BY amount DESC
    LIMIT 3
"""; params = (country = "FR", since = DateTime(2024, 12, 1)))
#> 3×3 DataFrame
#>  Row │ order_id  country  amount
#>      │ Int64     String   Float64
#> ─────┼────────────────────────────
#>    1 │   976247  FR        999.93
#>    2 │   958568  FR        999.92
#>    3 │   999457  FR        999.83

bq_read_table(con, "shop.orders"; columns = ["order_id", "amount"], where = "amount > 999.98")
#> 10×2 DataFrame
#>  Row │ order_id  amount
#>      │ Int64     Float64
#> ─────┼───────────────────
#>    1 │    82321   999.99
#>    2 │   182321   999.99
#>    3 │   282321   999.99
#>    4 │   382321   999.99
#>   ⋮  │    ⋮         ⋮
#>    8 │   782321   999.99
#>    9 │   882321   999.99
#>   10 │   982321   999.99
#>            3 rows omitted

bq_query(con, "SELEC 1")
#> ERROR: BigQueryError: Syntax error: Unexpected identifier "SELEC" at [1:1] [reason: invalidQuery, HTTP 400]

# Upload a DataFrame. This creates the table and takes the types from the columns.
french = bq_query(con, "SELECT * FROM shop.orders WHERE country = 'FR'")
bq_write_table(con, "shop.orders_fr", french)
#> (table = "my-project.shop.orders_fr", rows = 200000, job_id = "bqjl_0b9d3a52-6c1e-4b7f-9d67-2f4a8e1c5b30")

# The table exists now, so say what should happen to it: add rows or start over.
bq_write_table(con, "shop.orders_fr", more_orders; if_exists = :append)
bq_write_table(con, "shop.orders_fr", french; if_exists = :replace, types = (placed_at = "DATETIME",))
```

Pass query parameters as a `NamedTuple` or `Dict` for `@name` placeholders, and as a
`Tuple` or `Vector` for `?` placeholders. The package infers the types from the Julia
values. Where it cannot, use `bq_param(value, "TYPE")`, for example
`bq_param(missing, "INT64")` or `bq_param(Int[], "ARRAY<INT64>")`.

You can do the same through DBInterface.jl. The result is a Tables.jl table that also
carries the job ID, the bytes processed, the bytes billed and the rows affected:

``` julia
using DBInterface, DataFrames

con = DBInterface.connect(BigQuery.Connection, "my-project")

DBInterface.execute(con, """
    SELECT order_id, country, amount
    FROM shop.orders
    WHERE country = @country AND placed_at >= @since
    ORDER BY amount DESC
    LIMIT 3
""", (country = "SE", since = DateTime(2024, 12, 1))) |> DataFrame
#> 3×3 DataFrame
#>  Row │ order_id  country  amount
#>      │ Int64     String   Float64
#> ─────┼────────────────────────────
#>    1 │   976247  SE        999.93
#>    2 │   958568  SE        999.92
#>    3 │   999457  SE        999.83

DBInterface.close!(con)
```

See the docstrings (`?bq_connect`, `?bq_query`, `?bq_read_table`, `?bq_write_table`) for
the other options, such as `max_bytes_billed`, `location` and `progress`.

Each query logs the bytes billed (`[ Info: Billed: 2.35 GB`), both in the REPL and in
scripts. To silence this for a connection, pass `show_billed = false` to `bq_connect`,
or set `con.show_billed = false` later. To silence it for a single call, pass
`show_billed = false` to `bq_query` or `bq_read_table`.

## Data types

BigQuery values arrive as the closest Julia type:

- `INT64`, `FLOAT64`, `BOOL` and `STRING` become `Int64`, `Float64`, `Bool` and
  `String`.
- `DATE`, `TIME` and `DATETIME` become `Date`, `Time` and `DateTime`.
- `TIMESTAMP` becomes a `DateTime` in UTC.
- `NUMERIC` becomes `Float64` and `BIGNUMERIC` becomes `BigFloat`.
- `BYTES` becomes `Vector{UInt8}`.
- `ARRAY<T>` becomes `Vector{T}` and `STRUCT` becomes a `NamedTuple`.
- `GEOGRAPHY`, `JSON` and `INTERVAL` become `String`.
- `RANGE<T>` becomes a `String` such as `"[2020-01-01, UNBOUNDED)"`. `DATETIME`
  bounds look like `2020-01-01T12:30:00.250000`, and `TIMESTAMP` bounds add a `Z`.
- `NULL` becomes `missing`.

A column has the element type `Union{Missing, T}` only if the result contains a `NULL`
in that column.

Two conversions lose precision. `DateTime` holds milliseconds, so the microsecond digits
of `TIMESTAMP` and `DATETIME` values are dropped. `NUMERIC` is no longer exact as a
`Float64`. To keep either in full, cast it to `STRING` in the query.

### When uploading

When `bq_write_table()` creates a table, the column types come from the Julia types.
This is the same mapping in reverse:

- `Int64` and other integers become `INT64`. `Float64` and other floats become
  `FLOAT64`. `Bool` becomes `BOOL`.
- `String`, `Symbol` and `Char` become `STRING`.
- `Date` and `Time` become `DATE` and `TIME`. `DateTime` becomes `TIMESTAMP`, and is
  taken to be in UTC.
- `BigFloat` becomes `BIGNUMERIC`.
- `Vector{UInt8}` becomes `BYTES`.
- Other vectors become `ARRAY<T>` and a `NamedTuple` becomes a `STRUCT`.
- `missing` and `nothing` become `NULL`. All columns are created nullable.

`DATETIME` and `NUMERIC` are read as `DateTime` and `Float64`. If you download a table
and upload it again, those columns would come back as `TIMESTAMP` and `FLOAT64`. To get
other types, name them in `types`, for example
`types = (placed_at = "DATETIME", amount = "NUMERIC")`. Do the same for `JSON` and
`GEOGRAPHY` columns, which are read as `String`.

Some element types, such as `Any`, do not say what a column holds. The column then gets
its type from its values. A column of nothing but `missing` becomes `STRING`.

When you append rows to an existing table, that table's schema decides how each value is
written, and `types` is not used. Columns are matched by name, in any order. Table
columns that the data does not have are left `NULL`.

A column of any type accepts text, and BigQuery parses it. Use text to write exact
`NUMERIC` values or timestamps with microseconds.
