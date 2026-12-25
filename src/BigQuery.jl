"""
    BigQuery

Query Google BigQuery from Julia and get the result as a `DataFrame`, or upload a
table to BigQuery. The package is written entirely in Julia. It needs no external
tools and no other language runtime.

```julia
using BigQuery

con = bq_connect("my-billing-project")
df  = bq_query(con, "SELECT * FROM `my-project.my_dataset.my_table`")
bq_write_table(con, "my_dataset.my_copy", df)
```

Large results are downloaded through the Storage Read API (Arrow over gRPC). If that
API is not available, the package downloads REST pages in parallel instead. Uploads
are load jobs. The rows go to the load job through a resumable upload, compressed
with gzip.
"""
module BigQuery

using Dates
using Base64
using UUIDs
import Downloads
using Downloads: Curl
import JSON
import Arrow
import Tables
import DBInterface
using DataFrames: DataFrame
using OpenSSL_jll: libcrypto
using Zlib_jll: libz

export bq_connect, bq_query, bq_read_table, bq_write_table, bq_param, BigQueryError

include("http.jl")
include("auth.jl")
include("connection.jl")
include("schema.jl")
include("jsonrows.jl")
include("arrowrows.jl")
include("proto.jl")
include("grpc.jl")
include("progress.jl")
include("storage.jl")
include("restread.jl")
include("params.jl")
include("query.jl")
include("ndjson.jl")
include("gzip.jl")
include("upload.jl")
include("dbinterface.jl")

end # module
