# Run queries and make the results.

# The number of rows that the query request asks for. If the result has fewer rows,
# one request is sufficient. If it has more rows, the package downloads all the rows
# after the query.
const FIRST_PAGE_ROWS = 10_000
const POLL_TIMEOUT_MS = 10_000

"""
    BigQuery.QueryResult

The result of `DBInterface.execute`: the result columns and data about the job. It
is a Tables.jl table, thus `DataFrame(result)` (or a different sink) works.
Important fields: `job_id`, `location`, `total_rows`, `affected_rows` (for DML
statements), `bytes_processed`, `bytes_billed`, `cache_hit` and `method`. `method`
shows how the package downloaded the rows: `:inline`, `:arrow` or `:rest`.
`bytes_billed` is what on-demand pricing charges for; it is `nothing` when
BigQuery does not report it.
"""
struct QueryResult
    names::Vector{Symbol}
    columns::Vector{AbstractVector}
    lookup::Dict{Symbol,Int}
    job_id::String
    location::String
    total_rows::Int
    affected_rows::Union{Nothing,Int}
    bytes_processed::Union{Nothing,Int}
    bytes_billed::Union{Nothing,Int}
    cache_hit::Bool
    method::Symbol
end

Tables.istable(::Type{QueryResult}) = true
Tables.columnaccess(::Type{QueryResult}) = true
Tables.columns(r::QueryResult) = r
Tables.columnnames(r::QueryResult) = getfield(r, :names)
Tables.getcolumn(r::QueryResult, i::Int) = getfield(r, :columns)[i]
Tables.getcolumn(r::QueryResult, name::Symbol) = getfield(r, :columns)[getfield(r, :lookup)[name]]
Tables.schema(r::QueryResult) =
    Tables.Schema(getfield(r, :names), Type[eltype(c) for c in getfield(r, :columns)])

function Base.show(io::IO, r::QueryResult)
    print(io, "BigQuery.QueryResult: ", r.total_rows, " rows x ", length(r.names), " columns")
    isempty(r.job_id) || print(io, ", job ", r.job_id)
    r.affected_rows === nothing || print(io, ", ", r.affected_rows, " rows affected")
    r.bytes_processed === nothing || print(io, ", ", r.bytes_processed, " bytes processed")
    r.bytes_billed === nothing || print(io, ", billed ", format_bytes(r.bytes_billed))
    r.cache_hit && print(io, " (cached)")
end

"Print the bytes billed for a finished query, as bigrquery does."
function report_billed(billed::Union{Nothing,Int}, cache_hit::Bool)
    billed === nothing && return nothing
    @info string("Billed: ", format_bytes(billed), cache_hit ? " (cached result)" : "")
    return nothing
end

function unique_names(names::Vector{String})
    seen = Set{Symbol}()
    out = Symbol[]
    for n in names
        s = Symbol(n)
        k = 0
        while s in seen
            k += 1
            s = Symbol(n, "_", k)
        end
        push!(seen, s)
        push!(out, s)
    end
    return out
end

function make_result(fields::Vector{Field}, columns::Vector{Any}; job_id = "", location = "",
                     affected_rows = nothing, bytes_processed = nothing, bytes_billed = nothing,
                     cache_hit = false, method = :inline)
    names = unique_names(String[f.name for f in fields])
    cols = AbstractVector[narrow_column(c) for c in columns]
    nrows = isempty(cols) ? 0 : length(first(cols))
    lookup = Dict{Symbol,Int}(n => i for (i, n) in enumerate(names))
    return QueryResult(names, cols, lookup, job_id, location, nrows, affected_rows,
                       bytes_processed, bytes_billed, cache_hit, method)
end

to_dataframe(r::QueryResult) = DataFrame(r.columns, r.names; copycols = false)

parse_count(x::AbstractString) = something(tryparse(Int, x), 0)
parse_count(x::Integer) = Int(x)
parse_count(x) = 0
optional_count(x) = x === nothing ? nothing : parse_count(x)

"Accepts `project.dataset.table`, `dataset.table` or `project:dataset.table`, optionally in back quotes."
function parse_table(conn::Connection, name::AbstractString)
    parts = split(replace(strip(name), '`' => "", ':' => '.'), '.')
    if length(parts) == 3
        return TableRef(String(parts[1]), String(parts[2]), String(parts[3]))
    elseif length(parts) == 2
        return TableRef(conn.project, String(parts[1]), String(parts[2]))
    elseif length(parts) == 1 && conn.dataset !== nothing
        ds = split(conn.dataset, '.')
        return length(ds) == 2 ? TableRef(String(ds[1]), String(ds[2]), String(parts[1])) :
                                 TableRef(conn.project, String(ds[1]), String(parts[1]))
    end
    throw(ArgumentError("expected a table name like \"project.dataset.table\", got \"$name\""))
end

function dataset_reference(conn::Connection, dataset::AbstractString)
    parts = split(replace(dataset, '`' => "", ':' => '.'), '.')
    length(parts) == 2 && return Dict{String,Any}("projectId" => String(parts[1]), "datasetId" => String(parts[2]))
    length(parts) == 1 && return Dict{String,Any}("projectId" => conn.project, "datasetId" => String(parts[1]))
    throw(ArgumentError("expected a dataset like \"dataset\" or \"project.dataset\", got \"$dataset\""))
end

"The index after the end of the quoted text that starts at `i` (a quote character)."
function skip_quoted(s::AbstractVector{UInt8}, i::Int)
    n = length(s)
    q = s[i]
    triple = i + 2 <= n && s[i+1] == q && s[i+2] == q
    j = triple ? i + 3 : i + 1
    while j <= n
        c = s[j]
        if c == UInt8('\\')
            j += 2
        elseif c == q && (!triple || (j + 2 <= n && s[j+1] == q && s[j+2] == q))
            return triple ? j + 3 : j + 1
        else
            j += 1
        end
    end
    return n + 1
end

"""
Return true if the statement has an `ORDER BY` at the top level. Then the row
sequence is important, and the package reads the result on one stream.

The function ignores comments, string literals, quoted identifiers and the text in
parentheses. Thus an `ORDER BY` in a window (`OVER (ORDER BY x)`), in a subquery or
in an aggregate function does not count. But parentheses around the full query, as in
`(SELECT ... ORDER BY x)` or `WITH a AS (...) (SELECT ... ORDER BY x)`, do not hide
its `ORDER BY`. If the function is not sure, it returns true: this is only slower.
"""
function has_order_by(sql::AbstractString)
    s = codeunits(String(sql))
    n = length(s)
    out = IOBuffer()
    depth = 0               # does not include the parentheses around the full query
    prev = UInt8(';')       # the last character at depth 0 that is not a space or a comment
    i = 1
    while i <= n
        c = s[i]
        if c == UInt8('#') || (c == UInt8('-') && i < n && s[i+1] == UInt8('-'))
            while i <= n && s[i] != UInt8('\n')
                i += 1
            end
            write(out, UInt8(' '))
        elseif c == UInt8('/') && i < n && s[i+1] == UInt8('*')
            j = i + 2
            while j < n && !(s[j] == UInt8('*') && s[j+1] == UInt8('/'))
                j += 1
            end
            i = j + 2
            write(out, UInt8(' '))
        elseif c == UInt8('\'') || c == UInt8('"') || c == UInt8('`')
            i = skip_quoted(s, i)
            write(out, UInt8(' '))
            depth == 0 && (prev = c)
        else
            if c == UInt8('(')
                # A `(` at the start of a statement, or after the `)` of a WITH clause, starts
                # the query. After other text, it starts a subquery or an argument list.
                (depth > 0 || !(prev in (UInt8(';'), UInt8('('), UInt8(')')))) && (depth += 1)
            elseif c == UInt8(')')
                depth = max(depth - 1, 0)
            end
            write(out, depth == 0 && c != UInt8(')') ? c : UInt8(' '))
            (depth == 0 && !isspace(Char(c))) && (prev = c)
            i += 1
        end
    end
    return occursin(r"\border\s+by\b"i, String(take!(out)))
end

function job_path(project::AbstractString, job_id::AbstractString)
    return "projects/$(escapeuri(project))/jobs/$(escapeuri(job_id))"
end

function cancel_job(conn::Connection, project::String, job_id::String, location::Union{Nothing,String})
    try
        api_call(conn, "POST", job_path(project, job_id) * "/cancel"; query = ["location" => location],
                 body = Dict{String,Any}())
    catch
    end
    return nothing
end

"Follow `keys` into nested JSON objects. Return `nothing` if a key is missing."
function dig(x, keys::String...)
    for k in keys
        x isa AbstractDict || return nothing
        x = get(x, k, nothing)
    end
    return x
end

"The job resource (jobs.get), or `nothing` if BigQuery does not give it."
function get_job(conn::Connection, project::String, job_id::String, location::Union{Nothing,String})
    try
        return api_json(conn, "GET", job_path(project, job_id); query = ["location" => location])
    catch e
        e isa Union{BigQueryError,NetworkError} || rethrow()
        return nothing
    end
end

function destination_table(job)
    dest = dig(job, "configuration", "query", "destinationTable")
    dest isa AbstractDict || return nothing
    for key in ("projectId", "datasetId", "tableId")
        get(dest, key, nothing) isa AbstractString || return nothing
    end
    return TableRef(String(dest["projectId"]), String(dest["datasetId"]), String(dest["tableId"]))
end

# The texts of PERMISSION_DENIED errors that apply to the project, the API or the
# connection. Other denials, such as "Access Denied: Table ...", apply to one table.
const STORAGE_DENIED = Regex("readsessions\\.create|SERVICE_DISABLED|has not been used in project|" *
    "API .*\\bdisabled|permission to use project|authentication scopes|" * NOT_GRPC_MESSAGE, "is")

"Return true if the Storage API cannot work for all the tables of this connection."
storage_unavailable(e) =
    e isa GrpcError && (e.code == 12 || (e.code == 7 && occursin(STORAGE_DENIED, e.message)))

function storage_fallback_warning(e)
    reason = sprint(showerror, e)
    length(reason) > 500 && (reason = first(reason, 500) * "...")
    advice = if e isa GrpcError && e.code == 7 && !storage_unavailable(e)
        "The denial applies to this table only. The next download tries the Storage API again."
    else
        """
        The Storage API needs the `bigquery.readsessions.create` permission (role "BigQuery Read Session User")
        on the billing project and HTTP/2 access to bigquerystorage.googleapis.com."""
    end
    @warn """
    The BigQuery Storage Read API could not be used; falling back to the slower REST download.
    Reason: $reason
    $advice
    Pass `method = :rest` to skip this attempt.""" maxlog = 3
end

"""
Try the Storage Read API. Return `nothing` if the caller must use REST.

With `method = :auto`, a failure of the fast procedure causes a warning, and the
caller then uses REST. Examples of failures: no permission, no HTTP/2, a data type
that Arrow.jl cannot decode, or a row count that is different from `expected_rows`.
With `method = :arrow`, a failure is an error.
"""
function try_arrow(conn::Connection, method::Symbol, table::TableRef, fields::Vector{Field};
                   expected_rows::Union{Nothing,Int} = nothing,
                   progress::Progress = Progress(false, 0), kwargs...)
    method == :rest && return nothing
    (method == :auto && !conn.storage_ok) && return nothing
    try
        cols = read_table_arrow(conn, table, fields; progress = progress, kwargs...)
        got = isempty(cols) ? 0 : length(first(cols))
        (expected_rows === nothing || got == expected_rows) || throw(BigQueryError(
            "the Storage Read API returned $got rows but the query produced $expected_rows"))
        return cols
    catch e
        (method == :auto && !(e isa InterruptException)) || rethrow()
        (e isa GrpcError && e.code == 1) && rethrow()        # the call was cancelled
        clear!(progress)          # the warning must not start in the middle of the progress line
        storage_fallback_warning(e)
        # This problem does not go away. Do not try again on each query.
        storage_unavailable(e) && (conn.storage_ok = false)
        return nothing
    end
end

"The mean size of the `n` rows in `range` (the JSON text of a page), or 0 if there are no rows."
mean_row_bytes(range, n::Int) = n == 0 ? 0 : length(range) / n

function check_method(method::Symbol)
    method in (:auto, :arrow, :rest) ||
        throw(ArgumentError("method must be :auto, :arrow or :rest"))
    return nothing
end

"""
Run `sql` and download its result. Return a [`QueryResult`](@ref).
"""
function run_query(conn::Connection, sql::AbstractString;
                   params = nothing,
                   method::Symbol = :auto,
                   max_streams::Integer = 8,
                   compression::Symbol = :zstd,
                   concurrency::Integer = 8,
                   page_size::Union{Nothing,Integer} = nothing,
                   progress::Bool = isinteractive(),
                   show_billed::Bool = conn.show_billed,
                   dataset::Union{Nothing,AbstractString} = conn.dataset,
                   location::Union{Nothing,AbstractString} = conn.location,
                   use_cache::Bool = true,
                   max_bytes_billed::Union{Nothing,Integer} = nothing,
                   labels::Union{Nothing,AbstractDict} = nothing)
    check_open(conn)
    check_method(method)
    body = Dict{String,Any}(
        "query" => String(sql),
        "useLegacySql" => false,
        "useQueryCache" => use_cache,
        "timeoutMs" => POLL_TIMEOUT_MS,
        "maxResults" => FIRST_PAGE_ROWS,
        "requestId" => string(uuid4()),       # with this ID, a second POST of the same request is safe
        "formatOptions" => Dict{String,Any}("useInt64Timestamp" => true),
    )
    location === nothing || (body["location"] = String(location))
    dataset === nothing || (body["defaultDataset"] = dataset_reference(conn, dataset))
    max_bytes_billed === nothing || (body["maximumBytesBilled"] = string(max_bytes_billed))
    labels === nothing || (body["labels"] = Dict{String,Any}(string(k) => string(v) for (k, v) in labels))
    encoded = encode_params(params)
    if encoded !== nothing
        body["parameterMode"] = encoded[1]
        body["queryParameters"] = encoded[2]
    end

    project_path = "projects/" * escapeuri(conn.project)
    # One line for the whole call: "running query (12s)" while BigQuery works, then the rows.
    bar = Progress(progress, -1)
    try
        # The bytes of the response with the first page give the first estimate of the rows per
        # byte. The query responses do not count as rows in flight: most of them have no rows.
        counter = byte_counter(bar; inflight = false)
        s, meta, range = split_response(api_call(conn, "POST", project_path * "/queries";
                                                 body = body, on_bytes = counter))

        job_project = conn.project
        job_id = ""
        job_location = location === nothing ? nothing : String(location)
        ref = get(meta, "jobReference", nothing)
        if ref isa AbstractDict
            job_project = string(something(get(ref, "projectId", nothing), conn.project))
            job_id = string(something(get(ref, "jobId", nothing), ""))
            loc = get(ref, "location", nothing)
            loc isa AbstractString && (job_location = String(loc))
        end

        # A long query: wait for it, one poll at a time.
        try
            while get(meta, "jobComplete", false) !== true
                isempty(job_id) && throw(BigQueryError("BigQuery did not return a job reference for an unfinished query"))
                counter = byte_counter(bar; inflight = false)
                raw = api_call(conn, "GET", project_path * "/queries/" * escapeuri(job_id); on_bytes = counter, query = [
                    "location" => job_location,
                    "timeoutMs" => POLL_TIMEOUT_MS,
                    "maxResults" => FIRST_PAGE_ROWS,
                    "formatOptions.useInt64Timestamp" => "true",
                ])
                s, meta, range = split_response(raw)
            end
        catch e
            # Ctrl-C during the wait: cancel the query. Then it does not continue, and BigQuery does not bill it.
            (e isa InterruptException && !isempty(job_id)) && cancel_job(conn, job_project, job_id, job_location)
            rethrow()
        end

        fields = parse_schema(get(meta, "schema", nothing))
        total = parse_count(get(meta, "totalRows", 0))
        first_cols = new_columns(fields)
        n1 = range === nothing ? 0 : decode_rows!(first_cols, fields, s, range)
        page_token = string(something(get(meta, "pageToken", nothing), ""))
        # The page token can be missing although rows are missing. Thus compare the row counts.
        # A DML statement has no result rows, and its destination table is the changed table.
        is_dml = isempty(page_token) && haskey(meta, "numDmlAffectedRows")
        inline = isempty(fields) || n1 >= total || is_dml

        # jobs.query reports the bytes billed, but getQueryResults (the poll) does not. jobs.get
        # has them, and also the destination table that a bulk download needs.
        billed = optional_count(get(meta, "totalBytesBilled", nothing))
        job = (isempty(job_id) || (inline && billed !== nothing)) ? nothing :
              get_job(conn, job_project, job_id, job_location)
        billed === nothing && (billed = optional_count(dig(job, "statistics", "query", "totalBytesBilled")))
        stats = (job_id = job_id,
                 location = something(job_location, ""),
                 affected_rows = optional_count(get(meta, "numDmlAffectedRows", nothing)),
                 bytes_processed = optional_count(get(meta, "totalBytesProcessed", nothing)),
                 bytes_billed = billed,
                 cache_hit = get(meta, "cacheHit", false) === true)
        clear!(bar)
        show_billed && report_billed(billed, stats.cache_hit)
        inline && return make_result(fields, first_cols; stats..., method = :inline)

        # The first page did not contain all the rows: download them in bulk.
        isempty(job_id) && throw(BigQueryError("BigQuery returned a partial result without a job to page through"))
        dest = job === nothing ? nothing : destination_table(job)
        set_total!(bar, total)
        sample!(bar, counter, n1)
        if dest !== nothing
            cols = try_arrow(conn, method, dest, fields; expected_rows = total,
                             ordered = has_order_by(sql), max_streams = max_streams,
                             compression = compression, progress = bar)
            cols === nothing || return make_result(fields, cols; stats..., method = :arrow)
        elseif method == :arrow
            throw(BigQueryError("this query has no result table to read with the Storage Read API " *
                                "(scripts, for example); use method = :auto or :rest"))
        end

        restart!(bar)
        advance!(bar, n1)
        chunks = Vector{Any}[first_cols]
        if dest !== nothing
            append!(chunks, read_table_rest(conn, dest, fields, total; start = n1,
                bytes_per_row = mean_row_bytes(range, n1), concurrency = concurrency,
                page_size = page_size, progress = bar))
        else
            append!(chunks, read_query_pages(conn, job_project, job_id, job_location, fields, page_token, bar))
        end
        cols = concat_chunks(chunks, length(fields))
        got = isempty(cols) ? 0 : length(first(cols))
        got == total || throw(BigQueryError(
            "downloaded $got rows but the query produced $total; please retry"))
        return make_result(fields, cols; stats..., method = :rest)
    finally
        finish!(bar)
    end
end

"""
    bq_query(con, sql; params, method, progress, ...) -> DataFrame

Run a GoogleSQL query. Return the full result as a `DataFrame`, for all result sizes.

```julia
df = bq_query(con, "SELECT name, SUM(number) AS n FROM `bigquery-public-data.usa_names.usa_1910_2013` GROUP BY name")
df = bq_query(con, "SELECT * FROM my_dataset.events WHERE day = @day AND country IN UNNEST(@cc)";
              params = (day = Date(2024, 1, 31), cc = ["DE", "FR"]))
```

Keywords:

* `params`: the query parameters. Use a `NamedTuple`/`Dict` for `@name`
  placeholders, and a `Tuple`/`Vector` for `?` placeholders. For explicit types,
  refer to [`bq_param`](@ref).
* `method`: how the package downloads large results. `:auto` (the default) uses
  the Storage Read API. If that API is not available, it uses REST pages. `:arrow`
  and `:rest` select one of the two methods.
* `progress`: show a progress line on stderr when the call takes longer than a
  second: the time while BigQuery runs the query, then the rows downloaded. The
  default is true in interactive sessions.
* `show_billed`: when the query finishes, log the bytes billed
  (`[ Info: Billed: 2.35 GB`). The default is the `show_billed` setting of the
  connection, which is `true` unless `bq_connect` was told otherwise. The number is
  also in the `bytes_billed` field of `DBInterface.execute`.
* `max_streams`: the number of parallel Storage API streams (default 8).
* `compression`: the Storage API compression: `:zstd` (default), `:lz4` or `:none`.
* `concurrency`, `page_size`: the number of parallel requests, and the rows in
  each request, for REST pages.
* `dataset`, `location`: use these values for this query, not the defaults of the
  connection.
* `use_cache`: permit BigQuery to use its query cache (default `true`).
* `max_bytes_billed`: if the query bills more than this, BigQuery does not run it.
  The query fails.
* `labels`: the job labels.

Statements that return no rows (DDL, DML) give an empty `DataFrame`. To get the
number of affected rows, use `DBInterface.execute`.
"""
bq_query(conn::Connection, sql::AbstractString; kwargs...) = to_dataframe(run_query(conn, sql; kwargs...))

quote_identifier(name::AbstractString) = "`" * replace(name, "`" => "\\`") * "`"

"""
    bq_read_table(con, table; columns, where, method, progress, ...) -> DataFrame

Download a table directly, without a query. If the package can use the Storage
Read API or REST pages, there is no query cost.

```julia
df = bq_read_table(con, "my-project.my_dataset.my_table")
df = bq_read_table(con, "my_dataset.my_table"; columns = ["id", "amount"], where = "amount > 100")
```

`columns` selects top-level columns. The result has the columns in the sequence of
`columns`. `where` is a SQL filter that the server applies. For views, materialized
views and external tables, the package runs `SELECT ... FROM table`. Only that query
bills bytes, and `show_billed` (refer to [`bq_query`](@ref)) controls its log message.
"""
function bq_read_table(conn::Connection, table::AbstractString;
                       columns = nothing,
                       where::Union{Nothing,AbstractString} = nothing,
                       method::Symbol = :auto,
                       max_streams::Integer = 8,
                       compression::Symbol = :zstd,
                       concurrency::Integer = 8,
                       page_size::Union{Nothing,Integer} = nothing,
                       progress::Bool = isinteractive(),
                       show_billed::Bool = conn.show_billed)
    check_open(conn)
    check_method(method)
    ref = parse_table(conn, table)
    path = "projects/$(escapeuri(ref.project))/datasets/$(escapeuri(ref.dataset))/tables/$(escapeuri(ref.table))"
    meta = api_json(conn, "GET", path)
    fields = parse_schema(get(meta, "schema", nothing))
    wanted = String[]      # the columns in the sequence of the caller
    selected = String[]    # the same columns in the sequence of the table schema
    if columns !== nothing
        wanted = String[string(c) for c in columns]
        allunique(wanted) || throw(ArgumentError("`columns` names a column more than one time"))
        position = Dict(f.name => i for (i, f) in enumerate(fields))
        for name in wanted
            haskey(position, name) || throw(ArgumentError("table $ref has no column `$name`"))
        end
        # Ask for the columns in the sequence of the table schema. tabledata.list
        # returns the columns in that sequence, not in the sequence of the request.
        # At the end, the result gets the sequence of `columns`.
        selected = sort(wanted; by = name -> position[name])
        fields = Field[fields[position[name]] for name in selected]
    end
    kind = uppercase(string(something(get(meta, "type", nothing), "TABLE")))

    # Put the columns in the sequence of `columns`, then make the data frame.
    function finish(cols, how::Symbol)
        if !isempty(wanted)
            perm = [findfirst(==(name), selected) for name in wanted]
            return to_dataframe(make_result(fields[perm], cols[perm]; method = how))
        end
        return to_dataframe(make_result(fields, cols; method = how))
    end

    via_query = function ()
        select = isempty(wanted) ? "*" : join(map(quote_identifier, wanted), ", ")
        sql = "SELECT $select FROM `$(ref.project).$(ref.dataset).$(ref.table)`"
        where === nothing || (sql *= " WHERE " * where)
        return to_dataframe(run_query(conn, sql; method = method, max_streams = max_streams,
            compression = compression, concurrency = concurrency, page_size = page_size,
            progress = progress, show_billed = show_billed))
    end
    # The package cannot download these kinds directly.
    kind in ("VIEW", "MATERIALIZED_VIEW", "EXTERNAL") && return via_query()

    num_rows = parse_count(get(meta, "numRows", 0))
    bar = Progress(progress && where === nothing, num_rows)
    try
        cols = try_arrow(conn, method, ref, fields; max_streams = max_streams, compression = compression,
                         selected_fields = selected, row_restriction = something(where, ""), progress = bar)
        cols === nothing || return finish(cols, :arrow)
    finally
        finish!(bar)
    end

    # REST: tabledata.list cannot apply a filter. Thus a `where` requires a query.
    where === nothing || return via_query()
    selected_param = isempty(selected) ? nothing : join(selected, ",")
    bar = Progress(progress, num_rows)
    try
        counter = byte_counter(bar)
        raw = api_call(conn, "GET", table_data_path(ref); on_bytes = counter, query = [
            "maxResults" => FIRST_PAGE_ROWS,
            "formatOptions.useInt64Timestamp" => "true",
            "selectedFields" => selected_param,
        ])
        s, page_meta, range = split_response(raw)
        first_cols = new_columns(fields)
        n1 = range === nothing ? 0 : decode_rows!(first_cols, fields, s, range)
        # `num_rows` does not include the streaming buffer. Use it only if there is no
        # `totalRows` and the page token shows that there are more rows.
        reported = optional_count(get(page_meta, "totalRows", nothing))
        last_page = isempty(something(get(page_meta, "pageToken", nothing), ""))
        total = something(reported, last_page ? n1 : num_rows)
        total == num_rows || set_total!(bar, total)
        settle!(bar, counter, n1)
        chunks = Vector{Any}[first_cols]
        if n1 < total
            append!(chunks, read_table_rest(conn, ref, fields, total; start = n1,
                bytes_per_row = mean_row_bytes(range, n1), concurrency = concurrency,
                page_size = page_size, selected = selected_param, progress = bar))
        end
        cols = concat_chunks(chunks, length(fields))
        got = isempty(cols) ? 0 : length(first(cols))
        (reported === nothing || got >= reported) || throw(BigQueryError(
            "downloaded $got rows but the table has $reported; please retry"))
        return finish(cols, :rest)
    finally
        finish!(bar)
    end
end
