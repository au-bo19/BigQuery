@testset "JSON scanning" begin
    # The string unescape function must agree with a real JSON parser.
    samples = ["", "plain", "quote \" backslash \\ slash /", "ctrl \b\f\n\r\t \x01\x1f", "ünïcödé €", "😀 astral 𝄞",
               "ends with backslash \\", "\\\"", "{\"f\":[{\"v\":\"x\"}]}", "a,b]}"]
    for str in samples
        encoded = JSON.json(str)
        a, b, esc, next = B.scan_string(encoded, 1, ncodeunits(encoded))
        @test B.make_string(encoded, a, b, esc) == str
        @test next == ncodeunits(encoded) + 1
    end
    # \u escapes, with a surrogate pair and a surrogate without its pair.
    for (encoded, expected) in [("\"\\u0041\\u00e9\"", "Aé"), ("\"\\ud83d\\ude00!\"", "😀!"),
                                ("\"\\ud83d x\"", "� x"), ("\"\\/\"", "/")]
        a, b, esc, _ = B.scan_string(encoded, 1, ncodeunits(encoded))
        @test B.make_string(encoded, a, b, esc) == expected
    end

    doc = """ { "a" : {"x":[1,2,{"y":"}]"}]}, "rows":[ {"f":[]} ],"s":"q\\"}", "n": -1.5e3 ,"t":true,"z":null } """
    spans = B.top_level_spans(doc)
    @test sort(collect(keys(spans))) == ["a", "n", "rows", "s", "t", "z"]
    @test doc[spans["rows"]] == "[ {\"f\":[]} ]"
    @test JSON.parse(doc[spans["a"]])["x"][3]["y"] == "}]"
    @test doc[spans["n"]] == "-1.5e3"
    @test isempty(B.top_level_spans("{}"))
    @test_throws BigQueryError B.top_level_spans("[1,2]")
    @test_throws BigQueryError B.top_level_spans("{\"a\": \"unterminated")

    s, meta, range = B.split_response(Vector{UInt8}(doc))
    @test meta["s"] == "q\"}" && meta["n"] == -1500 && meta["t"] === true && meta["z"] === nothing
    @test !haskey(meta, "rows") && s[range] == "[ {\"f\":[]} ]"
end

@testset "scalar parsing" begin
    int(str) = B.parse_int(str, 1, ncodeunits(str))
    @test int("0") == 0 && int("-7") == -7 && int("123456789012") == 123456789012
    @test int(string(typemax(Int64))) == typemax(Int64)
    @test int(string(typemin(Int64))) == typemin(Int64)
    @test_throws BigQueryError int("12a")
    @test_throws BigQueryError int("-")

    float(str) = B.parse_float(str, 1, ncodeunits(str))
    @test float("1.5") == 1.5 && float("-2.5E-3") == -0.0025
    @test isnan(float("NaN")) && float("Infinity") == Inf && float("-Infinity") == -Inf

    ts(str) = B.parse_timestamp(str, 1, ncodeunits(str))
    @test ts("0") == DateTime(1970)
    @test ts("1700000000123456") == DateTime(2023, 11, 14, 22, 13, 20, 123)
    @test ts("-1") == DateTime(1969, 12, 31, 23, 59, 59, 999)        # rounds down, never up
    @test ts("1.700000000123E9") == DateTime(2023, 11, 14, 22, 13, 20, 123)   # the old float-seconds format

    date(str) = B.parse_date(str, 1, ncodeunits(str))
    @test date("2024-02-29") == Date(2024, 2, 29) && date("0001-01-01") == Date(1, 1, 1)
    @test_throws BigQueryError date("2024-2-29")

    time(str) = B.parse_time(str, 1, ncodeunits(str))
    @test time("00:00:00") == Time(0)
    @test time("23:59:59.999999") == Time(23, 59, 59, 999, 999)
    @test time("12:34:56.5") == Time(12, 34, 56, 500)

    datetime(str) = B.parse_datetime(str, 1, ncodeunits(str))
    @test datetime("2024-01-31T12:34:56") == DateTime(2024, 1, 31, 12, 34, 56)
    @test datetime("2024-01-31T12:34:56.789123") == DateTime(2024, 1, 31, 12, 34, 56, 789)
end

@testset "REST rows -> columns" begin
    fields = B.parse_schema(SCHEMA)
    truth = truth_table(300)
    rows = rest_rows(truth)
    body = "[\n" * join(rows, ",\n") * "\n]"
    cols = B.new_columns(fields)
    @test B.decode_rows!(cols, fields, body, 1, ncodeunits(body)) == 300
    check_table(B.to_dataframe(B.make_result(fields, cols)), truth)

    # A second page adds rows to the same columns.
    @test B.decode_rows!(cols, fields, body, 1, ncodeunits(body)) == 300
    @test length(cols[1]) == 600

    empty = B.new_columns(fields)
    @test B.decode_rows!(empty, fields, " [ ] ", 1, 5) == 0
    df = B.to_dataframe(B.make_result(fields, empty))
    @test nrow(df) == 0 && eltype(df.id) == Int64 && eltype(df.name) == String && eltype(df.tags) == Vector{String}

    # If the rows do not agree with the schema, the decoder throws an error. It does not read incorrect data.
    @test_throws BigQueryError B.decode_rows!(B.new_columns(fields), fields, "[{\"f\":[{\"v\":\"1\"}]}]", 1, 19)
end

@testset "other types over REST" begin
    schema = JSON.parse("""{"fields":[
        {"name":"big","type":"BIGNUMERIC"},{"name":"geo","type":"GEOGRAPHY"},{"name":"js","type":"JSON"},
        {"name":"iv","type":"INTERVAL"},{"name":"rng","type":"RANGE"},{"name":"req","type":"INT64","mode":"REQUIRED"},
        {"name":"nested","type":"STRUCT","mode":"REPEATED","fields":[
            {"name":"k","type":"STRING"},{"name":"vals","type":"FLOAT64","mode":"REPEATED"},
            {"name":"inner","type":"RECORD","fields":[{"name":"when","type":"DATE"}]}]}]}""")
    fields = B.parse_schema(schema)
    body = """[{"f":[{"v":"123456789012345678901234567890.5"},{"v":"POINT(1 2)"},{"v":"{\\"a\\":1}"},{"v":"1-2 3 4:5:6"},
                     {"v":"[2024-01-01, 2024-02-01)"},{"v":"5"},
                     {"v":[{"v":{"f":[{"v":"k1"},{"v":[{"v":"1.5"},{"v":"2.5"}]},{"v":{"f":[{"v":"2024-05-06"}]}}]}},
                           {"v":{"f":[{"v":null},{"v":[]},{"v":null}]}}]}]}]"""
    cols = B.new_columns(fields)
    @test B.decode_rows!(cols, fields, body, 1, ncodeunits(body)) == 1
    df = B.to_dataframe(B.make_result(fields, cols))
    @test df.big[1] isa BigFloat && df.big[1] == parse(BigFloat, "123456789012345678901234567890.5")
    @test df.geo == ["POINT(1 2)"] && df.js == ["{\"a\":1}"] && df.iv == ["1-2 3 4:5:6"]
    @test df.rng == ["[2024-01-01, 2024-02-01)"]
    @test df.req == [5]
    nested = df.nested[1]
    @test length(nested) == 2
    @test nested[1].k == "k1" && nested[1].vals == [1.5, 2.5] && nested[1].inner.when == Date(2024, 5, 6)
    @test nested[2].k === missing && isempty(nested[2].vals) && nested[2].inner === missing
end

@testset "Arrow batches -> columns" begin
    fields = B.parse_schema(SCHEMA)
    truth = truth_table(1000)
    arrow = arrow_columns(truth)
    for compress in (nothing, :zstd, :lz4)
        schema, batches = arrow_messages(arrow, [1:400, 401:401, 402:1000]; compress = compress)
        names, cols = B.decode_arrow(vcat(schema, batches...))
        @test names == collect(keys(truth))
        check_table(B.to_dataframe(B.make_result(fields, B.align_columns(fields, names, cols))), truth)
    end

    # The two wire formats must give the same results, and also the same element types.
    rows = rest_rows(truth)
    body = "[" * join(rows, ",") * "]"
    rest_cols = B.new_columns(fields)
    B.decode_rows!(rest_cols, fields, body, 1, ncodeunits(body))
    schema, batches = arrow_messages(arrow, [1:1000])
    names, cols = B.decode_arrow(vcat(schema, batches...))
    arrow_cols = B.align_columns(fields, names, cols)
    for (r, a) in zip(rest_cols, arrow_cols)
        @test typeof(r) == typeof(a)
        @test isequal(r, a)
    end

    # The column sequence is the sequence of the requested fields, also if the Arrow sequence is different.
    reordered = B.align_columns(fields[[3, 1]], names, cols)
    @test isequal(reordered[1], truth.name) && reordered[2] == truth.id
end

@testset "Arrow edge cases" begin
    TU = Arrow.Meta.TimeUnit
    big = Arrow.Decimal{76,38,Arrow.Int256}
    tbl = (
        before_epoch = [Arrow.Timestamp{TU.MICROSECOND,:UTC}(-1), Arrow.Timestamp{TU.MICROSECOND,:UTC}(-1_000_001)],
        nanos = [Arrow.Timestamp{TU.NANOSECOND,nothing}(1_500_000_000), Arrow.Timestamp{TU.NANOSECOND,nothing}(0)],
        bignum = [big(Arrow.Int256(15) * Arrow.Int256(10)^37), big(-Arrow.Int256(10)^38)],
        num = [Arrow.Decimal{38,9,Int128}(Int128(100_000_000)), Arrow.Decimal{38,9,Int128}(Int128(-1))],
        nums = [Int64[1, 2], Int64[]],
    )
    io = IOBuffer()
    Arrow.write(io, tbl)
    names, cols = B.decode_arrow(take!(io))
    @test cols[1] == [DateTime(1969, 12, 31, 23, 59, 59, 999), DateTime(1969, 12, 31, 23, 59, 58, 999)]
    @test cols[2] == [DateTime(1970, 1, 1, 0, 0, 1, 500), DateTime(1970)]
    @test cols[3] isa Vector{BigFloat} && cols[3] == [BigFloat("1.5"), BigFloat(-1)]
    @test cols[4] == [0.1, -1.0e-9]
    @test cols[5] isa Vector{Vector{Int64}} && cols[5] == [[1, 2], Int64[]]

    # A NUMERIC value with many digits: the Arrow decoder and the REST decoder must
    # give the same Float64. One division of a rounded Float64 can round two times.
    mismatches = 0
    for unscaled in vcat(rand(Int128(10)^17:Int128(10)^28, 20_000), Int128[0, 1, -1, 2^53, -(2^53) - 1, Int128(10)^38 - 1])
        digits = lpad(string(abs(unscaled)), 10, '0')
        text = (unscaled < 0 ? "-" : "") * digits[1:end-9] * "." * digits[end-8:end]
        arrow = B.cv(Float64, Arrow.Decimal{38,9,Int128}(unscaled))
        arrow == B.parse_float(text, 1, ncodeunits(text)) || (mismatches += 1)
    end
    @test mismatches == 0
    @test B.decimal_to_float(Int128(2543230519952347310236348560), 9) == 2.543230519952347e18
    @test B.decimal_to_float(-5, 0) == -5.0 && B.decimal_to_float(7, 30) == 7.0e-30
end

@testset "RANGE over REST and Arrow" begin
    TS, DT = Fixtures.ArrowTS, Fixtures.ArrowDT
    range_type(T) = NamedTuple{(:start, :end),Tuple{Union{Missing,T},Union{Missing,T}}}
    RD, RT, RS = range_type(Date), range_type(DT), range_type(TS)
    us = 1_577_836_800_000_000                # 2020-01-01T00:00:00Z
    dates = Union{Missing,RD}[RD((Date(2020), Date(2020, 12, 31))), RD((Date(2020), missing)),
                              RD((missing, Date(1, 1, 1))), RD((missing, missing)), missing]
    datetimes = Union{Missing,RT}[RT((DT(us), DT(us + 1))), RT((DT(us + 250_000), missing)),
                                  RT((missing, DT(-1))), RT((missing, missing)), missing]
    stamps = Union{Missing,RS}[RS((TS(us), TS(us + 1))), RS((TS(us + 250_000), missing)),
                               RS((missing, TS(-1))), RS((missing, missing)), missing]
    rest = (
        d = ["[2020-01-01, 2020-12-31)", "[2020-01-01, UNBOUNDED)", "[UNBOUNDED, 0001-01-01)",
             "[UNBOUNDED, UNBOUNDED)", missing],
        dt = ["[2020-01-01T00:00:00, 2020-01-01T00:00:00.000001)", "[2020-01-01T00:00:00.25, UNBOUNDED)",
              "[UNBOUNDED, 1969-12-31T23:59:59.999999)", "[UNBOUNDED, UNBOUNDED)", missing],
        ts = ["[$us, $(us + 1))", "[$(us + 250_000), UNBOUNDED)", "[UNBOUNDED, -1)",
              "[UNBOUNDED, UNBOUNDED)", missing],
    )
    expected = (
        d = rest.d,
        dt = replace(rest.dt, "[2020-01-01T00:00:00.25, UNBOUNDED)" => "[2020-01-01T00:00:00.250000, UNBOUNDED)"),
        ts = ["[2020-01-01T00:00:00Z, 2020-01-01T00:00:00.000001Z)", "[2020-01-01T00:00:00.250000Z, UNBOUNDED)",
              "[UNBOUNDED, 1969-12-31T23:59:59.999999Z)", "[UNBOUNDED, UNBOUNDED)", missing],
    )
    function arrow_decode(fields, tbl)
        io = IOBuffer()
        Arrow.write(io, tbl)
        return B.align_columns(fields, B.decode_arrow(take!(io))...)
    end
    function rest_decode(fields, rows)
        body = JSON.json(rows)
        cols = B.new_columns(fields)
        B.decode_rows!(cols, fields, body, 1, ncodeunits(body))
        return cols
    end
    v(x) = Dict("v" => x === missing ? nothing : x)
    f(xs...) = Dict("f" => [v(x) for x in xs])

    for (T, name, arrow) in (("DATE", :d, dates), ("DATETIME", :dt, datetimes), ("TIMESTAMP", :ts, stamps))
        text, want = rest[name], expected[name]
        range = Dict("name" => "r", "type" => "RANGE", "rangeElementType" => Dict("type" => T))
        fields = B.parse_schema(Dict("fields" => Any[
            range,
            Dict("name" => "st", "type" => "RECORD", "fields" => Any[range, Dict("name" => "k", "type" => "INTEGER")]),
            merge(range, Dict("name" => "rs", "mode" => "REPEATED")),
            Dict("name" => "sts", "type" => "RECORD", "mode" => "REPEATED", "fields" => Any[range]),
        ]))
        R = nonmissingtype(eltype(arrow))
        elements = R[x for x in arrow if x !== missing]
        n = length(arrow)
        tbl = (r = arrow,
               st = [(r = x, k = Int64(i)) for (i, x) in enumerate(arrow)],
               rs = [elements[1:min(i - 1, end)] for i in 1:n],
               sts = [[(r = x,) for x in elements[1:min(i - 1, end)]] for i in 1:n])
        texts = text[1:4]
        rows = [f(text[i], f(text[i], string(i)), [v(x) for x in texts[1:i-1]],
                  [v(f(x)) for x in texts[1:i-1]]) for i in 1:n]
        a, r = arrow_decode(fields, tbl), rest_decode(fields, rows)
        @test isequal(a[1], want)
        @test isequal([x.r for x in a[2]], want)
        @test a[3][5] == want[1:4] && [x.r for x in a[4][5]] == want[1:4]
        for (x, y) in zip(a, r)
            @test typeof(x) == typeof(y)
            @test isequal(x, y)
        end
    end

    # A STRUCT<start, end> has the same Arrow type as a RANGE, but it stays a STRUCT.
    for (T, arrow, want) in (("DATE", dates, Date(2020)), ("TIMESTAMP", stamps, DateTime(2020)))
        fields = B.parse_schema(Dict("fields" => Any[Dict("name" => "s", "type" => "RECORD", "fields" => Any[
            Dict("name" => "start", "type" => T), Dict("name" => "end", "type" => T)])]))
        col = arrow_decode(fields, (s = arrow,))[1]
        @test col[1].start === want && col[2][:end] === missing && col[5] === missing
        @test eltype(col) === B.column_type(fields[1])
    end

    # The REST decoder also accepts other formats. It does not change unknown text.
    ts_text = "[2020-01-01T00:00:00Z, 2020-01-01T00:00:00.500000Z)"
    @test B.range_text("[1.5778368E9, 1577836800.5)") == ts_text
    @test B.range_text("[2020-01-01 00:00:00+00, 2020-01-01 00:00:00.5 UTC)") == ts_text
    @test B.range_text(ts_text) == ts_text
    for text in ("", "RANGE", "[2020-01-01, soon)", "[5)", "[99999999999999999999, UNBOUNDED)")
        @test B.range_text(text) == text
    end
end

@testset "Arrow column of an incorrect type" begin
    fields(type) = B.parse_schema(Dict("fields" => Any[Dict("name" => "c", "type" => type)]))
    err = try
        B.align_columns(fields("INTEGER"), [:c], Any[["x"]])
    catch e
        e
    end
    @test err isa BigQueryError
    @test all(occursin(err.message), ("`c`", "String", "Int64"))
    @test_throws BigQueryError B.align_columns(fields("RANGE"), [:c], Any[[(a = 1,)]])
    # NULL in an array, and different field names in a STRUCT.
    repeated = B.parse_schema(Dict("fields" => Any[Dict("name" => "c", "type" => "INTEGER", "mode" => "REPEATED")]))
    @test_throws BigQueryError B.align_columns(repeated, [:c], Any[[[1, missing]]])
    record = B.parse_schema(Dict("fields" => Any[Dict("name" => "c", "type" => "RECORD", "fields" => Any[
        Dict("name" => "a", "type" => "INTEGER")])]))
    @test_throws BigQueryError B.align_columns(record, [:c], Any[[(b = 1,)]])
    @test B.align_columns(record, [:c], Any[[(a = 1,)]])[1] isa Vector{B.column_type(record[1])}
end

@testset "ORDER BY at the top level" begin
    @test B.has_order_by("SELECT * FROM t ORDER BY x")
    @test B.has_order_by("SELECT a FROM t\nORDER\n  BY a DESC LIMIT 5")
    @test B.has_order_by("SELECT a FROM t UNION ALL SELECT a FROM u ORDER BY a")
    @test B.has_order_by("SELECT (SELECT 1) AS x FROM t order by x")
    @test !B.has_order_by("SELECT * FROM t")
    @test !B.has_order_by("SELECT ROW_NUMBER() OVER (PARTITION BY a ORDER BY b) AS r FROM t")
    @test !B.has_order_by("SELECT ARRAY_AGG(x ORDER BY y) FROM t")
    @test !B.has_order_by("SELECT * FROM (SELECT * FROM t ORDER BY x)")
    @test !B.has_order_by("WITH c AS (SELECT * FROM t ORDER BY x) SELECT * FROM c")
    @test !B.has_order_by("SELECT * FROM t -- TODO: order by later")
    @test !B.has_order_by("SELECT * FROM t # order by x")
    @test !B.has_order_by("SELECT * FROM t /* order by x */")
    @test !B.has_order_by("SELECT 'order by' AS s, \"order by\" AS d, `order by` FROM t")
    @test !B.has_order_by("SELECT '''it's an order by''' AS s, 'a\\'order by' AS e FROM t")
    @test B.has_order_by("SELECT ')' AS p FROM t ORDER BY p")
    # Parentheses around the full query do not hide its ORDER BY.
    @test B.has_order_by("(SELECT * FROM t ORDER BY x)")
    @test B.has_order_by("  -- note\n ( /* a */ (SELECT f(a) FROM t ORDER BY x LIMIT 5) ) ; -- end\n")
    @test B.has_order_by("WITH a AS (SELECT 1), b AS (SELECT 2) (SELECT * FROM a ORDER BY x)")
    @test B.has_order_by("(WITH a AS (SELECT 1) # note (\n ((SELECT * FROM a ORDER BY x)))")
    @test B.has_order_by("CREATE TEMP FUNCTION f(x INT64) AS (x + 1); (SELECT f(a) FROM t ORDER BY a)")
    @test !B.has_order_by("(SELECT * FROM t)")
    @test !B.has_order_by("(SELECT * FROM (SELECT * FROM t ORDER BY x))")
    @test !B.has_order_by("(SELECT ROW_NUMBER() OVER (ORDER BY b) AS r, `f`(ARRAY_AGG(x ORDER BY y)) FROM t)")
    @test !B.has_order_by("(WITH c AS (SELECT * FROM t ORDER BY x) SELECT * FROM c)")
    @test !B.has_order_by("WITH c AS ((SELECT * FROM t ORDER BY x)) (SELECT * FROM c)")
end

@testset "column assembly" begin
    @test B.narrow_column(Union{Missing,Int}[1, 2]) isa Vector{Int}
    @test B.narrow_column(Union{Missing,Int}[1, missing]) isa Vector{Union{Missing,Int}}
    @test B.narrow_column(Union{Missing,Int}[]) isa Vector{Int}
    @test B.narrow_column([missing, missing]) isa Vector{Missing}
    chunks = Vector{Any}[Any[[1, 2], ["a", "b"]], Any[[3], ["c"]], Any[Int[], String[]]]
    @test B.concat_chunks(chunks, 2) == Any[[1, 2, 3], ["a", "b", "c"]]
    @test B.unique_names(["a", "b", "a", "a", "a_1"]) == [:a, :b, :a_1, :a_2, :a_1_1]
end
