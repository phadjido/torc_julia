# parallel out-of-core preprocessing of large tabular data (csv files)
# computes mean and std per column for z-score normalization (fitting)
# distributes computation across row blocks using Dagger

using Distributed   

n_workers = parse(Int64, get(ENV, "NUM_WORKERS", "4"))
addprocs(n_workers)

using Dagger

@everywhere begin
    using Printf

    OFFSETS_FILEPATH = "/path/to/offsets/file (.dat)"
    DATASET_FILEPATH = "path/to/dataset/file (.csv)"
    NROWS = 17978709 # total number of dataset's samples
    NCOLS = 700 # total number of dataset's input features

    function fetch_offsets(filename::String)::Vector{UInt64}
        offsets = UInt64[]
        open(filename, "r") do io
            while !eof(io)
                push!(offsets, read(io, UInt64))
            end
        end
        offsets
    end

    function parse_csv_line!(buffer::Vector{Float64}, line::String, delimiter::Char = ',')
        start = 1
        idx = 1
        len = length(line)
        @inbounds for i in 1:len
            c = line[i]
            if c == delimiter || c == '\n' || c == '\r'
                if i > start
                    buffer[idx] = parse(Float64, SubString(line, start, i - 1))
                    idx += 1
                end
                start = i + 1
            end
        end
        if start <= len
            buffer[idx] = parse(Float64, SubString(line, start, len))
        end
        nothing
    end

    function partial_fit(offset::UInt64, path::String, num_rows::Int, ncols::Int)
        buffer = Vector{Float64}(undef, ncols)
        io = open(path, "r")
        seek(io, offset)

        _mean = zeros(Float64, ncols)
        _m2 = zeros(Float64, ncols)
        n = 0

        @inbounds for _ in 1:num_rows
            eof(io) && break
            line = readline(io)
            parse_csv_line!(buffer, line)
            n += 1

            for j in 1:ncols
                x = buffer[j]
                delta = x - _mean[j]
                _mean[j] += delta / n
                delta2 = x - _mean[j]
                _m2[j] += delta * delta2
            end
        end
        close(io)

        if n <= 1
            _var = zeros(Float64, ncols)
        else
            _var = _m2 ./ (n - 1)
        end

        n, _mean, _var
    end

    function merge_block_stats(n1, mean1, var1, n2, mean2, var2)
        if n1 == 0; return n2, mean2, var2; end
        if n2 == 0; return n1, mean1, var1; end

        n = n1 + n2
        ncols = length(mean1)
        _mean = Vector{Float64}(undef, ncols)
        _var = Vector{Float64}(undef, ncols)

        @inbounds for j in 1:ncols
            δ = mean2[j] - mean1[j]
            _mean[j] = (n1 * mean1[j] + n2 * mean2[j]) / n
            _var[j] = ((n1 - 1) * var1[j] + (n2 - 1) * var2[j] + δ * δ * n1 * n2 / n) / (n - 1)
        end

        n, _mean, _var
    end

    function reduce_stats(results)
        n_total, mean_total, var_total = results[1]
        for i in 2:length(results)
            n_total, mean_total, var_total = merge_block_stats(
                n_total, mean_total, var_total,
                results[i]...
            )
        end
        mean_total, sqrt.(var_total)
    end
end 

function main()
    offsets = fetch_offsets(OFFSETS_FILEPATH)
    num_tasks = length(offsets)
    rows_per_block = cld(NROWS, num_tasks)
    println("Total number of tasks (== total number of blocks): $num_tasks")

    t0 = time()
    
    tasks = [
        Dagger.@spawn partial_fit(
            offset,
            DATASET_FILEPATH,
            rows_per_block,
            NCOLS
        ) for offset in offsets
    ]

    res = fetch.(tasks)

    elapsed = time() - t0

    mean, std = reduce_stats(res)

    @printf("Total time: %.3f secs\n", elapsed)
    for j in 1:min(5, NCOLS)
        @printf("Col %d => mean: %.12f, std: %.12f\n", j, mean[j], std[j])
    end
end

main()