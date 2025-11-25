include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

function combine_values(a, b)
    sleep(0.2 + 0.1*rand())  #
    result = a * 2 + b * 2
    println("[comb] ($a, $b) -> $result")
    result
end

function square_value(x)
    sleep(0.1 + 0.05*rand())
    result = x^2
    println("[square] $x -> $result")
    result
end

function aggregate_results(values)
    sleep(0.3)
    total = sum(values)
    avg = total / length(values)
    println("[aggregate] total: $total, avg: $avg")
    Dict("total" => total, "average" => avg)
end

function main_async()
    torcjulia.enable_stealing()
    
    data_tuples = [(i, i*10) for i in 1:10]  
    println("starting starmap async...")
    combined_ar = torcjulia.torc_starmap_async(
        combine_values, data_tuples;
        callback = r -> println("starmap callback: processed $(length(r)) items")
    )

    numbers = collect(1:10) 
    println("starting map async...")
    squared_ar = torcjulia.torc_map_async(
        square_value, numbers;
        chunksize = UInt(5),
        callback = r -> println("map callback: processed $(length(r)) items")
    )

    println("doing other independent work...")
    sleep(1.0)
    println("other work done")

    combined_results = torcjulia.get(combined_ar)
    squared_results = torcjulia.get(squared_ar)

    println("| results |")
    println("starmap length: $(length(combined_results))")
    println("map length: $(length(squared_results))")

    agg_ar = torcjulia.torc_map_async(
        aggregate_results, [combined_results, squared_results];
        callback = r -> println("aggregation callback: done")
    )

    final_agg = torcjulia.get(agg_ar)
    println("\n-> final aggregation: $final_agg")
    final_score = final_agg[1]["total"] + final_agg[2]["total"]
    println("final score (sum of totals): $final_score")
end

torcjulia.start(main_async)
