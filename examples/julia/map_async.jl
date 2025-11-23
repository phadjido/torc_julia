include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

function fetch_data(id)
    sleep(1.0)
    println("  [Fetch] ID $id")
    return Dict("id" => id, "value" => id * 3)
end

function process_data(data_dict)
    sleep(rand(0.3:0.1:0.8))
    processed = data_dict["value"] * 2 + 10
    println("  [Process] ID $(data_dict["id"]): $(data_dict["value"]) -> $processed")
    return Dict("id" => data_dict["id"], "processed" => processed)
end

function aggregate_results(results)
    sleep(1.0)
    total = sum(r["processed"] for r in results)
    avg = total / length(results)
    println("  [Aggregate] Total: $total, Avg: $avg")
    Dict("total" => total, "average" => avg)
end

function expensive_computation(n)
    sleep(2.0)
    result = sum(i^2 for i in 1:n)
    println("  [Compute] n=$n -> $result")
    result
end

function process_batch(batch)
    sleep(0.5)
    result = sum(batch) * 2
    println("  [Batch] $batch -> $result")
    result
end

function main()
    torcjulia.enable_stealing()
    
    println("Starting fetch...")
    fetch_ar = torcjulia.torc_map_async(fetch_data, 1:8; 
        callback = r -> println("✓ Fetch callback: $(length(r)) items ready"))
    
    println("Independent comps...")
    compute_ar = torcjulia.torc_map_async(expensive_computation, [5000, 7000, 10000];
        callback = r -> println("✓ Compute callback: $r"))
    
    println("Waiting for fetch...")
    fetched_data = torcjulia.get(fetch_ar)
    println("Fetch complete: $(length(fetched_data)) items\n")
    
    println("Processing data...")
    process_ar = torcjulia.torc_map_async(process_data, fetched_data; chunksize = UInt(2),
        callback = r -> println("✓ Process callback: $(length(r)) items processed"))
    
    println("Waiting for computations...")
    compute_results = torcjulia.get(compute_ar)
    println("Computations complete: $compute_results\n")
    
    println("Waiting for processing...")
    processed_data = torcjulia.get(process_ar)
    println("Processing complete\n")
    
    println("Aggregating...")
    agg_ar = torcjulia.torc_map_async(aggregate_results, [processed_data];
        callback = r -> println("✓ Aggregate callback: $(r[1])"))
    
    println("Batch processing...")
    batch_ar = torcjulia.torc_map_async(process_batch, [[1,2,3], [4,5,6], [7,8,9], [10,11,12]];
        callback = r -> println("✓ Batch callback: $r"))
    
    final_agg = torcjulia.get(agg_ar)
    batch_results = torcjulia.get(batch_ar)
    
    final_score = final_agg[1]["total"] + sum(batch_results) + sum(compute_results)
    println("\nFinal score: $final_score")
end

torcjulia.start(main)