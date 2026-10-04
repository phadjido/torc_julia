using Distributed

n_workers = parse(Int64, get(ENV, "NUM_WORKERS", "1"))
addprocs(n_workers-1)

using Dagger

@everywhere function mytask(i)
    println(
        "task=$i ",
        "worker=$(myid()) ",
        "pid=$(getpid()) ",
        "thread=$(Threads.threadid())"
    )

    # println("Task $i started")
    sleep(1)
    # x = 0.0
    # for k in 1:500_000_000
    #    x += sin(k + i)
    # end

    # println("Task $i finished")
    x = (myid() - 1) * Threads.nthreads() + (Threads.threadid() - 1)
end


#function run_round_scope(sc, ntasks)
#    t0 = time_ns()
    # The scope restricts tasks to the given workers; Dagger still
    # load-balances (and work-steals) among all their threads.
#    tasks = [Dagger.@spawn scope=sc mytask(i) for i in 1:ntasks]
#    results = fetch.(tasks)
#    elapsed = (time_ns() - t0) / 1e9
#    println("Time taken to execute tasks: $elapsed seconds")
#    println("Results: $results")
#end


function run_round(ntasks)
    t0 = time_ns()
    tasks = [Dagger.@spawn mytask(i) for i in 1:ntasks]
    results = fetch.(tasks)
    elapsed = (time_ns() - t0) / 1e9
    println("Time taken to execute tasks: $elapsed seconds")
    println("Results: $results")
end


function main()
    # workers() excludes pid 1 once at least one worker has been added
    # exec_workers = workers()
    # if exec_workers == [1]
    #    @warn "No workers added; tasks will run on the main process"
    # end
    # println("Executing on workers: $exec_workers (main process = scheduler only)")

    # Build the scope once and reuse it for every task
    # sc = Dagger.scope(workers=exec_workers)
    # run_round_scope(sc, 16)

    run_round(32)
    run_round(32)

end

main()
