using Distributed

# ---- Configuration (override via environment variables) ----
remote_host  = get(ENV, "REMOTE_HOST", "phadjido@150.140.143.251")      # [user@]host[:port]
n_local      = parse(Int, get(ENV, "NUM_LOCAL_WORKERS", "1"))
n_remote     = parse(Int, get(ENV, "NUM_REMOTE_WORKERS", "1"))
nthreads     = parse(Int, get(ENV, "WORKER_THREADS", "4"))
remote_julia = get(ENV, "REMOTE_JULIA", "julia")           # path to julia on host2
remote_proj  = get(ENV, "REMOTE_PROJECT", pwd())           # project dir on host2

# Local workers (same machine as the master)
addprocs(n_local; exeflags=`--threads=$nthreads --project=$(Base.active_project())`)

# Remote workers over SSH. Env vars like JULIA_NUM_THREADS are NOT forwarded,
# so threads and project are passed as command-line flags.
# exeflags must be a Cmd (backticks): a String is treated as ONE single flag.
addprocs([(remote_host, n_remote)];
         exename=remote_julia,
         dir=remote_proj,
         exeflags=`--threads=$nthreads --project=$remote_proj`)

# Diagnostics: what does each worker see BEFORE loading Dagger?
for w in workers()
    info = remotecall_fetch(w) do
        (host    = gethostname(),
         julia   = joinpath(Sys.BINDIR, "julia"),
         version = VERSION,
         threads = Threads.nthreads(),
         project = Base.active_project(),
         depot   = first(DEPOT_PATH),
         dagger  = Base.find_package("Dagger"))
    end
    println("worker $w: ", info)
    info.dagger === nothing && error("Dagger not found on worker $w ($(info.host)); see project/depot above")
end

@everywhere using Dagger

@everywhere function mytask(i)
    println("task=$i worker=$(myid()) host=$(gethostname()) thread=$(Threads.threadid())")
    # x = 0.0
    sleep(1)
    # for k in 1:500_000_000
    #    x += sin(k + i)
    # end
    x = (myid() - 1) * Threads.nthreads() + (Threads.threadid() - 1)
end

function run_round(ntasks)
    t0 = time_ns()
    tasks = [Dagger.@spawn mytask(i) for i in 1:ntasks]
    results = fetch.(tasks)
    println("Time taken to execute tasks: $((time_ns() - t0) / 1e9) seconds")
    println(results)
end

function main()
    for w in workers()
        h = remotecall_fetch(gethostname, w)
        t = remotecall_fetch(Threads.nthreads, w)
        println("worker $w on $h with $t threads")
    end
    run_round(32)
    run_round(32)
end

main()
