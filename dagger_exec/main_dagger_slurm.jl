# Launched by:  srun ... julia --project=. --threads=$SLURM_CPUS_PER_TASK main_dagger_slurm.jl
#
# Every process is a Slurm task with the same CPU binding (like an MPI launch).
#   rank 0      -> Dagger master (also computes, plain Dagger.@spawn)
#   rank 1..N-1 -> Distributed workers that connect to the master
#
# Rank 0 publishes its address in a file in the (shared) submit directory;
# the other ranks wait for that file and then connect.

using Distributed, Sockets
using ElasticClusterManager

rank      = parse(Int, ENV["SLURM_PROCID"])
ntasks    = parse(Int, ENV["SLURM_NTASKS"])
cookie    = ENV["DAGGER_COOKIE"]                     # set in the sbatch script, max 16 chars
jobid     = ENV["SLURM_JOB_ID"]
addr_file = joinpath(get(ENV, "SLURM_SUBMIT_DIR", pwd()), ".dagger_master_$jobid")

# ------------------------------------------------------------------ workers
if rank != 0
    t0 = time()
    while !isfile(addr_file)
        time() - t0 > 300 && error("rank $rank: master address file $addr_file did not appear")
        sleep(0.2)
    end
    host, port = split(strip(read(addr_file, String)), ":")
    # Connects to the master and runs the worker loop; exits when the master disconnects.
    ElasticClusterManager.elastic_worker(cookie, String(host), parse(Int, port))
    exit(0)
end

# ------------------------------------------------------------------ master (rank 0)
em = ElasticManager(addr=:auto, port=0, cookie=cookie)   # port=0: pick any free port
host = string(em.sockname[1])
port = Int(em.sockname[2])
tmp = addr_file * ".tmp"
write(tmp, "$host:$port")
mv(tmp, addr_file; force=true)                           # atomic publish
println("master: rank 0 on $(gethostname()) listening on $host:$port, ",
        "waiting for $(ntasks - 1) workers")

t0 = time()
while nprocs() < ntasks                                  # nprocs() includes the master
    time() - t0 > 300 && error("only $(nprocs() - 1) of $(ntasks - 1) workers connected")
    sleep(0.2)
end
rm(addr_file; force=true)
println("all $(ntasks - 1) workers connected after $(round(time() - t0, digits=1)) s")

# Diagnostics: host, threads and CPU binding of every process (master included)
for p in procs()
    info = remotecall_fetch(p) do
        line = first(filter(startswith("Cpus_allowed_list"), readlines("/proc/self/status")))
        (host = gethostname(), rank = get(ENV, "SLURM_PROCID", "?"),
         threads = Threads.nthreads(), cpus = strip(split(line, ':')[2]))
    end
    println("proc $p: ", info)
end

@everywhere using Dagger

@everywhere function mytask(i)
    println("task=$i worker=$(myid()) host=$(gethostname()) thread=$(Threads.threadid())")
    sleep(1)
    # x = 0.0
    # for k in 1:500_000_000
    #     x += sin(k + i)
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
    run_round(32)
    run_round(32)
end

main()

rmprocs(workers())   # workers exit, so the srun step can finish
