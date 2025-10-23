# Test of atomic mechanism for tracking parent task dependencies

using Base.Threads

main_task = Dict(:deps => Atomic{UInt64}(100))

function dec_deps(n)
    for _ in 1:n
        atomic_sub!(main_task[:deps], UInt64(1))
        println("Thread $(threadid()) decremented, new value: ", main_task[:deps][])
    end
end

tasks = [@spawn dec_deps(3) for _ in 1:8]

foreach(fetch, tasks)

println("total deps: ", main_task[:deps][])