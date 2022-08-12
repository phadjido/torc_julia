# examples/01-hello.jl
using MPI
using StaticArrays
using Random
using DataStructures
using ConcurrentCollections
using Base.Threads

function unsafe_pointer_from_objref(@nospecialize(x))
    #= Warning Danger=#
    ccall(:jl_value_ptr, Ptr{Cvoid}, (Any,), x)
end


function delay()
    s = 0
    for i = 1:10000
       for j = 1:10000
         s += sin(i)*cos(j)
       end
    end
    return s
end

l = SpinLock();
counter = 0

function task(arg)
    tid = threadid()
    println("tid= $(tid) arg= $(arg)")

    for i = 1:100
        lock(l)
        global counter += 1
        unlock(l)
    end

    t0 = time_ns()*1e-9
    delay()
    # sleep(1)
    t1 = time_ns()*1e-9
    println(t1-t0)

    return 0
end

function main()

    gt0 = time_ns()*1e-9
    #@threads for i in 1:4
    #    if i == 1
    #       task(i)
    #    else
    #       task(i)
    #    end
    #end

    @sync begin
        for i in 1:4
            Threads.@spawn task(i)
        end
        # task(0)
    end
    gt1 = time_ns()*1e-9
    println("total elapsed time=", gt1-gt0)
    println("counter=", counter)
    
    return 0    

end

@time main()
@time main()
@time main()

