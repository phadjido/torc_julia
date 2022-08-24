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

q = ConcurrentQueue{Any}();

function delay()
    s = 0
    for i = 1:10000
       for j = 1:10000
         s += sin(i)*cos(j)
       end
    end
    return s
end

function task(arg)
    tid = threadid()
    println("tid= $(tid) arg= $(arg)")

    while true
        # y = popfirst!(q)
        y = maybepopfirst!(q)
        # println(y)
        if y == nothing 
            println("is nothing")
            break
        else
            y = something(y)
            # println(pointer_from_objref(y))
            t0 = time_ns()*1e-9
            println(tid, " ", y["t"])
            # sleep(y["t"])
            delay()
            t1 = time_ns()*1e-9
            println(t1-t0)
        end
    end

    return 0
end


function main()

    for i = 1:4
        p = Dict("t" => i, "id" => -1)
        p["id"] = pointer_from_objref(p)
        push!(q, p)
    end

    println("after put, before take")

    gt0 = time_ns()*1e-9

    @sync begin
        Threads.@spawn begin
            task(1)
        end
        # Threads.@spawn begin
        #    task(2)
        #end
        task(0)
    end
    gt1 = time_ns()*1e-9
    println("total elapsed time=", gt1-gt0)
    

    return 0    

end

@time main()
@time main()
@time main()

