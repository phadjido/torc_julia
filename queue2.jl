# examples/01-hello.jl
using MPI
using StaticArrays
using Random
using DataStructures
using ConcurrentCollections

function unsafe_pointer_from_objref(@nospecialize(x))
    #= Warning Danger=#
    ccall(:jl_value_ptr, Ptr{Cvoid}, (Any,), x)
end

q = ConcurrentQueue{Any}();

function main()

    for i = 1:3
        p = Dict("t" => i, "id" => -1)
        p["id"] = pointer_from_objref(p)
        push!(q, p)
    end

    println("after put, before take")

    gt0 = time_ns()*1e-9
    while true
        # y = popfirst!(q)
        y = maybepopfirst!(q)
        println(y)
        if y == nothing 
            println("is nothing")
            break
        else
            y = something(y)
            println(pointer_from_objref(y))
            t0 = time_ns()*1e-9
            sleep(y["t"])
            t1 = time_ns()*1e-9
            println(t1-t0)
        end
    end
    gt1 = time_ns()*1e-9
    println("total elapsed time=", gt1-gt0)
    

    return 0    

end

main()

