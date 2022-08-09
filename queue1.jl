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

# must be isbitstype so we're using SVector here
struct Particle
    x::Float32
    y::Float32
    z::Float32
end

function Particle()
    return Particle(
        rand(Float32),
        rand(Float32),
        rand(Float32),
    )
end


# q = Queue{Any}()
q = ConcurrentQueue{Any}();

function main()
    pt = Particle()
    f = x -> x^2 + 2x - 1
    x = [100, 200]
    # p = Dict("a" => [1, 2, [3, 4]], "b" => x, "f" => f, "pt" => pt, "res" => 0)

    p = Dict("x" => x, "id" => 33)
    p["id"] = pointer_from_objref(p)
    p["res"] = 0

    p2 = Dict("a" => 1, "b" => 2)

    println(pointer_from_objref(p))

    # enqueue!(q, p)
    # enqueue!(q, p2)
    push!(q, p)
    push!(q, p2)

    println("after put, before take")

    # y = dequeue!(q)
    y = popfirst!(q)

    println(y)
    println(pointer_from_objref(y))

    # y = dequeue!(q)
    y = popfirst!(q)

    println(y)
    println(pointer_from_objref(y))

    return 0    

end

main()

