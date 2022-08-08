# examples/01-hello.jl
using MPI
using StaticArrays
using Random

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

MPI.Init()

comm = MPI.COMM_WORLD
size = MPI.Comm_size(comm)
rank = MPI.Comm_rank(comm)

comm = MPI.COMM_WORLD
print("Hello julia, I am rank $(MPI.Comm_rank(comm)) of $(MPI.Comm_size(comm))\n")
MPI.Barrier(comm)


if rank == 0
    pt = Particle()
    f = x -> x^2 + 2x - 1
    x = [100, 200]
    p = Dict("a" => [1, 2, [3, 4]], "b" => x, "f" => f, "pt" => pt)

    println("p= $(p)")
    println(p["a"])
    println(p["f"])
    f2 = p["f"]
    y = f2(3)
    println(y)
    

#    MPI.bcast(p, 0, comm)
    MPI.send(p, 1, 0, comm)
else
    # recvbuf = Dict("a" => [3, 3])
    recvbuf = nothing 
    # recvbuf = MPI.bcast(recvbuf, 0, comm)
    recvbuf = MPI.recv(0, 0, comm)

    # MPI.Recv!(recvbuf, 0, 0, comm)
    println(recvbuf)
 
    f = recvbuf[1]["f"]
    println(f(2))

    pt = recvbuf[1]["pt"]
    println(pt)
    # f = get(recvbuf, "f", 0)
    # y = f(2)

end


MPI.Finalize()
