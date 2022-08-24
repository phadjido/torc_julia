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


function send_args(args...)
    println(args)
    # z = f(args)

    p = Dict("args" => args, "id" => 33)
    p["id"] = pointer_from_objref(p)
    p["res"] = 0

    MPI.send(p, 1, 0, comm)

end



if rank == 0
    pt = Particle()
    f = x -> x^2 + 2x - 1
    x = [100, 200]
    p = Dict("a" => [1, 2, [3, 4]], "b" => x, "f" => f, "pt" => pt, "res" => 0)

    send_args(x, f, pt)

    recvbuf = nothing 
    recvbuf = MPI.recv(1, 0, comm)
    desc = recvbuf[1]
    println("desc=", desc)
    println("desc[res]=", desc["res"]) 
    return 0    

#    MPI.bcast(p, 0, comm)
else
    # recvbuf = Dict("a" => [3, 3])
    recvbuf = nothing 
    # recvbuf = MPI.bcast(recvbuf, 0, comm)
    recvbuf = MPI.recv(0, 0, comm)

    # MPI.Recv!(recvbuf, 0, 0, comm)
    println(recvbuf)

    desc = recvbuf[1]
    println(desc)

    desc["res"] = 33
    delete!(desc, "args")
    MPI.send(desc, 0, 0, comm)

    # pt = recvbuf[1]["pt"]
    # println(pt)

 
    # f = get(recvbuf, "f", 0)
    # y = f(2)

end


MPI.Finalize()
