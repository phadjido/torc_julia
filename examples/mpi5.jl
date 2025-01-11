# examples/01-hello.jl
using MPI
using StaticArrays
using Random

#function unsafe_pointer_from_objref(@nospecialize(x))
#    #= Warning Danger=#
#    ccall(:jl_value_ptr, Ptr{Cvoid}, (Any,), x)
#end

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
    # println(args)
    # z = f(args)

    p = Dict("args" => args, "id" => 33)
    p["id"] = UInt64(pointer_from_objref(p))
    p["res"] = 0
		println(rank, ":sending p=", p)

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
    println(rank, ":desc=", desc)
    println(rank, ":desc[res]=", desc["res"]) 
    println(rank, ":desc[id]=", desc["id"]) 

    # ptr = unsafe_load(desc["id"])
    # println("ptr=", ptr)

		ptr = Ptr{UInt64}(desc["id"])
    println(ptr)
    init_desc = unsafe_pointer_to_objref(ptr)
    # init_desc = unsafe_pointer_to_objref(desc["id"])
    println("init_desc=", init_desc)

    return 0    

#    MPI.bcast(p, 0, comm)
else
    # recvbuf = Dict("a" => [3, 3])
    recvbuf = nothing 
    # recvbuf = MPI.bcast(recvbuf, 0, comm)
    recvbuf = MPI.recv(0, 0, comm)

    # MPI.Recv!(recvbuf, 0, 0, comm)
    # println(recvbuf)

    desc = recvbuf[1]
    println(rank, "desc=", desc)

    desc["res"] = 33
    delete!(desc, "args")
    MPI.send(desc, 0, 0, comm)

    # pt = recvbuf[1]["pt"]
    # println(pt)

 
    # f = get(recvbuf, "f", 0)
    # y = f(2)

end


MPI.Finalize()
