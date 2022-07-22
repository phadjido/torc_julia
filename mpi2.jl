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
    velocity::Float32
    name::SVector{10,Char}
    mass::Float64
end

function Particle()
    return Particle(
        rand(Float32),
        rand(Float32),
        rand(Float32),
        rand(Float32),
        collect(randstring(10)),
        rand(),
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
    p = Particle()
    println("p= $(p)")

    ptr = unsafe_pointer_from_objref(Particle)
    println("0 ptr= $(ptr)")

    pp = unsafe_pointer_to_objref(ptr)
    println("0 pp= $(pp)")

    MPI.Send(p, 1, 0, comm)
else

    ptr = unsafe_pointer_from_objref(Particle)
    println("1 ptr= $(ptr)")

    pp = unsafe_pointer_to_objref(ptr)
    println("1 pp= $(pp)")


    recvbuf = Vector{Particle}(undef, 1)
    MPI.Recv!(recvbuf, 0, 0, comm)
    for p in recvbuf
        println(p)
    end

end


MPI.Finalize()
