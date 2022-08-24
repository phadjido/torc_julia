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
    f::UInt
end

function Particle(f)
    return Particle(
        rand(Float32),
        rand(Float32),
        rand(Float32),
        f,
    )
end

function process(p)
    println("process", p)
end

function process1(p)
    println("process1", p)
end


# AA = [unsafe_pointer_from_objref(process), unsafe_pointer_from_objref(process1)]
AA = [process, process1]


function serverthread()
    recvbuf = Vector{Particle}(undef, 1)

    MPI.Recv!(recvbuf, 0, 33, comm)
    for p in recvbuf
        # println("33", p)
        # fp = unsafe_pointer_to_objref(Ptr{UInt}(p.f))

        # fp = p.f
        # println("fp=", fp)
        # fpp = Ptr{Nothing}(fp)
        # println("fpp=", fpp)
        # p_f = unsafe_pointer_from_objref(process)

        p_f = AA[p.f]
        println("p_f=", p_f)
        p_f(p)
        # process(p)
    end

    MPI.Recv!(recvbuf, 0, 44, comm)
    for p in recvbuf
        # println("44", p)
        p_f = AA[p.f]
        # println("p_f=", p_f)
        p_f(p)
        # process1(p)
    end
   
end



MPI.Init()

comm = MPI.COMM_WORLD
size = MPI.Comm_size(comm)
rank = MPI.Comm_rank(comm)

print("Hello julia, I am rank $(MPI.Comm_rank(comm)) of $(MPI.Comm_size(comm))\n")

MPI.Barrier(comm)

if rank == 0
    println(rank, " ", AA)
end

MPI.Barrier(comm)

if rank == 1
    println(rank, " ", AA)
end

MPI.Barrier(comm)



p_f = unsafe_pointer_from_objref(process)
println("p_f", p_f)

p_f1 = unsafe_pointer_from_objref(process1)
println("p_f1", p_f1)

MPI.Barrier(comm)
if rank == 0
    p_f = 1
    p = Particle(p_f)

    println("p= $(p)")

    p_f1 = 2  # unsafe_pointer_from_objref(process1)
    p1 = Particle(p_f1)
    println("p1= $(p1)")

    ptr = unsafe_pointer_from_objref(Particle)
    println("0 ptr= $(ptr)")

    pp = unsafe_pointer_to_objref(ptr)
    println("0 pp= $(pp)")

    MPI.Send(p, 1, 33, comm)
    MPI.Send(p1, 1, 44, comm)
else

    @sync begin
        Threads.@spawn begin
            serverthread()
        end
    end

end


MPI.Finalize()
