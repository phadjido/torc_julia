include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

function foo(A, i, x)
    println("foo: A = $(A), id = $(UInt(pointer_from_objref(A)))")
    println("foo begins")
    println("foo: A = $(A)")
    A[i] += x
    println("foo2: A = $(A)")
end

function bar(A, i, x)
    println("bar: A = $(A), id = $(UInt(pointer_from_objref(A)))")
    println("bar begins")
    println("bar: A = $(A)")
    A[i] += x
    println("bar2: A = $(A)")
end

function main()
    N = 1
    A = torcjulia.shm_alloc((N,), Int32)
    println("Initial array: $A")

    if torcjulia.node_id() == 0
        for i in 1:N
            A[i] = 1
        end
    end

    println("before submitting: $A")

    q = 0
    torcjulia.submit(foo, A, 1, 10, qid = q, forced_node = true)
    torcjulia.torc_wait()

    q = (q  + 1) % torcjulia.num_nodes()
    torcjulia.submit(bar, A, 1, 100, qid = q, forced_node = true)
    torcjulia.torc_wait()

    q = (q  + 1) % torcjulia.num_nodes()
    torcjulia.submit(foo, A, 1, 1000, qid = q, forced_node = true)
    torcjulia.torc_wait()

    q = (q  + 1) % torcjulia.num_nodes()
    torcjulia.submit(bar, A, 1, 10000, qid = q, forced_node = true)
    torcjulia.torc_wait()

    println("main: A => $(A[1])")
end

torcjulia.start(main)