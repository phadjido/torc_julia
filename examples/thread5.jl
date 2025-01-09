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

torc_tls_curr_task_array = [-1 for i = 1:Threads.nthreads()]
torc_tls_id_array = [-1 for i = 1:Threads.nthreads()]

function torc_tls_get_curr_task()
   tid = threadid()
   return torc_tls_curr_task_array[tid]
end

function torc_tls_set_curr_task(task)
   tid = threadid()
   torc_tls_curr_task_array[tid] = task
end

function torc_tls_get_id()
   tid = threadid()
   return torc_tls_id_array[tid]
end

function torc_tls_set_id(id)
   tid = threadid()
   torc_tls_id_array[tid] = id
end

function delay()
    s = 0
    for i = 1:10000
       for j = 1:10000
         s += sin(i)*cos(j)
       end
    end
    println("delay: ", torc_tls_get_curr_task(), " ", torc_tls_get_id())
    return s
end

l = SpinLock();
counter = 0

function thread_func(arg)
    tid = threadid()
    println("tid= $(tid) arg= $(arg)")
    torc_tls_set_curr_task(33+arg)
    torc_tls_set_id(arg)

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

    nt = Threads.nthreads()
    print("This is thread: ", threadid())
    gt0 = time_ns()*1e-9
    @threads :static for i in 1:nt
        if i == 1
           thread_func(i)
        else
           thread_func(i)
        end
    end

    #@sync begin
    #    for i in 1:4
    #        Threads.@spawn task(i)
    #    end
    #    # task(0)
    #end
    gt1 = time_ns()*1e-9
    println("total elapsed time=", gt1-gt0)
    println("counter=", counter)
    
    return 0    

end

@time main()
@time main()
@time main()

