# example of an MPI deadlock even when initialization is done with MPI.MULTIPLE_THREADS
# if lines 24 and 34 are uncommented, the program may hang.
# something happens with a global lock that blocks the server thread, while the other
# threads are waiting on recv. According to the MPI specification with MPI.MULTIPLE_THREADS,
# this should not happen, but it does in practice depending on the implementation
# (I haven't figured out exactly why yet; this issue is bypassed using Iprobe in the consumers)

using MPI

MPI.Init_thread(MPI.THREAD_MULTIPLE)
const comm = MPI.COMM_WORLD
const rank = MPI.Comm_rank(comm)
const size = MPI.Comm_size(comm)

const N = 2  # total ping-pong iterations

const tag_recv = 1; const tag_send = 2

function server()
    source = mod(rank-1+size, size)
    for i in 1:N
        flag = false
        while !flag
            println("Enters")
            flag = MPI.Iprobe(comm; source = source, tag = tag_recv)
            if flag
                obj = MPI.recv(comm; source=source, tag=tag_recv)
                println("Rank $rank Thread 1 received $obj from Rank $source")

                reply = obj + 1000
                MPI.send(reply, comm; dest=source, tag=tag_send)
                println("Rank $rank Thread 1 sent reply $reply to Rank $source")
            else
                println("Sleeping...")
                sleep(2) 
            end
        end
    end
end

function consumer()
    target = mod(rank+1, size)
    for i in 1:N
        sleep(1)
        msg = rank*10 + i
        MPI.send(msg, comm; dest=target, tag=tag_recv)
        println("Rank $rank Thread 2 sent $msg to Rank $target")

        reply = MPI.recv(comm; source=target, tag=tag_send)
        println("Rank $rank Thread 2 received reply $reply from Rank $target")
    end
end

t1 = Threads.@spawn server()
t2 = Threads.@spawn consumer()

fetch(t1)
fetch(t2)

MPI.Barrier(comm)
MPI.Finalize()