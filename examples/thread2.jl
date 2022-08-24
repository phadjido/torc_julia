using Base.Threads

function withsync()
    arr = zeros(Int, 10)
    @sync begin
        for i in 1:10
           Threads.@spawn begin
               sleep(3 * rand())
               arr[i] = i
           end
        end
    end
    println("with @sync: $arr")
end


function task(arg)
    tid = threadid()
    println("tid= $(tid) arg= $(arg)")
    return arg
end


x = -1
y = -2

function hello()
    @sync begin
        Threads.@spawn begin
            sleep(3 * rand())
            global x = task(10)
        end
        Threads.@spawn begin
            sleep(3 * rand())
            global y = task(20)
        end
    end
    println(x+y)
end


function main()
    hello()
    withsync()
end

main()



