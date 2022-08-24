using Base.Threads


function f1(a)
    a+1
end

function f2(a)
    a+10
end

function task(fn, arg)
    sleep(3 * rand())
    tid = threadid()
    println("tid= $(tid) arg= $(arg)")
    res = fn(arg)
    return res, res+1
end


x0 = -1
x1 = -1
y0 = -2
y1 = -2


function hello()
    g = f2
    @sync begin
        Threads.@spawn begin
            global x0, x1 = task(g, 10)
        end
        Threads.@spawn begin
            global y0, y1 = task(g, 20)
        end
    end
    println(x0,"\n", x1, "\n", y0, "\n", y1, "\n")
end


function main()
    hello()
end

main()



