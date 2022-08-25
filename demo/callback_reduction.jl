#push!(LOAD_PATH, ".." * pwd())
#import torc

include("../torc/src/torc.jl")


sum_v = 0

function cb(task)
    global sum_v
    arg = torc.result(task)
    sum_v = sum_v + arg
end

function work(x)
    y=x*x
    return y
end


function app_main()
    data = 0:9

    tasks = []
    for d in data
        t = torc.submit(work, d, callback=cb)
        push!(tasks, t)
    end

    torc.waitall()
    println("Sum=", sum_v)  # should be 285 = 0^2 + 1^2 + ... + 9^2
end


function main()
    torc.start(app_main)
end


main()
