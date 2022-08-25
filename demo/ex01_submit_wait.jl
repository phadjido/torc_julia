#push!(LOAD_PATH, ".." * pwd())
#import torc

include("../torc/src/torc.jl")

function work(x)
    return x*x
end


function app_main()
    data = 0:9

    tasks = []
    for d in data
        push!(tasks, torc.submit(work, d))
    end
    torc.wait()

    for t in tasks
        println(torc.result(t))
    end

end


function main()
    torc.start(app_main)
end


main()
