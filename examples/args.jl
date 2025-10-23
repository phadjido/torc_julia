# Test handling of positional and keyword arguments,
# with or without values, in a uniform way.
# The same logic will be applied in submit() and work() of torc

function exec(f, args...; kwargs...)
    println("exec: calling f with positional args ", args, " and keyword args ", kwargs)
    return f(args...; kwargs...)
end

function submit(f, args...; qid = -1, callback = nothing, counted = true, kwargs...)
    println("submit called: qid = $qid, counted = $counted")

    result = exec(f, args...; kwargs...)

    if callback !== nothing
        callback(result)
    end

    return result
end

f1(a, b; scale = 1) = ((a + b) * scale); f2() = 1
f3(a, b, c) = (a + b + c); f4(; l = 2, theta = 0.003) = (l * theta)

res1 = submit(f1, 2, 3; scale = 10, qid = 5, callback = (x) -> println("2 * func call res -> $(2*x)")); println("res 1: $res1")  

res2 = submit(f2, counted = false); println("res 2: $res2")  

res3 = submit(f3, 34, 4, 7, qid = 43); println("res 3: $res3")   

_ = submit(f4; l = 3, theta = 0.02, callback = (x) -> println("res 4 completed | res: $x"))