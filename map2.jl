function f(a, x)
    println("a=", a, ", x=", x)
    return (a+x)*a
end

function callfun(qid, fun, args...)
    println("callfun:", qid, " ", fun, " ", args)
    r = fun(args...)
    return r
end

function torc_map(f, args...)
    # println(args)
    # num_args = length(args)
    l = length(args[1])
    # println(l)
    # for i in 1:l
    #    println("i=", i)
    #end

    qid = [-1 for _ in 1:l]
    fx = [f for _ in 1:l]

    println("args=", args)
    println("qid=", qid)
    println("fx=", fx)    

    # new_args = args[1], args[2]
    # println(new_args)
    #if num_args == 1
    #    map(callfun, qid, fx, args[1])
    #elseif num_args == 2
    #    map(callfun, qid, fx, args[1], args[2])
    #else
    #    println("not supported")
    #    exit(1)
    #end
    # map(callfun, qid, fx, new_args...)
    r = map(callfun, qid, fx, args...)
    print(r)
end

function main()
    y = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
    println(y)

    a = [1 for i in 1:10]

    r = torc_map(f, y, a)
    println(r)

end



main()


