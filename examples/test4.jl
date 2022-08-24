#function f1(args)
#function f1((x, y))
function f1(x, y)
    # x = args[1]
    # y = args[2]
    println(x, '+', y)
    z = x+y
    return z
    # println(a[1])
end


function f2(f, args...; o1=nothing, o2=true)
    println(f, " ", o1, " ", o2)
    println(args)
    # z = f(args)
    z = f(args...)
    return z
end


function main()
    p = Dict()
    p["aaa"] = 33

    println("Hello World")
    z1 = f2(f1, 1, 2, o1=p, o2=false)
    # z1 = f2(f1, o1=66, 1, 2, o2=99)
    println(z1)
end

main()
