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


function f2(f, args...)
    println(f)
    println(args)
    # z = f(args)
    z = f(args...)
    return z
end


function main()
    println("Hello World")
    z1 = f2(f1, 1, 2)
    println(z1)
end

main()
