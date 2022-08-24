function f(a, x)
    println(a, " ", x)
    return x+10
end

function main()
    y = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
    println(y)

    a = [1 for i in 1:10]

    println(a)
    r = map(f, a, y)
    println(r)

end



main()


