function fib(n)
    if n <= 1
        return n
    else
        return fib(n-1) + fib(n-2)
    end
end



function drv(n)
    res = fib(n)
    println(n, " ", res)
end


function main()
   for i = 1:20
       drv(i)
   end
end


main()
