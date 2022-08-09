function delay()
    s = 0
    for i = 1:5000
       for j = 1:5000
         s += sin(i)*cos(j)
       end
    end
    return s
end



function main()
    t0 = time_ns()*1e-9
    delay()
    t1 = time_ns()*1e-9
    println(t1-t0)
end



main()
