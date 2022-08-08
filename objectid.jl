# Julia program to illustrate
# the use of Dictionary

x = Dict("a" =>5, "b" => 33)

println(x)


# id = objectid(x)

ptr = pointer_from_objref(x)

println(ptr)


y = unsafe_pointer_to_objref(ptr)

println(y)
