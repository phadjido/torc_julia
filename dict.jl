# Julia program to illustrate
# the use of Dictionary

# Creating an Empty dictionary
Dict1 = Dict()
println("Empty Dictionary = ", Dict1)

# Creating an Untyped Dictionary
Dict2 = Dict("a" => 1, "b" => 2, "c" => 3)
println("\nUntyped Dictionary = ", Dict2)

# Creating a Typed Dictionary
Dict3 = Dict{String, Integer}("a" => 10, "c" => 20)
println("\nTyped Dictionary = ", Dict3)
