#push!(LOAD_PATH, ".." * pwd())
#import torc

include("../torc/src/torc.jl")

println("Hello world")

torc.hello()
