using Distributed

@everywhere include_string(Main, $(read("count_heads.jl", String)), "count_heads.jl")

a = @spawnat :any count_heads(100000000)

b = @spawnat :any count_heads(100000000)

x = fetch(a)+fetch(b)

println(x)


