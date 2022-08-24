struct TaskT 
    desc::Dict{Any}
end

function res(t::TaskT)
    println(t.desc["res"])
end


N = 10

t_all = [Dict() for i=1:N]

println(t_all)


for i=1:N
    t_all[i]["res"] = i
end

println(t_all)


r = Vector{Any}()
for t in t_all
    println(t["res"])
    push!(r, t["res"])
end


println(r[1])


dd = t_all[1]
println(dd)

to = TaskT(dd)
println(to)
res(to)

dd["res"] = 99
res(to)
