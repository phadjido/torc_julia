include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

function workA(x)
  x^2
end

function workB(x)
  x^3
end

function combine(a, b)
  torcjulia.result(a) + torcjulia.result(b)
end

function main()
    x = 5

    futA = torcjulia.submit(workA, x)
    futB = torcjulia.submit(workB, x)

    futC = torcjulia.submit(combine, futA, futB)

    torcjulia.wait([futC])

    println("x^2  = ", torcjulia.result(futA))
    println("x^3  = ", torcjulia.result(futB))
    println("sum  = ", torcjulia.result(futC))
end

torcjulia.start(main)