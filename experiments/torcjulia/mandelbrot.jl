# parallel mandelbrot set generation
# splits the image into row blocks processed concurrently using torcjulia

include(joinpath(@__DIR__, "..", "..", "src", "torcjulia.jl"))
import .torcjulia

using Colors, ColorSchemes, Images, FileIO
using LinearAlgebra

const WIDTH = 1400
const HEIGHT = 1000
const MAX_ITER = 10000
const NUM_TASKS = 150
const ROWS_PER_TASK = div(HEIGHT, NUM_TASKS)

function block_mandelbrot(y_start::Int, y_end::Int, width::Int, height::Int, max_iter::Int = 5000)::Array{Float64, 2}
    block = zeros(Float64, y_end - y_start, width)
    xs = range(-2.0, stop = 1.0, length = width)
    ys = range(-1.0, stop = 1.0, length = height)[y_start+1:y_end]

    @views for (i, yi) in enumerate(ys)
        for (j, xj) in enumerate(xs)
            z = 0.0 + 0.0im
            c = xj + yi*im
            count = 0
            while abs(z) <= 2.0 && count < max_iter
                z = z*z + c
                count += 1
            end
   
            block[i,j] = count < max_iter ? count + 1 - log(log(abs(z)))/log(2) : count
        end
    end

    block
end

function _gradient(img::Array{Float64, 2})
    h, w = size(img)
    gx = zeros(Float64, h, w)
    gy = zeros(Float64, h, w)

    @views for i in 1:h
        gx[i,2:w-1] .= (img[i,3:w] .- img[i,1:w-2]) ./ 2
        gx[i,1] = img[i,2] - img[i,1]
        gx[i,w] = img[i,w] - img[i,w-1]
    end

    @views for j in 1:w
        gy[2:h-1,j] .= (img[3:h,j] .- img[1:h-2,j]) ./ 2
        gy[1,j] = img[2,j] - img[1,j]
        gy[h,j] = img[h,j] - img[h-1,j]
    end

    return gx, gy
end

function _shading(norm_data::Array{Float64,2})
    gx, gy = _gradient(norm_data)
    intensity = sqrt.(gx.^2 .+ gy.^2)
    clamp.(norm_data .- 0.5*intensity, 0, 1)
end

function main()
    
    tasks = []

    t0 = time_ns() * 1e-9

    for i in 0:NUM_TASKS-1
        y_start = i * ROWS_PER_TASK
        y_end = (i+1) * ROWS_PER_TASK
        y_end = (i == NUM_TASKS-1) ? HEIGHT : y_end
        push!(tasks, torcjulia.submit(block_mandelbrot, y_start, y_end, WIDTH, HEIGHT, MAX_ITER))
    end

    torcjulia.torc_wait()

    t1 = time_ns() * 1e-9

    blocks = [torcjulia.result(t) for t in tasks]
    image_data = vcat(blocks...)

    norm_data = image_data ./ MAX_ITER
    shaded_data = _shading(norm_data)

    cmap = ColorSchemes.magma
    colored_img = colorview(RGB, map(x -> get(cmap, x), shaded_data))

    save("mandelbrot_julia.png", colored_img)

    println("img saved -> 'mandelbrot_julia.png'")
    println("total time: $(round(t1 - t0, digits = 5)) secs")
end

torcjulia.start(main)