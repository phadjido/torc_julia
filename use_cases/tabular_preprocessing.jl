# include("../torc/src/torc.jl")
# import .torcjulia

OFFSETS_FILEPATH = "/home/sofos/torc_julia/120M_offsets_600bl.dat"
NROWS = 17978709

function fetch_offsets(filename::String)::Vector{UInt64}
    filename = endswith(filename, ".dat") ? filename : filename * ".dat"
    
    if !isfile(filename)
        error("File $filename does not exist!")
    end
    
    offsets = UInt64[]
    
    open(filename, "r") do io
        while !eof(io)
            push!(offsets, read(io, UInt64))
        end
    end
    
    offsets
end

function partial_fit(dataset, offset)



function main()
    offsets = fetch_offsets(OFFSETS_FILEPATH)
    num_tasks = length(offsets)



end

main()









