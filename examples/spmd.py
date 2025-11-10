import torcpy as torc

def work():
    node = torc.node_id()
    A = [(node*10 + i) for i in range(1, 4)]
    print(f"Node {node} -> result = {sum(A)}")

def main():
    torc.spmd(work)

if __name__ == "__main__":
    torc.start(main)