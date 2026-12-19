import common as C

if __name__ == "__main__":
    a = C.arguments(None)
    sweeps = C.user_sweeps(a.data, "p99")
    C.sweep_figure(sweeps, "p99 latency (ms)", C.SYSTEMS, a.out, "fig5_p99_latency", 5)
