import common as C

if __name__ == "__main__":
    a = C.arguments(None)
    sweeps = C.user_sweeps(a.data, "miss")
    C.sweep_figure(sweeps, "miss rate (%)", C.SYSTEMS, a.out, "fig6_miss_rate", 5)
