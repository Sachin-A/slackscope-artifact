import common as C

if __name__ == "__main__":
    a = C.arguments(None)
    sweeps = C.user_sweeps(a.data, "miss", C.ladder_names())
    C.sweep_figure(sweeps, "miss rate (%)", C.LADDER, a.out, "fig7_ablation", 3, keys=["load", "burstiness"],
                   figsize=(3.45, 1.95), shape=(1, 2), legend_y=-0.24, legend_size=6.5)
