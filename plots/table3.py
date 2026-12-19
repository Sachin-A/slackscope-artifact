import common as C


def d3(x):
    s = f"{float(x):.3f}"
    return s[1:] if s.startswith("0") else s


def main():
    a = C.table_arguments(None, "table3.tex")
    s = C.classifier_eval(a.eval)
    lines = [
        "\\begin{table}[t]\\centering\\small",
        "\\begin{tabular}{rrrrrr}\\toprule",
        "Depth & N & Child (ceiling) & Order & Template Top-1 (ceiling) & Slack within 10\\% of budget \\\\ \\midrule",
    ]
    for r in s["by_depth"]:
        lines.append(f"{r['depth']} & {r['spans']:,} & {d3(r['child_set'])} ({d3(r['child_set_ceiling'])}) & "
                     f"{d3(r['sibling_order_given_true_children'])} & {d3(r['template_top1'])} ({d3(r['template_top1_ceiling'])}) & "
                     f"{d3(r['slack_within_10pct_budget'])} \\\\")
    lines += [
        "\\bottomrule\\end{tabular}",
        "\\caption{Accuracy by call depth on held-out Alibaba traces.}",
        "\\label{tab:classifier-depth}",
        "\\end{table}",
    ]
    C.write_table(lines, a.out)


if __name__ == "__main__":
    main()
