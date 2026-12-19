import common as C


def f3(x):
    return f"{float(x):.3f}"


def main():
    a = C.table_arguments(None, "table2.tex")
    s = C.classifier_eval(a.eval)
    acc, err = s["accuracy"], s["slack_error_ms"]
    rows = [
        ("Child set (exact)", f3(acc["child_set"]), f3(acc["child_set_ceiling"])),
        ("Sibling order, given true children", f3(acc["sibling_order_given_true_children"]), "--"),
        ("Sibling order, predicted children", f3(acc["sibling_order_predicted_children"]), "--"),
        ("Child set and sibling order", f3(acc["child_set_and_sibling_order"]), f3(acc["child_set_and_sibling_order_ceiling"])),
        ("Template top-1", f3(acc["template_top1"]), f3(acc["template_top1_ceiling"])),
        ("True template in candidate set", f3(acc["true_template_in_candidate_set"]), "--"),
        ("Child + order + template", f3(acc["child_set_order_and_template"]), "--"),
    ]
    lines = [
        "\\begin{table}[t]\\centering\\small",
        "\\begin{tabular}{lrr}\\toprule",
        "Metric & SlackScope & Ceiling \\\\ \\midrule",
    ]
    lines += [f"{m} & {v} & {c} \\\\" for m, v, c in rows]
    lines += [
        "\\midrule",
        f"Slack error p50 / p95 / p99 (ms) & \\multicolumn{{2}}{{c}}{{{err['p50']:.0f} / {err['p95']:.1f} / {err['p99']:.1f}}} \\\\",
        f"Spans within 10\\% slack error & \\multicolumn{{2}}{{c}}{{{f3(s['slack_within_10pct_budget'])}}} \\\\",
        "\\bottomrule\\end{tabular}",
        f"\\caption{{Runtime template inference on {s['spans']:,} held-out Alibaba spans. The ceiling is the best accuracy"
        " attainable from the same features.}",
        "\\label{tab:classifier}",
        "\\end{table}",
    ]
    C.write_table(lines, a.out)


if __name__ == "__main__":
    main()
