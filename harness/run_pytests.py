import importlib.util, inspect, os, sys, traceback, unittest, tempfile, pathlib
if len(sys.argv) != 3 or sys.argv[1] in ("-h", "--help"):
    sys.exit("usage: run_pytests.py REPO_ROOT TEST_FILE")
root, path = os.path.abspath(sys.argv[1]), os.path.abspath(sys.argv[2])
system = os.path.abspath(os.environ.get("SLACKSCOPE_SYSTEM") or os.path.join(root, "slackscope"))
sys.path[:0] = [root, os.path.dirname(path)] + ([system] if os.path.isdir(system) else [])
os.chdir(root)
spec = importlib.util.spec_from_file_location(pathlib.Path(path).stem, path)
mod = importlib.util.module_from_spec(spec)
try:
    spec.loader.exec_module(mod)
except SystemExit as e:
    if str(e).startswith("fetch failed: "):
        print(f"passed 0 failed 0 skipped 1 ({e})"); sys.exit(0)
    raise
except ModuleNotFoundError as e:
    if not os.path.isdir(system) and (e.name or "").split(".")[0] in ("exps", "src"):
        print(f"passed 0 failed 0 skipped 1 (no module {e.name})"); sys.exit(0)
    traceback.print_exc(); print("passed 0 failed 1 skipped 0 (import error)"); sys.exit(1)
except Exception:
    traceback.print_exc(); print("passed 0 failed 1 skipped 0 (import error)"); sys.exit(1)
passed = failed = skipped = 0
for name, fn in sorted(vars(mod).items()):
    if name.startswith("test_") and inspect.isfunction(fn) and fn.__module__ == mod.__name__:
        params = inspect.signature(fn).parameters
        kwargs = {}
        if set(params) - {"tmp_path"}:
            skipped += 1; print(f"SKIP {name}: needs fixtures {list(params)}"); continue
        if "tmp_path" in params:
            kwargs["tmp_path"] = pathlib.Path(tempfile.mkdtemp(dir=os.environ.get("TEST_TMP")))
        try:
            fn(**kwargs); passed += 1
        except Exception:
            failed += 1; print(f"FAIL {name}"); traceback.print_exc()
suite = unittest.defaultTestLoader.loadTestsFromModule(mod)
if suite.countTestCases():
    r = unittest.TextTestRunner(stream=open(os.devnull, "w"), verbosity=0).run(suite)
    for t, tb in r.failures + r.errors:
        print(f"FAIL {t}\n{tb}")
    failed += len(r.failures) + len(r.errors); skipped += len(r.skipped)
    passed += r.testsRun - len(r.failures) - len(r.errors) - len(r.skipped)
print(f"passed {passed} failed {failed} skipped {skipped}")
sys.exit(1 if failed else 0)
