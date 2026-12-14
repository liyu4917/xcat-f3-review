"""Compare local static/ files against remote hash list."""
import hashlib
import os
import sys

ROOT = os.path.dirname(os.path.abspath(__file__))


def local_hashes():
    out = {}
    base = os.path.join(ROOT, "app", "static")
    for fn in os.listdir(base):
        p = os.path.join(base, fn)
        if os.path.isfile(p):
            out["app/static/" + fn] = hashlib.sha256(open(p, "rb").read()).hexdigest()
    return out


def load_remote(path):
    out = {}
    for line in open(path, encoding="utf-8", errors="replace"):
        parts = line.strip().split(None, 1)
        if len(parts) == 2:
            rel = parts[1].strip().lstrip("/")
            if rel.startswith("opt/xcat-new/"):
                rel = rel[len("opt/xcat-new/"):]
            out[rel] = parts[0]
    return out


def main():
    R = load_remote(sys.argv[1])
    L = local_hashes()
    diff = [f for f, h in L.items() if R.get(f) != h]
    print("LOCAL_STATIC=", len(L), "REMOTE_STATIC=", len([f for f in R if f.startswith("app/static/")]))
    for f in sorted(diff):
        print(("NEW " if f not in R else "DIFF"), f)


if __name__ == "__main__":
    main()
