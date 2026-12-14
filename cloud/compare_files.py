"""Compare local app/*.py hashes against a remote hash list file."""
import hashlib
import os
import sys

ROOT = os.path.dirname(os.path.abspath(__file__))


def local_hashes():
    out = {}
    for root, dirs, files in os.walk(os.path.join(ROOT, "app")):
        dirs[:] = [d for d in dirs if d != "__pycache__"]
        for fn in files:
            if fn.endswith(".py"):
                p = os.path.join(root, fn)
                rel = os.path.relpath(p, ROOT).replace("\\", "/")
                out[rel] = hashlib.sha256(open(p, "rb").read()).hexdigest()
    return out


def load_remote(path):
    out = {}
    if not os.path.exists(path):
        return out
    for line in open(path, encoding="utf-8", errors="replace"):
        parts = line.strip().split(None, 1)
        if len(parts) == 2:
            rel = parts[1].strip().lstrip("/")
            # remote lines look like: <hash>  app/services/xxx.py
            if rel.startswith("opt/xcat-new/"):
                rel = rel[len("opt/xcat-new/"):]
            out[rel] = parts[0]
    return out


def main():
    remote_path = sys.argv[1] if len(sys.argv) > 1 else "remote_hashes.txt"
    L = local_hashes()
    R = load_remote(remote_path)
    diff = [f for f, h in L.items() if R.get(f) != h]
    print("LOCAL_FILES=", len(L), "REMOTE_FILES=", len(R))
    print("NEW_OR_DIFF=", len(diff))
    for f in sorted(diff):
        print(("NEW " if f not in R else "DIFF"), f)
    # Remote files not present locally (should be none / stale)
    stale = [f for f in R if f not in L]
    print("REMOTE_ONLY=", len(stale))
    for f in sorted(stale)[:20]:
        print("STALE", f)


if __name__ == "__main__":
    main()
