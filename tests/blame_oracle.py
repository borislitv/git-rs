"""Independent native answers for one fixture with a fixed Git binary and environment."""
import os
import re


def native_blame(cache, checkout, git, tip, path, *, config=(), options=()):
    tip = os.fsdecode(tip)
    if not re.fullmatch(r"[0-9a-f]{40}", tip):
        raise ValueError("a full immutable commit ID is required")
    argv = (*config, "--literal-pathspecs", "blame", "--root", "--line-porcelain",
            "--no-textconv", "--no-progress", *options, tip, "--", os.fsdecode(path))
    key = checkout, argv
    if key in cache:
        return cache[key]
    answer = git(*argv)
    # Keep small successful answers only. Large-body tests own their output lifetime.
    if len(cache) < 32 and len(answer) <= 256 * 1024:
        cache[key] = answer
    return answer
