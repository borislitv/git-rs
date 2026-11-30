# What to verify on a release candidate

| Question | Where to check |
| --- | --- |
| Does the release run without Git or a native fallback? | [Image inventory and runtime checks](runtime-contracts.md); Git is the external client and byte oracle. |
| Can a failed or retried push change only part of a repository? | [Publication, crashes and retries](../OPERATIONS.md#publication-crashes-and-retries); inspect ref, catalog and operation readback. |
| Is a cached blame response complete and authorized? | [Blame contract](blame.md); check full native bytes, source holds and ACL revocation on hits. |
| Are dependency changes isolated and reproducible? | [Owned forks, pins and source audit](dependency-sources.md). |
| Does the measured deployment meet its performance and recovery requirements? | [Benchmark methodology](benchmarking.md) and [operational limits](../README.md#current-limits). Local restart is not a coordinated PostgreSQL and object-store restore. |

Use results from the revision, binary, images and resource profile under review.
The [earlier review record][history] describes a different implementation.

[history]: https://github.com/borislitv/git-rs/blob/ec0853e9411cef838b91454083fdd4d318aece3e/docs/review.md
