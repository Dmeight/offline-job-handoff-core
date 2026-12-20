# Independent run (10 minutes)

1. Clone this public repository or download its source archive. If a separate signed digest is supplied, verify it. Use a fresh directory and ordinary user account. No repository credentials are needed.
2. From its source directory, with CPython 3.11 or 3.12, run `python -B -m unittest discover -v` and `python -B demo_recovery.py`. Windows users may use `py -3`.
3. Repeat the demo once. It uses a fresh database each time; both runs should show one completion and no extra claim. Note whether the second run or the instructions behaved unexpectedly.
4. Return only OS/version, Python version, test counts, observed terminal lines and the first unexpected step. Give timings if you recorded them; omit identities, machine names and local paths. If the toolkit fits an actual use case, describe it in your own words; no testimonial is required.

This protocol tests a clean candidate, local recovery and replay. It says nothing about live mailboxes, host reboot, physical power loss, performance under real workloads or production readiness.
