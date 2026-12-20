# Contributing

Run `python -B -m unittest discover -v` and `python -B demo_recovery.py` before submitting. Use synthetic fixtures; do not include private media, logs, paths, databases or credentials. Prefer focused changes and specify which evidence is a real process test, simulation, or hardware run. For state changes, cover one success, one interruption and one replay. Document changed failure semantics.

A new transport or job handler must be opt-in, constrained, and separate from queue persistence. No public CI workload may require a personal token. Report security issues privately as described in SECURITY.md. Contributions to this repository use the Apache-2.0 license. Submit only code that you have the right to contribute.
