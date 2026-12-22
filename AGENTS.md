# AGENTS.md

## Verification Commands

Run all checks with Keg from the repository root:

- `make lint`: Run `package-lint`, `byte-compile` (warnings fail the build), and `checkdoc` on `casync.el`.
- `make test`: Build `casync.elc` and execute the `cort` test suite against both `./casync.el` (interpreted) and `./casync.elc` (byte-compiled).
- `make check`: Run `make lint` followed by `make test`.
- `make clean`: Remove `.keg/` and byte-compiled artifacts.

Always pass `make check` before committing.

## Architecture and Implementation Rules

- **Lexical binding**: Every Emacs Lisp file and any caller of `casync-go`, `casync-go-loop`, or `casync-thread` must enable `lexical-binding: t`.
- **Minimum Emacs version**: Maintain compatibility with Emacs `27.1` (`Package-Requires: ((emacs "27.1") (iter2 "2.3") (async "1.9.9"))`). Avoid functions introduced in Emacs 28+ without a compatibility helper.
- **Object representation**: Buffers, handlers, channels, `reduced` wrappers, and `mult`/`mix`/`pub` controllers use tagged plists `(TAG :key val ...)` accessed through `casync--get` and mutated with `casync--set`.
- **Compile-time availability**: Keep macros and helpers required during `iter2` or `casync-alt!` macroexpansion inside `(eval-and-compile ...)`, otherwise `.elc` builds and byte-compiled callers will fail.
- **Error isolation**: Route asynchronous user-callback errors through `casync--handle-error` (which wraps `casync-error-handler`) and ensure combinators close their output channels in `unwind-protect` on abnormal exit.

## Testing Conventions

- Tests live in `casync-tests.el` at the repository root and use `cort`.
- Prefer `casync-deftest-thunk`, which wraps each test body in `casync-test-fresh` so scheduler queues, timers, timeout entries, and `casync-error-handler` cannot leak across tests.
- Clean up external subprocesses (`make-process`) and custom channels in `unwind-protect`.

## Documentation Hygiene

- Keep all public `casync-*` (single-hyphen) functions, macros, and `defcustom` options documented in `README.org`.
- Verify `README.org` code snippets in batch Emacs so documented results match actual evaluation.
- Write all code comments, docstrings, and repository documentation in clear technical English.
