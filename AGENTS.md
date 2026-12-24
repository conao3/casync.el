# AGENTS.md

## Verification Commands

Run all checks from the repository root. `nix develop` provides Emacs, Keg, `elsmith` and `jq`:

- `make lint`: Run `package-lint`, `byte-compile` (warnings fail the build), and `checkdoc` on `casync.el`.
- `make test`: Build `casync.elc` and execute the `cort` test suite against both `./casync.el` (interpreted) and `./casync.elc` (byte-compiled).
- `make version-check`: Report functions, macros, and variables newer than the `Package-Requires` Emacs version with `elsmith` and `jq`.
- `make check`: Run `make lint`, `make test`, and `make version-check`.
- `nix fmt`: Format `flake.nix` with `alejandra`.
- `nix build --no-link`: Build the package with Nix.
- `make clean`: Remove `.keg/` and byte-compiled artifacts.

Always pass `make check` before committing.

## Architecture and Implementation Rules

- **Lexical binding**: Every Emacs Lisp file and any caller of `casync-go`, `casync-go-loop`, or `casync-thread` must enable `lexical-binding: t`.
- **Minimum Emacs version**: Maintain compatibility with Emacs `27.1` (`Package-Requires: ((emacs "27.1") (iter2 "2.3") (async "1.9.9"))`). Avoid functions introduced in Emacs 28+ without a compatibility helper. Keep `27.2` in the CI matrix of `.github/workflows/ci.yml`.
- **Object representation**: Buffers, handlers, channels, `reduced` wrappers, and `mult`/`mix`/`pub` controllers are `cl-defstruct` types (`casync--channel`, `casync--buffer`, and so on) read through their accessors and mutated with `setf`. Give each type a `cl-print-object` method that prints a bounded summary, because parked handlers make channels circular, and format objects in messages with `cl-prin1-to-string` instead of `%S`.
- **Compile-time availability**: Keep macros and helpers required during `iter2` or `casync-alt!` macroexpansion inside `(eval-and-compile ...)`, otherwise `.elc` builds and byte-compiled callers will fail.
- **Flat resumption**: Resume go blocks on the scheduler by passing `nil` for `on-caller` to `casync-take!` and `casync-put!`, whose default is `t`.
- **External events**: Register event sources that are neither Emacs timers nor processes with `casync-external-begin`, and release them with `casync-external-end`.
- **Error isolation**: Route asynchronous user-callback errors through `casync--handle-error` (which wraps `casync-error-handler`) and ensure combinators close their output channels in `unwind-protect` on abnormal exit.

## Testing Conventions

- Tests live in `test/casync-tests.el` and use `cort`.
- Prefer `casync-deftest-thunk`, which wraps each test body in `casync-test-fresh` so scheduler queues, timers, timeout entries, and `casync-error-handler` cannot leak across tests.
- Clean up external subprocesses (`make-process`) and custom channels in `unwind-protect`.

## Documentation Hygiene

- Keep all public `casync-*` (single-hyphen) functions, macros, and `defcustom` options documented in `README.org`.
- Verify `README.org` code snippets in batch Emacs so documented results match actual evaluation.
- Write all code comments, docstrings, and repository documentation in clear technical English.
