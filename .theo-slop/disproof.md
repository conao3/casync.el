# Independent disproof for casync.el

Reviewed Stage 1 at `238ca19c03501860e0eb387b8e98118ae6232f6e`.

**4 survived, 1 disproved, 1 vetoed** across the six audit findings.
Keep A1, A2, A3 and A5. The separate queue experiment also passed.
No workflow or Actions lock update is needed.

Emacs 30.1 with the four baseline dependency revisions. Ran the pinned suite and isolated controller and queue variants both interpreted and byte-compiled. Each run passed 206 Cort and 10 ERT tests. The pinned tree differs from the audited source base only under .theo-slop/. No change to any of the 74 API snapshot entries.

Keep all intentional child lifetimes, including test/casync-tests.el:776, 831, 1926 and 2029. The live sentinel, cancelled worker, killed process and paired blocking workers require their original timing.

## Audit findings

### A1 (survived) Pipeline consumes after closure

`casync.el:2046-2070, test/casync-tests.el:1316-1329`

With N=1 and no competing reader, closing TO before startup made an unbuffered offer fail. Closing after the producer parked let 17 through and ran AF once. A second offer failed. The last guard precedes the suspending take. The prefilled test only checks for leftovers.

Withdraw the pending take when TO closes. A guard after the take alone still loses input. Preserve in-flight cleanup, ordering and both pipeline wrappers.

### A2 (survived) Pipe loses the first item

`casync.el:1304-1316, test/casync-tests.el:1257-1265`

Even with TO closed before construction, FROM accepted 17 and rejected 18 after draining the scheduler. Closing after parking gave the same result. The first take precedes any destination check. The documented stop condition already holds before any transfer can begin.

Check preclosed and parked cases with a lone sender. Preserve the TO return value and optional close behavior.

### A3 (survived) Transfer errors strand readers

`casync.el:1280-1302, test/casync-tests.el:1250-1256 and 1607`

A vector [7 nil 8] into a two-slot channel signaled the nil-put error through the handler. The completion channel closed, but the destination yielded 7 and still accepted 9 with either close setting. Invalid input explains the error. It does not justify leaving the owned output open. casync-to-chan! always requests closure.

Protect cleanup on abnormal exit. Keep the valid prefix, error reporting and caller ownership with explicit nil.

### A4 (vetoed) Private slots affect public equality

`casync.el:102-122, 1408-1421, 1526, 1593, 1689`

The four accessors have no tracked readers. Loops capture arguments and printers use other slots. Removing just these fields and matching private constructor arguments passed all 216 cases per mode, yet changed structural equality. Two untapped mults over channels of capacities 1 and 2 compared unequal before removal and equal afterward. casync-unique emitted two values before and one afterward.

Keep the layouts. The API inventory omits private accessors, but public controllers can travel as values. Removal also changes strong references after loops finish.

### A5 (survived) A legal shuffle fails the test

`casync.el:926-933 and 993, test/casync-tests.el:537-548`

Each ident channel is already ready. Returning zero for each bounded random call gives a legal identity permutation on every draw. The original thunk returned nil in both modes. Under independent uniform draws the chance of missing a winner is 3*(2/3)^30 - 3*(1/3)^30, about 0.0000156453. Clean baseline runs cannot exclude this.

Drive bounded random choices through all six permutations and check each winner. Retain the real shuffle and separate priority and cancellation coverage.

### A6 (disproved) No deterministic stream speedup

`test/casync-tests.el:1651-1668 and 1807-1827, casync.el:424-438`

The assertion concatenates chunks. Both commands passed 40 trials per mode in repeated ABBA order. Total seconds for original versus single printf were 1.347 versus 1.666 interpreted and 1.335 versus 1.785 compiled. Eliminating 20 ms of requested shell delay did not reliably reduce elapsed time. The pump can wait up to 50 ms.

Retain the stream exercise. Explicit filter calls elsewhere cover fixed boundaries. No timeout or cancellation victim is a speed target.

## Separate experiments

### 10wh (survived) Defer take-list pruning until capacity

At casync.el:592-599, guard only pruning and the limit check. Keep append unconditional for blockable takes. Repeated the byte-compiled benchmark with 12 alternating AB/BA pairs after warmup. Four channels per arm each accepted 1024 takes, rejected the next and delivered 1024 FIFO callbacks. Geometric mean speedup was 10.96x, minimum 10.46x and paired log 95% lower endpoint 10.81x. Both full suites passed on the isolated variant.

Limit the claim to saturation. At depth one, 20000 take/offer/drain cycles took 0.069 versus 0.062 seconds. Commit cleanup and timeout unwind explicitly unregister alternatives (469-473, 935-949, 994-1022, 1089-1091). Both arms left zero queued takes after 1500 losing alternatives and 100 zero-timeout reads. Preserve eager unregistering. Any stale handler outside these paths could persist until a poll, close or capacity check.

### ci-wins (disproved) No verified net Actions cache win

The six matrix jobs in .github/workflows/ci.yml already share installed packages between lint and test within each job. A warm local keg build omits archive restore, save, misses and snapshot invalidation. The 73.09 second estimate assumes six hits across overlapping jobs. It cannot establish elapsed workflow savings.

Keep all versions, both test modes and the Nix checks. No workflow or lock change.

## Reproduce the controller veto

Run with lexical binding in a fresh scheduler on each build.
The only variant changes are the four slots and corresponding private
constructor parameters and arguments.

```elisp
(let* ((a (casync-mult (casync-chan 1)))
       (b (casync-mult (casync-chan 2)))
       (src (casync-to-chan! (list a b))))
  (list (equal a b)
        (length (casync-<!! (casync-into nil (casync-unique src))))))
;; Original (nil 2), variant (t 1).
```
