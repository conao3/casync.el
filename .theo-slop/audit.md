# Stage 1 audit of casync.el

Six findings await independent verification. No source or tests changed.
Ten fresh interpreted and ten byte-compiled runs passed 206 Cort and
10 ERT cases each. Median wall times were 5.040 and 3.555 seconds.
No flakes appeared in 4,320 executions. The separate make check passed
with Keg and elsmith 0.2.0. See baseline.json for dependency revisions
and individual timings. The API snapshot includes 68 callable names,
two options, two errors, the group and the provided feature.

## Reproduced failures

These probes ran independently with lexical binding after loading
either casync.el or casync.elc in batch Emacs 30.1.

**A1. Pipeline side effects after close.** The second output check
precedes a potentially parked take. Closing the destination during
that wait leaves a consumer on the source. The existing early-close
case at test/casync-tests.el lines 1316-1329 uses prefilled input
and only checks that something remains. Rechecking after the take
could prevent the callback but would still consume the value.

```elisp
(let ((from (casync-chan)) (to (casync-chan)) seen)
  (casync-pipeline-async 1 to
    (lambda (x rc) (push x seen) (casync-close! rc)) from)
  (casync--run-pending)
  (casync-close! to)
  (list (casync-offer! from 42) (progn (casync--run-pending) seen)))
;; (t (42))
```

**A2. Pipe loses the first value.** Even when TO is closed before
construction, the loop takes a value before discovering the failed put.
The offer reports success to the sender.

```elisp
(let ((from (casync-chan)) (to (casync-chan)))
  (casync-close! to)
  (casync-pipe from to)
  (casync--run-pending)
  (list (casync-offer! from 42)
        (progn (casync--run-pending) (casync-poll! to))))
;; (t nil)
```

**A3. Transfer failure leaves an open channel.** Nil is forbidden
as data. The error bypasses the normal close at the end of the loop.
The producer terminates, leaving readers without an end signal.

```elisp
(let* (errors (casync-error-handler (lambda (e) (push e errors)))
       (ch (casync-to-chan! '(1 nil 2) 3)))
  (casync--run-pending)
  (list errors (casync-poll! ch) (casync--channel-closed ch)
        (casync-offer! ch 3)))
;; (((error "Cannot put nil on a channel")) 1 nil t)
```

## State and test review

**A4. Unread fields.** A repository search for the generated
accessors casync--mult-ch, casync--mix-out, casync--pub-ch and
casync--pub-topic-fn found no uses. The constructors retain those
references on the controllers even after their loops finish.
This is a static observation. No memory savings are claimed.

**A5. Random false failures.** The test random-checks-all requires
coverage of every winner. Inclusion-exclusion gives a miss probability
of 3(2/3)^30 - 3(1/3)^30 under uniform independent selection.
This is a theoretical risk separate from the observed baseline.

**A6. Stream sleeps.** For filter-and-sentinel-stream only, a temporary
make-process wrapper replaced the shell command with a single printf
of the same three lines. All 60 calls to the original test thunk returned
the expected string. The assertion concatenates arbitrary chunks and
does not require three filter calls. No signal or cancellation victims
were changed or flagged. The separate sentinel test exercises waiting
on a live process, and scheduler polling advances the event loop.

No clear duplicate or vacuous test warranted removal. For example,
the 1,500 iterations at lines 550-555 exceed the pending queue limit
and can expose leaked alternatives even though the final value is
constant. Blocking and parking alt tests cover distinct dispatch paths.
The performance experiment and CI estimate are separate from these
six findings.
