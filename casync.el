;;; casync.el --- Elisp port of clojure.core.async  -*- lexical-binding: t; -*-

;; Copyright (C) 2024-2026  Naoya Yamashita

;; Author: Naoya Yamashita <conao3@gmail.com>
;; Version: 0.1.0
;; Keywords: convenience lisp processes
;; Package-Requires: ((emacs "27.1") (iter2 "2.3") (async "1.9.9"))
;; URL: https://github.com/conao3/casync.el

;; This program is free software: you can redistribute it and/or modify
;; it under the terms of the GNU General Public License as published by
;; the Free Software Foundation, either version 3 of the License, or
;; (at your option) any later version.

;; This program is distributed in the hope that it will be useful,
;; but WITHOUT ANY WARRANTY; without even the implied warranty of
;; MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
;; GNU General Public License for more details.

;; You should have received a copy of the GNU General Public License
;; along with this program.  If not, see <http://www.gnu.org/licenses/>.

;;; Commentary:

;; Elisp port of clojure.core.async providing channels, buffers,
;; `iter2'-backed `casync-go' blocks, `casync-alts!' and `casync-alt!'
;; selection, `casync-thread' subprocess workers, and channel
;; combinators (`casync-pipe', `casync-pipeline', `casync-mult',
;; `casync-mix', `casync-pub', and related operations).
;; `casync-process-chan', `casync-callback-chan', and
;; `casync-external-begin' connect Emacs processes and callbacks.
;;
;; Files using `casync-go', `casync-go-loop', or `casync-thread' must
;; enable `lexical-binding: t'.
;;
;; Minimal usage:
;;
;;   (require 'casync)
;;
;;   (let ((ch (casync-chan)))
;;     (casync-go
;;       (casync->! ch 42))
;;     (casync-<!! ch))
;;   ;; => 42


;;; Code:

(eval-and-compile
  (require 'cl-lib)
  (require 'generator)
  (require 'iter2))
(require 'async)
(require 'cl-print)
(require 'subr-x)

(defgroup casync nil
  "Elisp port of clojure.core.async."
  :group 'convenience
  :link '(url-link :tag "Github" "https://github.com/conao3/casync.el"))


;; Channels reach themselves through parked handlers, so every object has a
;; `cl-print-object' method that prints a bounded summary.

(cl-defstruct (casync--buffer
               (:constructor casync--buffer-create (kind &optional n))
               (:predicate casync-buffer-p)
               (:copier nil))
  "A channel buffer.
KIND is `fixed', `dropping', `sliding' or `promise'.  HEAD and TAIL
delimit the queued items, COUNT is their number and N the capacity.  A
promise buffer keeps its single item in the queue permanently."
  kind n head tail (count 0))

(cl-defstruct (casync--channel
               (:constructor casync--channel-create (buf))
               (:predicate casync-channel-p)
               (:copier nil))
  "A channel with buffer BUF and parked TAKES and PUTS.
TAKES holds handlers and PUTS holds (VALUE . HANDLER) entries.  CLOSED
is non-nil after closing, when ON-CLOSE has been called."
  buf takes puts closed on-close)

(cl-defstruct (casync--handler
               (:constructor casync--make-handler
                             (flag fn blockable &optional inline cleanup))
               (:copier nil))
  "A pending operation with commit cell FLAG and callback FN.
BLOCKABLE permits parking.  INLINE records a blocking result without
dispatch.  CLEANUP, when non-nil, removes losing alternatives at commit."
  flag fn blockable inline cleanup)

(cl-defstruct (casync--reduced
               (:constructor casync--reduced-create (value))
               (:predicate casync-reduced-p)
               (:copier nil))
  "An early reduction result wrapping VALUE."
  value)

(cl-defstruct (casync--mult
               (:constructor casync--mult-create (ch))
               (:copier nil))
  "A broadcaster of CH to TAPS, a list of (CHANNEL . CLOSE) entries."
  ch taps)

(cl-defstruct (casync--mix
               (:constructor casync--mix-create (out change))
               (:copier nil))
  "A fan-in controller for OUT.
INS is a list of (CHANNEL . ATTRIBUTES) entries.  A put on CHANGE wakes
the controller, and SOLO-MODE is `:mute' or `:pause'."
  out change ins (solo-mode :mute))

(cl-defstruct (casync--pub
               (:constructor casync--pub-create (ch topic-fn buf-fn mults))
               (:copier nil))
  "A topic router for CH.
MULTS maps the topics returned by TOPIC-FN to (CHANNEL . MULT) entries.
BUF-FN returns the buffer of a new topic channel."
  ch topic-fn buf-fn mults)

(cl-defstruct (casync--external
               (:constructor casync--external-create ())
               (:copier nil))
  "A registered external event source, pending while ACTIVE is non-nil."
  (active t))

(cl-defmethod cl-print-object ((buffer casync--buffer) stream)
  "Print a summary of BUFFER to STREAM."
  (princ (format "#<casync-buffer %s %d/%s>"
                 (casync--buffer-kind buffer)
                 (casync--buffer-count buffer)
                 (or (casync--buffer-n buffer) 1))
         stream))

(cl-defmethod cl-print-object ((ch casync--channel) stream)
  "Print a summary of CH to STREAM."
  (let ((buf (casync--channel-buf ch)))
    (princ (format "#<casync-channel %s %s takes:%d puts:%d>"
                   (if (casync--channel-closed ch) "closed" "open")
                   (if buf (cl-prin1-to-string buf) "unbuffered")
                   (length (casync--channel-takes ch))
                   (length (casync--channel-puts ch)))
           stream)))

(cl-defmethod cl-print-object ((handler casync--handler) stream)
  "Print a summary of HANDLER to STREAM."
  (princ (format "#<casync-handler %s>"
                 (if (car (casync--handler-flag handler)) "active" "committed"))
         stream))

(cl-defmethod cl-print-object ((m casync--mult) stream)
  "Print a summary of M to STREAM."
  (princ (format "#<casync-mult taps:%d>" (length (casync--mult-taps m)))
         stream))

(cl-defmethod cl-print-object ((m casync--mix) stream)
  "Print a summary of M to STREAM."
  (princ (format "#<casync-mix inputs:%d>" (length (casync--mix-ins m)))
         stream))

(cl-defmethod cl-print-object ((p casync--pub) stream)
  "Print a summary of P to STREAM."
  (princ (format "#<casync-pub topics:%d>"
                 (hash-table-count (casync--pub-mults p)))
         stream))


(defun casync--check-positive-integer (n)
  "Signal `wrong-type-argument' unless N is a positive integer."
  (unless (and (integerp n) (> n 0))
    (signal 'wrong-type-argument (list 'natnump n))))

(defun casync-buffer (n)
  "Return a fixed buffer with capacity N."
  (casync--check-positive-integer n)
  (casync--buffer-create 'fixed n))

(defun casync-dropping-buffer (n)
  "Return a dropping buffer of size N that drops new items when full."
  (casync--check-positive-integer n)
  (casync--buffer-create 'dropping n))

(defun casync-sliding-buffer (n)
  "Return a sliding buffer of size N that drops old items when full."
  (casync--check-positive-integer n)
  (casync--buffer-create 'sliding n))

(defun casync-promise-buffer ()
  "Return a promise buffer holding a single value permanently."
  (casync--buffer-create 'promise))

(defun casync--check-buffer (buffer)
  "Signal `wrong-type-argument' unless BUFFER satisfies `casync-buffer-p'."
  (unless (casync-buffer-p buffer)
    (signal 'wrong-type-argument (list 'casync-buffer-p buffer))))

(defun casync--buffer-enqueue (buffer item)
  "Append ITEM to queue BUFFER in constant time."
  (let ((cell (list item))
        (tail (casync--buffer-tail buffer)))
    (if tail
        (setcdr tail cell)
      (setf (casync--buffer-head buffer) cell))
    (setf (casync--buffer-tail buffer) cell)
    (cl-incf (casync--buffer-count buffer))))

(defun casync--buffer-dequeue (buffer)
  "Remove and return the oldest item from queue BUFFER in constant time."
  (let ((head (casync--buffer-head buffer)))
    (when (null head)
      (error "Buffer is empty"))
    (setf (casync--buffer-head buffer) (cdr head))
    (unless (cdr head)
      (setf (casync--buffer-tail buffer) nil))
    (cl-decf (casync--buffer-count buffer))
    (car head)))

(defun casync-unblocking-buffer-p (buffer)
  "Return non-nil when adding to BUFFER never blocks."
  (casync--check-buffer buffer)
  (not (eq (casync--buffer-kind buffer) 'fixed)))

(defun casync-buffer-count (buffer)
  "Return the number of items currently in BUFFER."
  (casync--check-buffer buffer)
  (casync--buffer-count buffer))

(defun casync-buffer-full-p (buffer)
  "Return non-nil when BUFFER cannot accept more items without blocking."
  (casync--check-buffer buffer)
  (and (eq (casync--buffer-kind buffer) 'fixed)
       (>= (casync--buffer-count buffer) (casync--buffer-n buffer))))

(defun casync-buffer-add! (buffer item)
  "Add ITEM to BUFFER and return BUFFER."
  (casync--check-buffer buffer)
  (pcase (casync--buffer-kind buffer)
    ('fixed
     (when (casync-buffer-full-p buffer)
       (error "Buffer is full"))
     (casync--buffer-enqueue buffer item))
    ('dropping
     (when (< (casync--buffer-count buffer) (casync--buffer-n buffer))
       (casync--buffer-enqueue buffer item)))
    ('sliding
     (casync--buffer-enqueue buffer item)
     (when (> (casync--buffer-count buffer) (casync--buffer-n buffer))
       (casync--buffer-dequeue buffer)))
    ('promise
     (when (= (casync--buffer-count buffer) 0)
       (casync--buffer-enqueue buffer item))))
  buffer)

(defun casync-buffer-remove! (buffer)
  "Remove and return the next item from BUFFER."
  (casync--check-buffer buffer)
  (if (eq (casync--buffer-kind buffer) 'promise)
      (car (casync--buffer-head buffer))
    (casync--buffer-dequeue buffer)))

(defun casync-buffer-close! (buffer)
  "Notify BUFFER that its channel is closing.  Return nil."
  (casync--check-buffer buffer)
  nil)


(defcustom casync-error-handler #'casync--default-error-handler
  "Function called with one argument when an unhandled error escapes.
The argument is the error object as produced by `condition-case'."
  :type 'function
  :group 'casync)

(defcustom casync-blocking-timeout nil
  "Default maximum number of seconds a blocking operation may wait.
Applies to `casync-<!!', `casync->!!', `casync-alts!!' and `casync-alt!!'
when they receive no timeout of their own.  When the limit expires, the
operation is withdrawn and `casync-timeout-error' is signaled.  When
nil, wait for as long as a timer, a process or a registered external
event source may still complete the operation."
  :type '(choice (const :tag "No limit" nil) (number :tag "Seconds"))
  :group 'casync)

(define-error 'casync-timeout-error "Blocking casync operation timed out")

(defvar casync--run-queue nil
  "FIFO list of pending thunks; the head is the next to run.")

(defvar casync--run-queue-tail nil
  "Last cons of `casync--run-queue' for constant-time enqueue.")

(defvar casync--draining nil
  "Non-nil while `casync--run-pending' is draining the run queue.")

(defvar casync--pumping nil
  "Non-nil while a blocking operation is driving the scheduler.")

(defconst casync--drain-budget 0.008
  "Target maximum seconds spent in one scheduler batch.")

(defvar casync--in-go nil
  "Non-nil while executing inside a go block body.")

(defvar casync--timer nil
  "Pending timer that will drain the run queue, or nil.")

(defvar casync--external-pending 0
  "Count of outstanding timer or process operations the pump must await.")

(defun casync--default-error-handler (err)
  "Report ERR with `display-warning'."
  (display-warning 'casync
                   (concat "Unhandled error: " (cl-prin1-to-string err))
                   :error))

(defun casync--handle-error (err)
  "Report ERR through `casync-error-handler', isolating handler errors."
  (condition-case handler-err
      (funcall casync-error-handler err)
    (error
     (ignore-errors
       (display-warning
        'casync
        (format "Error in `casync-error-handler' (%s) while handling %s"
                (cl-prin1-to-string handler-err) (cl-prin1-to-string err))
        :error)))))

(defun casync--enqueue (thunk)
  "Append THUNK to the run queue."
  (let ((cell (list thunk)))
    (if casync--run-queue-tail
        (setcdr casync--run-queue-tail cell)
      (setq casync--run-queue cell))
    (setq casync--run-queue-tail cell)))

(defun casync--dequeue ()
  "Remove and return the next thunk from the run queue, or nil."
  (when casync--run-queue
    (prog1 (car casync--run-queue)
      (setq casync--run-queue (cdr casync--run-queue))
      (unless casync--run-queue
        (setq casync--run-queue-tail nil)))))

(defun casync--ensure-timer (&optional delay)
  "Schedule a drain of the run queue after DELAY seconds, if needed."
  (when (and casync--timer (not (memq casync--timer timer-list)))
    (setq casync--timer nil))
  (when (and casync--run-queue
             (not (or casync--draining casync--pumping casync--timer)))
    (setq casync--timer (run-at-time (or delay 0) nil #'casync--drain-timer))))

(defun casync--drain-timer ()
  "Timer callback that drains the run queue."
  (setq casync--timer nil)
  (casync--run-pending))

(defun casync--dispatch (thunk)
  "Schedule THUNK to run on the scheduler."
  (casync--enqueue thunk)
  (casync--ensure-timer))

(defun casync--run-one (thunk)
  "Run THUNK, routing any error to `casync-error-handler'."
  (condition-case err
      (funcall thunk)
    (error (casync--handle-error err))))

(defun casync--run-pending (&optional donep)
  "Run pending thunks in order until the batch expires or DONEP succeeds."
  (when casync--timer
    (cancel-timer casync--timer)
    (setq casync--timer nil))
  (unwind-protect
      (let ((casync--draining t)
            (deadline (+ (float-time) casync--drain-budget))
            (continue t)
            (thunk nil))
        (while (and continue (not (and donep (funcall donep)))
                    (setq thunk (casync--dequeue)))
          (casync--run-one thunk)
          (setq continue (< (float-time) deadline))))
    ;; A positive delay gives Emacs a chance to dispatch commands and redisplay.
    (casync--ensure-timer 0.001)))

(defun casync--check-blocking ()
  "Reject a blocking call from a go block or a scheduler callback.
A timer, filter or sentinel that fires while a pump waits may block: it
drives the scheduler through a nested pump."
  (when (or casync--draining casync--in-go)
    (error "Blocking operation called inside casync")))

(defun casync--next-timer-delay ()
  "Return seconds until the soonest active timer in `timer-list', or nil."
  (let ((now (current-time))
        (best nil))
    (dolist (tm timer-list best)
      (when (and (timerp tm) (null (aref tm 0)))
        (let ((wait (max 0.0 (- (float (timer-until tm now))))))
          (when (or (null best) (< wait best))
            (setq best wait)))))))

(defun casync--pump (donep &optional timeout)
  "Drive the scheduler until DONEP is non-nil.
TIMEOUT, when non-nil, is the maximum number of seconds to wait.
Signal `casync-timeout-error' on timeout, or an error when no progress
can be made.  Within another pump, the outer one resumes afterwards."
  (casync--check-blocking)
  (let ((deadline (and timeout (+ (float-time) timeout))))
    (unwind-protect
        ;; Emacs inhibits quitting in timers and filters.  A pump nested in
        ;; one of them must stay interruptible.
        (let ((inhibit-quit (and inhibit-quit (not casync--pumping)))
              (casync--pumping t))
          (while (not (funcall donep))
            (casync--run-pending donep)
            (unless (funcall donep)
              (when (and deadline (>= (float-time) deadline))
                (signal 'casync-timeout-error (list timeout)))
              (unless noninteractive (redisplay))
              ;; Flush ready filters and sentinels, including those for
              ;; processes that exited just before this iteration.
              (accept-process-output nil 0)
              (unless (or casync--run-queue (funcall donep))
                (let ((timer-wait (casync--next-timer-delay)))
                  (if (or timer-wait
                          (> casync--external-pending 0)
                          (cl-some (lambda (proc)
                                     (memq (process-status proc)
                                           '(run open connect)))
                                   (process-list)))
                      (let ((wait (if timer-wait
                                      (max 0.001 (min 0.05 timer-wait))
                                    0.05)))
                        (when deadline
                          (setq wait (max 0.0 (min wait (- deadline (float-time))))))
                        (accept-process-output nil wait))
                    (error "Deadlock: no pending work"))))))
          t)
      (casync--ensure-timer))))

(defun casync-external-begin ()
  "Register an external event source and return its token.
Until `casync-external-end' receives the token, blocking operations keep
waiting instead of reporting a deadlock.  Emacs timers and processes are
detected without registration."
  (cl-incf casync--external-pending)
  (casync--external-create))

(defun casync-external-end (token)
  "Unregister the external event source of TOKEN.  Return nil.
TOKEN is a value returned by `casync-external-begin'.  Ending it more
than once has no effect."
  (unless (casync--external-p token)
    (signal 'wrong-type-argument (list 'casync--external-p token)))
  (when (casync--external-active token)
    (setf (casync--external-active token) nil)
    (cl-decf casync--external-pending))
  nil)

(defconst casync--max-queue-size 1024
  "Maximum number of pending puts or takes a channel may hold.")

(defun casync--handler-active-p (handler)
  "Return non-nil when HANDLER has not yet committed."
  (car (casync--handler-flag handler)))

(defun casync--handler-commit (handler)
  "Mark HANDLER committed and remove its losing alternatives."
  (setcar (casync--handler-flag handler) nil)
  (let ((cleanup (casync--handler-cleanup handler)))
    (when cleanup (funcall cleanup))))

(defun casync--notify (handler value)
  "Deliver VALUE to the committed HANDLER."
  (let ((fn (casync--handler-fn handler)))
    (if (casync--handler-inline handler)
        (funcall fn value)
      (casync--dispatch (lambda () (funcall fn value))))))

(defun casync-chan (&optional buffer)
  "Return a new channel.
BUFFER is nil for an unbuffered channel, a positive integer for a
fixed buffer of that size, or a buffer object."
  (casync--channel-create
   (cond
    ((null buffer) nil)
    ((integerp buffer)
     (if (> buffer 0)
         (casync-buffer buffer)
       (error "Buffer size must be positive")))
    ((casync-buffer-p buffer) buffer)
    (t (error "Invalid buffer: %s" (cl-prin1-to-string buffer))))))

(defun casync-promise-chan ()
  "Return a promise channel delivering its first value to every taker.
Subsequent puts succeed without replacing the value until the channel
closes.  Closing an unfulfilled promise makes all takes return nil."
  (casync-chan (casync-promise-buffer)))

(defun casync--box (val)
  "Wrap VAL as a completed-operation box."
  (cons 'casync--box val))

(defun casync--unbox (box)
  "Return the value wrapped in BOX."
  (cdr box))

(defun casync--pop-active (entries handler-of exclude)
  "Return (ENTRY . REST) for the first active entry of ENTRIES.
HANDLER-OF extracts an entry's handler.  Skip handlers sharing the flag
EXCLUDE and drop inactive ones.  ENTRY is nil when none matches."
  (let* ((head (cons nil entries))
         (previous head)
         (result nil))
    (while (and (not result) (cdr previous))
      (let* ((entry (cadr previous))
             (handler (funcall handler-of entry)))
        (cond
         ((not (casync--handler-active-p handler))
          (setcdr previous (cddr previous)))
         ((and exclude (eq exclude (casync--handler-flag handler)))
          (setq previous (cdr previous)))
         (t
          (setq result entry)
          (setcdr previous (cddr previous))))))
    (cons result (cdr head))))

(defun casync--channel-poll-active-take (ch &optional exclude)
  "Pop the first active taker of CH whose flag differs from EXCLUDE."
  (let ((popped (casync--pop-active (casync--channel-takes ch)
                                    #'identity exclude)))
    (setf (casync--channel-takes ch) (cdr popped))
    (car popped)))

(defun casync--channel-poll-active-put (ch &optional exclude)
  "Pop the first active put of CH whose flag differs from EXCLUDE."
  (let ((popped (casync--pop-active (casync--channel-puts ch) #'cdr exclude)))
    (setf (casync--channel-puts ch) (cdr popped))
    (car popped)))

(defun casync--channel-flush-buffer-to-takers (ch)
  "Deliver buffered values of CH to any waiting takers."
  (let ((buf (casync--channel-buf ch)))
    (while (and buf
                (> (casync-buffer-count buf) 0)
                (casync--channel-takes ch))
      (let ((taker (casync--channel-poll-active-take ch)))
        (when taker
          (casync--handler-commit taker)
          (casync--notify taker (casync-buffer-remove! buf)))))))

(defun casync--channel-fill-buffer-from-puts (ch)
  "Move pending puts of CH into its buffer while room remains."
  (let ((buf (casync--channel-buf ch)))
    (while (and buf
                (not (casync-buffer-full-p buf))
                (casync--channel-puts ch))
      (let ((put (casync--channel-poll-active-put ch)))
        (when put
          (casync--handler-commit (cdr put))
          (casync-buffer-add! buf (car put))
          (casync--notify (cdr put) t))))))

(defun casync--channel-take! (ch handler enqueue)
  "Attempt a take on CH for HANDLER.
Return a box when the take completes, or nil when it parks.
When ENQUEUE is non-nil and the take cannot complete, park HANDLER."
  (unless (casync-channel-p ch)
    (signal 'wrong-type-argument (list 'casync-channel-p ch)))
  (when (casync--handler-active-p handler)
    (let ((buf (casync--channel-buf ch)))
      (cond
       ((and buf (> (casync-buffer-count buf) 0))
        (casync--handler-commit handler)
        (let ((val (casync-buffer-remove! buf)))
          (casync--channel-fill-buffer-from-puts ch)
          (casync--box val)))
       (t
        (let ((put (casync--channel-poll-active-put ch (casync--handler-flag handler))))
          (cond
           (put
            (casync--handler-commit (cdr put))
            (casync--handler-commit handler)
            (casync--notify (cdr put) t)
            (casync--box (car put)))
           ((casync--channel-closed ch)
            (casync--handler-commit handler)
            (casync--box nil))
           (enqueue
            (when (casync--handler-blockable handler)
              (when (>= (length (casync--channel-takes ch)) casync--max-queue-size)
                (setf (casync--channel-takes ch)
                      (cl-delete-if-not #'casync--handler-active-p
                                        (casync--channel-takes ch)))
                (when (>= (length (casync--channel-takes ch)) casync--max-queue-size)
                  (error "Too many pending takes")))
              (setf (casync--channel-takes ch)
                    (nconc (casync--channel-takes ch) (list handler))))
            nil)
           (t nil))))))))

(defun casync--channel-put! (ch val handler enqueue)
  "Attempt to put VAL on CH for HANDLER.
Return a box when the put completes, or nil when it parks.
When ENQUEUE is non-nil and the put cannot complete, park HANDLER."
  (unless (casync-channel-p ch)
    (signal 'wrong-type-argument (list 'casync-channel-p ch)))
  (when (null val)
    (error "Cannot put nil on a channel"))
  (when (casync--handler-active-p handler)
    (cond
     ((casync--channel-closed ch)
      (casync--handler-commit handler)
      (casync--box nil))
     (t
      (let ((buf (casync--channel-buf ch)))
        (cond
         ((and buf (not (casync-buffer-full-p buf)))
          (casync--handler-commit handler)
          (casync-buffer-add! buf val)
          (casync--channel-flush-buffer-to-takers ch)
          (casync--box t))
         (t
          (let ((taker (casync--channel-poll-active-take ch (casync--handler-flag handler))))
            (cond
             (taker
              (casync--handler-commit taker)
              (casync--handler-commit handler)
              (casync--notify taker val)
              (casync--box t))
             (enqueue
              (when (casync--handler-blockable handler)
                (setf (casync--channel-puts ch)
                      (cl-delete-if-not
                       (lambda (p) (casync--handler-active-p (cdr p)))
                       (casync--channel-puts ch)))
                (when (>= (length (casync--channel-puts ch)) casync--max-queue-size)
                  (error "Too many pending puts"))
                (setf (casync--channel-puts ch)
                      (nconc (casync--channel-puts ch) (list (cons val handler)))))
              nil)
             (t nil))))))))))

(defun casync--check-channel (ch)
  "Signal `wrong-type-argument' unless CH satisfies `casync-channel-p'."
  (unless (casync-channel-p ch)
    (signal 'wrong-type-argument (list 'casync-channel-p ch))))

(defun casync--check-function (fn)
  "Signal `wrong-type-argument' unless FN satisfies `functionp'."
  (unless (functionp fn)
    (signal 'wrong-type-argument (list 'functionp fn))))

(cl-defun casync-take! (ch fn &optional (on-caller t))
  "Take a value from CH and call FN with it.
When a value is immediately available, call FN synchronously unless
ON-CALLER is nil; otherwise FN runs on the scheduler.  ON-CALLER
defaults to t."
  (casync--check-function fn)
  (let* ((handler (casync--make-handler (list t) fn t))
         (box (casync--channel-take! ch handler t)))
    (when box
      (let ((val (casync--unbox box)))
        (if on-caller
            (funcall fn val)
          (casync--dispatch (lambda () (funcall fn val))))))
    nil))

(cl-defun casync-put! (ch val &optional fn (on-caller t))
  "Put VAL on CH and call FN with t on success or nil when CH is closed.
FN defaults to `ignore'.  When the put completes immediately, call FN
synchronously unless ON-CALLER is nil; otherwise FN runs on the
scheduler.  ON-CALLER defaults to t."
  (let ((fn (or fn #'ignore)))
    (casync--check-function fn)
    (let* ((handler (casync--make-handler (list t) fn t))
           (box (casync--channel-put! ch val handler t)))
      (when box
        (let ((ret (casync--unbox box)))
          (if on-caller
              (funcall fn ret)
            (casync--dispatch (lambda () (funcall fn ret))))))
      nil)))

(defun casync-offer! (ch val)
  "Put VAL on CH without blocking.
Return t when the value was accepted, nil otherwise."
  (let* ((handler (casync--make-handler (list t) #'ignore nil))
         (box (casync--channel-put! ch val handler nil)))
    (and box (casync--unbox box))))

(defun casync-poll! (ch)
  "Take a value from CH without blocking.
Return the value, or nil when none is immediately available."
  (let* ((handler (casync--make-handler (list t) #'ignore nil))
         (box (casync--channel-take! ch handler nil)))
    (and box (casync--unbox box))))

(defun casync-close! (ch)
  "Close CH, rejecting new puts but preserving previously parked puts.
Takes drain buffered and parked values before returning nil.  Closing
a worker or timeout channel also stops that operation.  Return nil."
  (casync--check-channel ch)
  (unless (casync--channel-closed ch)
    (setf (casync--channel-closed ch) t)
    (let ((buf (casync--channel-buf ch))
          (taker nil))
      (when buf
        (casync--channel-fill-buffer-from-puts ch))
      (while (setq taker (casync--channel-poll-active-take ch))
        (casync--handler-commit taker)
        (cond
         ((and buf (> (casync-buffer-count buf) 0))
          (let ((val (casync-buffer-remove! buf)))
            (casync--channel-fill-buffer-from-puts ch)
            (casync--notify taker val)))
         (t
          (let ((put (casync--channel-poll-active-put ch)))
            (if put
                (progn
                  (casync--handler-commit (cdr put))
                  (casync--notify (cdr put) t)
                  (casync--notify taker (car put)))
              (casync--notify taker nil))))))
      (when buf (casync-buffer-close! buf)))
    (let ((on-close (casync--channel-on-close ch)))
      (when on-close
        (setf (casync--channel-on-close ch) nil)
        (funcall on-close))))
  nil)

(defun casync-<!! (ch &optional timeout)
  "Take a value from CH, pumping the scheduler until one arrives.
Signal `casync-timeout-error' after TIMEOUT seconds, which defaults to
`casync-blocking-timeout'."
  (car (casync-alts!! (list ch) :timeout timeout)))

(defun casync->!! (ch val &optional timeout)
  "Put VAL on CH, pumping the scheduler until the put completes.
Return t on success or nil when CH is closed.  Signal
`casync-timeout-error' after TIMEOUT seconds, which defaults to
`casync-blocking-timeout'."
  (car (casync-alts!! (list (list ch val)) :timeout timeout)))


(defvar casync--park-failure nil
  "Error to raise at the park expression when resuming an iterator.")

(defun casync--park-result (value)
  "Return VALUE or signal the error from the failed park."
  (if casync--park-failure
      (signal (car casync--park-failure) (cdr casync--park-failure))
    value))

(eval-and-compile

(defun casync--finite-list-p (object)
  "Return non-nil when OBJECT is nil or a finite, nil-terminated list."
  (let ((hare object)
        (tortoise object)
        (done nil)
        (proper nil))
    (while (not done)
      (cond
       ((null hare)
        (setq proper t
              done t))
       ((not (consp hare))
        (setq done t))
       ((null (cdr hare))
        (setq proper t
              done t))
       ((not (consp (cdr hare)))
        (setq done t))
       (t
        (setq hare (cddr hare)
              tortoise (cdr tortoise))
        (when (eq hare tortoise)
          (setq done t)))))
    proper))

(defmacro casync-<! (ch)
  "Park the current go block until a value is taken from CH.
Valid only inside the body of `casync-go'."
  `(casync--park-result (iter-yield (list :take ,ch))))

(defmacro casync--take-while-open! (from to)
  "Park until FROM produces a value or TO closes."
  `(casync--park-result (iter-yield (list :take-until-closed ,from ,to))))

(defmacro casync->! (ch val)
  "Park the current go block until VAL is put on CH.
Valid only inside the body of `casync-go'."
  `(casync--park-result (iter-yield (list :put ,ch ,val))))

(defmacro casync-alts! (ops &rest opts)
  "Park the current go block until one of OPS completes.
OPS evaluates to a list whose elements are channels (take operations)
or (CHANNEL VALUE) lists (put operations).  OPTS may include
`:default VALUE' and `:priority t'.  Return (VALUE PORT).
Valid only inside the body of `casync-go'."
  `(casync--park-result (iter-yield (list :alts ,ops (list ,@opts)))))

(defmacro casync--alts-with-op! (ops &rest opts)
  "Variant of `casync-alts!' over OPS and OPTS returning (VALUE PORT OP)."
  `(casync--park-result (iter-yield (list :alts-op ,ops (list ,@opts)))))

(defmacro casync-recur (&rest vals)
  "Rebind the enclosing `casync-go-loop' variables to VALS and jump.
Valid only dynamically inside `casync-go-loop' with VALS matching its
binding count.  Implemented via `throw', so intermediate
`unwind-protect' cleanup forms run on each iteration."
  `(throw 'casync--go-loop-recur (list ,@vals)))

(defmacro casync-go-loop (bindings &rest body)
  "Loop an asynchronous go block with lexical BINDINGS across BODY.
BINDINGS is a list of (VAR INIT) pairs.  Use `casync-recur' inside BODY
to rebind each VAR and restart the loop without growing the call stack."
  (declare (indent 1))
  (unless (casync--finite-list-p bindings)
    (error "Invalid `casync-go-loop' bindings: %S" bindings))
  (let* ((vars (mapcar (lambda (b)
                         (cond
                          ((symbolp b) b)
                          ((and (consp b) (symbolp (car b)) (null (cddr b)))
                           (car b))
                          (t (error "Invalid `casync-go-loop' binding: %S" b))))
                       bindings))
         (arity (length vars))
         (next (gensym "casync--loop-next-"))
         (ret (gensym "casync--loop-ret-"))
         (again (gensym "casync--loop-again-"))
         (idx -1))
    `(casync-go
      (let* (,@bindings (,ret nil) (,again t))
        (while ,again
          (setq ,again nil)
          (let ((,next (catch 'casync--go-loop-recur
                         (setq ,ret (progn ,@body))
                         'casync--go-loop-done)))
            (unless (eq ,next 'casync--go-loop-done)
              (unless (= (length ,next) ,arity)
                (error "Wrong number of arguments to `casync-recur': expected %d, got %d"
                       ,arity (length ,next)))
              ,@(mapcar (lambda (v)
                          (setq idx (1+ idx))
                          `(setq ,v (nth ,idx ,next)))
                        vars)
              (setq ,again t))))
        ,ret))))

(defvar casync--go-done-tag (make-symbol "casync-go-done")
  "Unique marker wrapping normal `casync-go' completion values.")

(defmacro casync-go (&rest body)
  "Run BODY asynchronously as a lightweight go block.
Return a channel that receives the final value of BODY (when non-nil)
and then closes.  Requires `lexical-binding' to be non-nil.  Parking
operations (`casync-<!', `casync->!', `casync-alts!', `casync-alt!')
may not appear inside nested lambdas or `unwind-protect' cleanup forms."
  (declare (indent 0))
  (let ((iter2-detect-nested-lambda-yields t))
    `(casync--run-go
      ,(macroexpand-1
        `(iter2-lambda ()
           (cons casync--go-done-tag (progn ,@body))))))))

(defun casync--run-go (machine)
  "Start go MACHINE and return its result channel.
MACHINE completes with its value tagged by `casync--go-done-tag'."
  (let ((it (funcall machine))
        (result-ch (casync-chan 1)))
    (casync--dispatch (lambda () (casync--go-resume it result-ch nil)))
    result-ch))

(defun casync--deliver-go-result (result-ch value)
  "Deliver VALUE on RESULT-CH and close it."
  (when (not (null value))
    (casync-put! result-ch value #'ignore))
  (casync-close! result-ch))

(defun casync--go-resume (it result-ch value &optional failure)
  "Resume go iterator IT with VALUE and dispatch its next park request.
RESULT-CH receives its final value.  Signal FAILURE at the park
expression inside IT when non-nil.  Treat an untagged
`iter-end-of-sequence' as an unhandled error."
  (let ((request
         (condition-case err
             (let ((casync--in-go t)
                   (casync--park-failure failure))
               (cons 'request (iter2-next it value)))
           (iter-end-of-sequence
            (let ((final (cdr err)))
              (if (and (consp final) (eq (car final) casync--go-done-tag))
                  (casync--deliver-go-result result-ch (cdr final))
                (casync-close! result-ch)
                (casync--handle-error err)))
            nil)
           (quit
            (casync-close! result-ch)
            (signal (car err) (cdr err)))
           (error
            (casync-close! result-ch)
            (casync--handle-error err)
            nil))))
    (when request
      (condition-case err
          (casync--go-dispatch-request it result-ch (cdr request))
        (error
         (casync--dispatch
          (lambda () (casync--go-resume it result-ch nil err))))))))

(defun casync--take-until-closed (from to resume)
  "Take from FROM or resume with nil if TO closes first.
Withdraw a parked take synchronously so the next offer cannot reach it.
Always call RESUME on the scheduler."
  (if (casync--channel-closed to)
      (casync--dispatch (lambda () (funcall resume nil)))
    (let* ((handler (casync--make-handler (list t) resume t))
           (box (casync--channel-take! from handler t)))
      (if box
          (casync--notify handler (casync--unbox box))
        (let ((cancel (lambda (previous)
                        (setf (casync--channel-takes from)
                              (delq handler (casync--channel-takes from)))
                        (casync--handler-commit handler)
                        (casync--notify handler nil)
                        (when previous (funcall previous)))))
          (add-function :around (casync--channel-on-close to) cancel)
          (setf (casync--handler-cleanup handler)
                (lambda ()
                  (when (casync--channel-on-close to)
                    (remove-function (casync--channel-on-close to) cancel)))))))))

(defun casync--go-dispatch-request (it result-ch request)
  "Perform park REQUEST for go iterator IT bound to RESULT-CH.
Always resume IT on the scheduler to keep the call stack flat."
  (let ((resume (lambda (value) (casync--go-resume it result-ch value))))
    (pcase request
      (`(:take ,ch)
       (casync-take! ch resume nil))
      (`(:take-until-closed ,from ,to)
       (casync--take-until-closed from to resume))
      (`(:put ,ch ,val)
       (casync-put! ch val resume nil))
      (`(:alts ,ops ,opts)
       (casync--alts ops opts resume))
      (`(:alts-op ,ops ,opts)
       (casync--alts ops opts resume nil t))
      (_ (error "Unknown park request: %s" (cl-prin1-to-string request))))))


(defun casync--shuffle (list)
  "Return a new list with the elements of LIST in random order."
  (let ((vec (vconcat list))
        (n (length list)))
    (dotimes (i n)
      (let ((j (+ i (random (- n i)))))
        (cl-rotatef (aref vec i) (aref vec j))))
    (append vec nil)))

(defun casync--unregister-alts (ops flag)
  "Remove handlers for FLAG from the channels referenced by OPS."
  (setcar flag nil)
  (dolist (op ops)
    (let* ((takep (casync-channel-p op))
           (ch (if takep op (car-safe op)))
           (stalep (lambda (entry)
                     (eq flag (casync--handler-flag
                               (if takep entry (cdr entry)))))))
      (when (casync-channel-p ch)
        (if takep
            (setf (casync--channel-takes ch)
                  (cl-delete-if stalep (casync--channel-takes ch)))
          (setf (casync--channel-puts ch)
                (cl-delete-if stalep (casync--channel-puts ch))))))))

(defun casync--check-alts-opts (opts)
  "Validate alt option plist OPTS."
  (unless (casync--finite-list-p opts)
    (error "Alt options must be a proper plist"))
  (let ((rest opts))
    (while rest
      (unless (cdr rest)
        (error "Alt options must contain key-value pairs: %s"
               (cl-prin1-to-string opts)))
      (let ((key (car rest)))
        (unless (memq key '(:default :priority))
          (error "Unknown alt option: %S" key)))
      (setq rest (cddr rest)))))

(defun casync--check-alts-ops (ops &optional has-default)
  "Validate all OPS before any alternative can commit or park.
When HAS-DEFAULT is nil, reject an empty OPS list."
  (unless (casync--finite-list-p ops)
    (error "Alt operations must be a proper list"))
  (when (and (null ops) (not has-default))
    (error "Alt operations cannot be empty without :default"))
  (dolist (op ops)
    (unless (casync-channel-p op)
      (unless (and (consp op)
                   (casync-channel-p (car op))
                   (consp (cdr op))
                   (null (cddr op)))
        (error "Invalid alt operation: %s" (cl-prin1-to-string op)))
      (when (null (cadr op))
        (error "Cannot put nil on a channel")))))

(defun casync--alts (ops opts fret &optional flag return-op)
  "Try OPS, calling FRET with (VALUE PORT) when one completes.
OPTS may include `:default VALUE' and `:priority t'.
FLAG is the blocking caller's shared commit cell for cancellation.
With FLAG, record the result at commit time.  When RETURN-OP is
non-nil, pass (VALUE PORT OP) to FRET."
  (casync--check-alts-opts opts)
  (let ((has-default (plist-member opts :default)))
    (casync--check-alts-ops ops has-default)
    (let* ((inline flag)
           (flag (or flag (list t)))
           (order (if (plist-get opts :priority) ops (casync--shuffle ops)))
           (cleanup (unless has-default
                      (lambda () (casync--unregister-alts ops flag))))
           (submitted nil))
      (unwind-protect
          (progn
            (catch 'casync--alts-done
              (dolist (op order)
                (let* ((takep (casync-channel-p op))
                       (ch (if takep op (car-safe op)))
                       (finish (lambda (value)
                                 (funcall fret (if return-op
                                                   (list value ch op)
                                                 (list value ch)))))
                       (handler (casync--make-handler flag finish (not has-default)
                                                      inline cleanup)))
                  (let ((box (if takep
                                 (casync--channel-take! ch handler t)
                               (casync--channel-put! ch (cadr op) handler t))))
                    (when box
                      (casync--notify handler (casync--unbox box))
                      (throw 'casync--alts-done nil)))))
              (when has-default
                (setcar flag nil)
                (let ((result (list (plist-get opts :default) :default)))
                  (if inline
                      (funcall fret result)
                    (casync--dispatch (lambda () (funcall fret result)))))))
            (setq submitted t))
        (unless submitted (casync--unregister-alts ops flag))))))

(defun casync--split-timeout (opts)
  "Return (TIMEOUT . REST) for the alt option plist OPTS.
REST lacks every `:timeout' option.  TIMEOUT defaults to
`casync-blocking-timeout'."
  (unless (casync--finite-list-p opts)
    (error "Alt options must be a proper plist"))
  (let ((timeout (or (plist-get opts :timeout) casync-blocking-timeout))
        (remaining opts)
        (rest nil))
    (while remaining
      (if (and (eq (car remaining) :timeout) (cdr remaining))
          (setq remaining (cddr remaining))
        (push (pop remaining) rest)
        (when remaining
          (push (pop remaining) rest))))
    (when timeout
      (unless (numberp timeout)
        (signal 'wrong-type-argument (list 'numberp timeout))))
    (cons timeout (nreverse rest))))

(defun casync--alts!! (ops options &optional return-op)
  "Blocking implementation behind `casync-alts!!' for OPS and OPTIONS.
When RETURN-OP is non-nil, return (VALUE PORT OP)."
  (casync--check-blocking)
  (let* ((split (casync--split-timeout options))
         (timeout (car split))
         (opts (cdr split))
         (got nil)
         (result nil)
         (flag (list t))
         (submitted nil)
         (woken nil))
    (unwind-protect
        (condition-case err
            (progn
              (let ((inhibit-quit t)
                    (pre-tail casync--run-queue-tail))
                (casync--alts ops opts
                              (lambda (r)
                                (setq result r
                                      got t))
                              flag
                              return-op)
                (setq submitted t)
                (when (and got (not (eq pre-tail casync--run-queue-tail)))
                  (setq woken (if pre-tail
                                  (prog1 (cdr pre-tail)
                                    (setcdr pre-tail nil)
                                    (setq casync--run-queue-tail pre-tail))
                                (prog1 casync--run-queue
                                  (setq casync--run-queue nil
                                        casync--run-queue-tail nil))))))
              (if got
                  (when woken
                    (unwind-protect
                        (let ((casync--draining t))
                          (while woken
                            (casync--run-one (pop woken))))
                      (when woken
                        (dolist (thunk woken)
                          (casync--enqueue thunk)))
                      (casync--ensure-timer)))
                (casync--pump (lambda () got) timeout))
              result)
          (quit (if result result (signal (car err) (cdr err)))))
      (when (and submitted (car flag))
        (let ((inhibit-quit t))
          (casync--unregister-alts ops flag))))))

(defun casync-alts!! (ops &rest opts)
  "Try alt operations OPS with OPTS, pumping until one completes.
OPTS may include `:default VALUE', `:priority t' and `:timeout SECONDS'.
Return (VALUE PORT).  Signal `casync-timeout-error' when the timeout,
which defaults to `casync-blocking-timeout', expires.  An interrupted
wait removes its pending operations.  If the interruption happens after
a match, return the committed result."
  (casync--alts!! ops opts nil))

(defun casync--alts-with-op!! (ops &rest opts)
  "Variant of `casync-alts!!' over OPS and OPTS returning (VALUE PORT OP)."
  (casync--alts!! ops opts t))

(eval-and-compile

(defun casync--valid-alt-binding-symbol-p (sym)
  "Return non-nil when SYM may appear in `casync-alt!' clause bindings."
  (and (symbolp sym)
       (not (eq sym t))
       (not (keywordp sym))))

(defun casync--build-alt-action (action val-sym port-sym)
  "Return the body forms of an alt clause ACTION.
VAL-SYM and PORT-SYM name the variables holding the value and channel."
  (cond
   ;; A symbol in function position makes ACTION an ordinary expression.
   ((or (atom action) (and (car action) (symbolp (car action))))
    (list action))
   ((not (casync--finite-list-p action))
    (error "Invalid `casync-alt' clause action: %S" action))
   (t
    (let ((bind-list (car action)))
      (unless (and (casync--finite-list-p bind-list)
                   (<= (length bind-list) 2)
                   (cl-every #'casync--valid-alt-binding-symbol-p bind-list))
        (error "Invalid `casync-alt' bindings: %S" bind-list))
      (let ((vvar (nth 0 bind-list))
            (cvar (nth 1 bind-list)))
        `((let (,@(when vvar `((,vvar ,val-sym)))
                ,@(when cvar `((,cvar ,port-sym))))
            ,@(cdr action))))))))

(defun casync--build-alt (alts-fn clauses option-keys)
  "Build an alt form invoking ALTS-FN over CLAUSES.
Each clause is an operation or a vector of operations followed by an
action, or an option pair `:default DEFAULT' or `KEY VALUE' where KEY is
one of OPTION-KEYS."
  (unless (casync--finite-list-p clauses)
    (error "Alt clauses must be a proper list"))
  (when (cl-oddp (length clauses))
    (error "Odd number of forms in `casync-alt' clauses"))
  (let ((val-sym (gensym "casync--alt-val-"))
        (port-sym (gensym "casync--alt-port-"))
        (op-sym (gensym "casync--alt-op-"))
        (res-sym (gensym "casync--alt-res-"))
        (bindings nil)
        (ports nil)
        (conds nil)
        (options nil)
        (has-default nil)
        (default-form nil)
        (rest clauses))
    (while rest
      (let ((head (pop rest))
            (action (pop rest)))
        (cond
         ((eq head :default)
          (when has-default
            (error "Duplicate :default clause in `casync-alt'"))
          (setq has-default t
                default-form action))
         ((memq head option-keys)
          (when (plist-member options head)
            (error "Duplicate %S option in `casync-alt'" head))
          (let ((option-sym (gensym "casync--alt-option-")))
            (push (list option-sym action) bindings)
            (setq options (append options (list head option-sym)))))
         ((keywordp head)
          (error "Unknown option %S in `casync-alt'" head))
         ((equal head [])
          (error "Empty operation vector in `casync-alt'"))
         (t
          (let ((op-syms nil))
            (dolist (op (if (vectorp head) (append head nil) (list head)))
              (let ((sym (gensym "casync--alt-p-")))
                (push (list sym op) bindings)
                (push sym ports)
                (push sym op-syms)))
            (push `((or ,@(mapcar (lambda (sym) `(eq ,op-sym ,sym))
                                  (nreverse op-syms)))
                    ,@(casync--build-alt-action action val-sym port-sym))
                  conds))))))
    (when (and (null ports) (not has-default))
      (error "No clauses in `casync-alt'"))
    `(let* (,@(nreverse bindings)
            (,res-sym (,alts-fn (list ,@(nreverse ports))
                                ,@options
                                ,@(when has-default '(:default nil))))
            (,val-sym (nth 0 ,res-sym))
            (,port-sym (nth 1 ,res-sym))
            (,op-sym (nth 2 ,res-sym)))
       (cond ,@(nreverse conds)
             ,@(when has-default
                 `(((eq ,port-sym :default) ,default-form)))))))

(defmacro casync-alt! (&rest clauses)
  "Select among CLAUSES inside a go block.
Each clause is OP RESULT, `:default EXPR', or `:priority EXPR'.
OP evaluates to a channel for a take, or to a (CHANNEL VALUE) list for a
put.  A literal vector [OP...] shares RESULT among several operations.
RESULT is (BINDINGS BODY...), where BINDINGS names up to two variables
for result and channel, or an atom or function call to evaluate."
  (casync--build-alt 'casync--alts-with-op! clauses '(:priority)))

(defmacro casync-alt!! (&rest clauses)
  "Select among CLAUSES, pumping the scheduler until one completes.
Clauses follow `casync-alt!', which describes them, and also accept
`:timeout SECONDS' like `casync-alts!!'."
  (casync--build-alt 'casync--alts-with-op!! clauses '(:priority :timeout))))


(defvar casync--timeouts nil
  "Deadline-sorted list of (DEADLINE . CHANNEL) pending timeouts.")

(defvar casync--timeout-timer nil
  "The single Emacs timer scheduled for the soonest pending timeout.")

(defun casync--timeout-insert (entry)
  "Insert (DEADLINE . CHANNEL) ENTRY into the sorted `casync--timeouts'."
  (let ((deadline (car entry)))
    (if (or (null casync--timeouts)
            (< deadline (caar casync--timeouts)))
        (setq casync--timeouts (cons entry casync--timeouts))
      (let ((prev casync--timeouts))
        (while (and (cdr prev) (<= (caadr prev) deadline))
          (setq prev (cdr prev)))
        (setcdr prev (cons entry (cdr prev)))))))

(defun casync--timeout-reschedule ()
  "Schedule the single timeout timer for the soonest pending deadline."
  (when casync--timeout-timer
    (cancel-timer casync--timeout-timer)
    (setq casync--timeout-timer nil))
  (when casync--timeouts
    (let ((soonest (caar casync--timeouts)))
      (setq casync--timeout-timer
            (run-at-time (max 0 (- soonest (float-time))) nil
                         #'casync--timeout-fire)))))

(defun casync--timeout-fire ()
  "Close all timeout channels whose deadline has arrived, in deadline order."
  (setq casync--timeout-timer nil)
  (let ((now (float-time))
        (due nil))
    (while (and casync--timeouts (<= (caar casync--timeouts) now))
      (push (pop casync--timeouts) due))
    (dolist (entry (nreverse due))
      (cl-decf casync--external-pending)
      (casync-close! (cdr entry)))
    (casync--timeout-reschedule)))

(defun casync-timeout (msecs)
  "Return a new channel that closes after MSECS milliseconds.
When MSECS is zero or negative, return an already-closed channel.
Closing the channel early cancels only this timeout."
  (unless (numberp msecs)
    (signal 'wrong-type-argument (list 'numberp msecs)))
  (let ((ch (casync-chan)))
    (if (<= msecs 0)
        (casync-close! ch)
      (casync--timeout-insert (cons (+ (float-time) (/ msecs 1000.0)) ch))
      (cl-incf casync--external-pending)
      (setf (casync--channel-on-close ch)
            (lambda ()
              (let ((entry (rassq ch casync--timeouts)))
                (when entry
                  (setq casync--timeouts (delq entry casync--timeouts))
                  (cl-decf casync--external-pending)
                  (casync--timeout-reschedule)))))
      (casync--timeout-reschedule))
    ch))


(defun casync-reduced (value)
  "Wrap VALUE to signal early termination of `casync-reduce'."
  (casync--reduced-create value))

(cl-defun casync-onto-chan! (ch coll &optional (close t))
  "Put each element of sequence COLL on CH, then close CH unless CLOSE is nil.
Stop early if CH closes during transfer.  Return a channel that closes
when the transfer finishes."
  (casync--check-channel ch)
  (unless (and (sequencep coll)
               (or (not (listp coll)) (casync--finite-list-p coll)))
    (signal 'wrong-type-argument (list 'sequencep coll)))
  (let ((items (if (listp coll) coll (append coll nil))))
    (casync-go
      (let ((open t)
            (rest items))
        (unwind-protect
            (while (and open rest)
              (setq open (casync->! ch (pop rest))))
          (when close (casync-close! ch)))))))

(defun casync-to-chan! (coll &optional buffer)
  "Return a channel that delivers each element of COLL and then closes.
BUFFER is passed to `casync-chan'."
  (let ((ch (casync-chan buffer)))
    (casync-onto-chan! ch coll t)
    ch))

(cl-defun casync-pipe (from to &optional (close t))
  "Copy values from channel FROM to channel TO.
Stop if TO closes.  Close TO when FROM closes unless CLOSE is nil.
Return TO."
  (casync--check-channel from)
  (casync--check-channel to)
  (casync-go-loop ()
    (let ((v (casync--take-while-open! from to)))
      (if (null v)
          (when close (casync-close! to))
        (when (casync->! to v)
          (casync-recur)))))
  to)

(defun casync-reduce (f init ch)
  "Reduce values taken from CH with F starting at INIT.
Return a channel delivering the final result.  A `casync-reduced'
result stops the reduction early."
  (casync--check-function f)
  (casync--check-channel ch)
  (casync-go-loop ((acc init))
    (let ((v (casync-<! ch)))
      (if (null v)
          acc
        (let ((acc2 (funcall f acc v)))
          (if (casync-reduced-p acc2)
              (casync--reduced-value acc2)
            (casync-recur acc2)))))))

(defun casync-into (coll ch)
  "Collect all values from CH into sequence COLL (a list or vector).
Return a channel delivering the resulting collection."
  (casync--check-channel ch)
  (unless (or (vectorp coll) (casync--finite-list-p coll))
    (signal 'wrong-type-argument (list 'sequencep coll)))
  (casync-go
    (let ((acc nil)
          v)
      (while (setq v (casync-<! ch))
        (push v acc))
      (setq acc (nreverse acc))
      (cond
       ((vectorp coll) (vconcat coll acc))
       (coll (append coll acc))
       (t acc)))))

(cl-defun casync-take (n ch &optional buffer)
  "Return a channel of the first N values from CH, then closed.
BUFFER is passed to `casync-chan'."
  (unless (integerp n)
    (signal 'wrong-type-argument (list 'integerp n)))
  (casync--check-channel ch)
  (let ((out (casync-chan buffer)))
    (casync-go-loop ((i 0))
      (if (>= i n)
          (casync-close! out)
        (let ((v (casync-<! ch)))
          (if (null v)
              (casync-close! out)
            (when (casync->! out v)
              (if (>= (1+ i) n)
                  (casync-close! out)
                (casync-recur (1+ i))))))))
    out))

(cl-defun casync-merge (chans &optional buffer)
  "Return a channel that receives values from all CHANS until each closes.
BUFFER is passed to `casync-chan'."
  (unless (casync--finite-list-p chans)
    (signal 'wrong-type-argument (list 'listp chans)))
  (dolist (ch chans)
    (casync--check-channel ch))
  (let ((out (casync-chan buffer)))
    (casync-go-loop ((cs chans))
      (if (null cs)
          (casync-close! out)
        (let* ((res (casync-alts! cs))
               (v (nth 0 res))
               (ch (nth 1 res)))
          (if (null v)
              (casync-recur (cl-remove ch cs :test #'eq))
            (when (casync->! out v)
              (casync-recur cs))))))
    out))

(cl-defun casync-split (pred ch &optional true-buffer false-buffer)
  "Split CH by PRED into two channels (TRUE-CH FALSE-CH).
TRUE-BUFFER and FALSE-BUFFER are passed to `casync-chan'.  If PRED
signals, close both outputs and report through `casync-error-handler'."
  (casync--check-function pred)
  (casync--check-channel ch)
  (let ((tc (casync-chan true-buffer))
        (fc (casync-chan false-buffer)))
    (casync-go
      (unwind-protect
          (let (v)
            (while (and (not (and (casync--channel-closed tc)
                                  (casync--channel-closed fc)))
                        (setq v (casync-<! ch)))
              (casync->! (if (funcall pred v) tc fc) v)))
        (casync-close! tc)
        (casync-close! fc)))
    (list tc fc)))

(cl-defun casync-unique (ch &optional buffer)
  "Return a channel of values from CH with consecutive duplicates removed.
BUFFER is passed to `casync-chan'."
  (casync--check-channel ch)
  (let ((out (casync-chan buffer)))
    (casync-go-loop ((last nil))
      (let ((v (casync-<! ch)))
        (if (null v)
            (casync-close! out)
          (if (equal v last)
              (casync-recur last)
            (when (casync->! out v)
              (casync-recur v))))))
    out))

(defun casync-keep (f ch &optional buffer)
  "Return a channel of the non-nil results of applying F to values from CH.
Preserve input order and close the output when CH is exhausted.
BUFFER is passed to `casync-chan'.  If F signals, close the output
and report the error through `casync-error-handler'."
  (casync--check-function f)
  (casync--check-channel ch)
  (let ((out (casync-chan buffer)))
    (casync-go
      (unwind-protect
          (let ((open t)
                input)
            (while (and open (setq input (casync-<! ch)))
              (let ((value (funcall f input)))
                (when value
                  (setq open (casync->! out value))))))
        (casync-close! out)))
    out))

(defun casync-filter (pred ch &optional buffer)
  "Return a channel of values from CH for which PRED is non-nil.
Like `casync-keep', preserve order, use BUFFER for the output and
close the output when CH is exhausted or PRED signals."
  (casync--check-function pred)
  (casync--check-channel ch)
  (casync-keep (lambda (value) (and (funcall pred value) value)) ch buffer))

(cl-defun casync-partition (n ch &optional buffer)
  "Return a channel of consecutive groups of N values from CH.
A trailing partial group is delivered.  BUFFER is passed to `casync-chan'."
  (casync--check-positive-integer n)
  (casync--check-channel ch)
  (let ((out (casync-chan buffer)))
    (casync-go-loop ((batch nil) (cnt 0))
      (let ((v (casync-<! ch)))
        (if (null v)
            (progn
              (when (> cnt 0) (casync->! out (nreverse batch)))
              (casync-close! out))
          (let ((b (cons v batch))
                (c (1+ cnt)))
            (if (>= c n)
                (when (casync->! out (nreverse b))
                  (casync-recur nil 0))
              (casync-recur b c))))))
    out))

(cl-defun casync-partition-by (f ch &optional buffer)
  "Return a channel of adjacent values from CH grouped by equal results of F.
BUFFER is passed to `casync-chan'.  If F signals, close the output and
report through `casync-error-handler'."
  (casync--check-function f)
  (casync--check-channel ch)
  (let ((out (casync-chan buffer)))
    (casync-go
      (unwind-protect
          (let ((open t)
                (batch nil)
                (last nil)
                v)
            (while (and open (setq v (casync-<! ch)))
              (let ((fv (funcall f v)))
                (if (or (null batch) (equal fv last))
                    (setq batch (cons v batch)
                          last fv)
                  (setq open (casync->! out (nreverse batch))
                        batch (list v)
                        last fv))))
            (when (and open batch)
              (casync->! out (nreverse batch))))
        (casync-close! out)))
    out))

(defun casync--check-mult (m)
  "Signal `wrong-type-argument' unless M satisfies `casync--mult-p'."
  (unless (casync--mult-p m)
    (signal 'wrong-type-argument (list 'casync--mult-p m))))

(defun casync--mult-broadcast (m value)
  "Offer VALUE to every tap of M at once.
Remove closed taps.  Return a channel that closes once every tap has
accepted or refused VALUE."
  (let* ((taps (copy-sequence (casync--mult-taps m)))
         (remaining (length taps))
         (done (casync-chan)))
    (when (null taps)
      (casync-close! done))
    (dolist (tap taps)
      (let ((ch (car tap)))
        (casync-put! ch value
                     (lambda (accepted)
                       (unless accepted
                         (casync-untap m ch))
                       (setq remaining (1- remaining))
                       (when (= remaining 0)
                         (casync-close! done))))))
    done))

(defun casync-mult (ch)
  "Return a mult that broadcasts every value of CH to its taps.
All taps receive a value concurrently.  The next value is taken from CH
after every tap has accepted the current one."
  (casync--check-channel ch)
  (let ((m (casync--mult-create ch)))
    (casync-go-loop ()
      (let ((v (casync-<! ch)))
        (if (null v)
            (dolist (tap (copy-sequence (casync--mult-taps m)))
              (when (cdr tap)
                (casync-close! (car tap))))
          (casync-<! (casync--mult-broadcast m v))
          (casync-recur))))
    m))

(cl-defun casync-tap (m ch &optional (close t))
  "Add CH as a tap of mult M.  Close CH with M's source unless CLOSE is nil."
  (casync--check-mult m)
  (casync--check-channel ch)
  (setf (casync--mult-taps m) (cons (cons ch close) (casync--mult-taps m)))
  ch)

(defun casync-untap (m ch)
  "Remove CH from the taps of mult M.  Return M."
  (casync--check-mult m)
  (casync--check-channel ch)
  (setf (casync--mult-taps m)
        (cl-remove ch (casync--mult-taps m) :key #'car :test #'eq))
  m)

(defun casync-untap-all (m)
  "Remove all taps from mult M.  Return M."
  (casync--check-mult m)
  (setf (casync--mult-taps m) nil)
  m)

(defun casync--check-mix (m)
  "Signal `wrong-type-argument' unless M satisfies `casync--mix-p'."
  (unless (casync--mix-p m)
    (signal 'wrong-type-argument (list 'casync--mix-p m))))

(defun casync--mix-soloed-p (m)
  "Return non-nil when any input of M is soloed."
  (cl-some (lambda (in) (plist-get (cdr in) :solo)) (casync--mix-ins m)))

(defun casync--mix-reads (m)
  "Return the input channels M currently takes from."
  (let ((solo-only (and (eq (casync--mix-solo-mode m) :pause)
                        (casync--mix-soloed-p m))))
    (cl-loop for (ch . attributes) in (casync--mix-ins m)
             when (if solo-only
                      (plist-get attributes :solo)
                    (not (plist-get attributes :pause)))
             collect ch)))

(defun casync--mix-audible-p (m ch)
  "Return non-nil when M forwards values taken from CH."
  (let ((attributes (cdr (assq ch (casync--mix-ins m)))))
    (if (casync--mix-soloed-p m)
        (plist-get attributes :solo)
      (not (plist-get attributes :mute)))))

(defun casync--mix-changed (m)
  "Wake M after a change of its inputs or modes.  Return M."
  (casync-put! (casync--mix-change m) t)
  m)

(defun casync-mix (out)
  "Return a mix that forwards values from its admixed inputs to OUT.
Control the inputs with `casync-toggle' and `casync-solo-mode'."
  (casync--check-channel out)
  (let ((m (casync--mix-create out (casync-chan (casync-sliding-buffer 1)))))
    (casync-go-loop ()
      (unless (casync--channel-closed out)
        (let* ((change (casync--mix-change m))
               (res (casync-alts! (cons change (casync--mix-reads m))))
               (v (nth 0 res))
               (ch (nth 1 res)))
          (cond
           ((eq ch change) (casync-recur))
           ((null v)
            (casync--mix-remove m ch)
            (casync-recur))
           ((not (casync--mix-audible-p m ch)) (casync-recur))
           ((casync->! out v) (casync-recur))))))
    m))

(defun casync--mix-remove (m ch)
  "Remove input channel CH from the inputs of M."
  (setf (casync--mix-ins m)
        (cl-remove ch (casync--mix-ins m) :key #'car :test #'eq)))

(defun casync-admix (m ch)
  "Add input channel CH to mix M without any attributes.  Return M."
  (casync--check-mix m)
  (casync--check-channel ch)
  (casync--mix-remove m ch)
  (push (list ch) (casync--mix-ins m))
  (casync--mix-changed m))

(defun casync-unmix (m ch)
  "Remove input channel CH from mix M.  Return M."
  (casync--check-mix m)
  (casync--check-channel ch)
  (casync--mix-remove m ch)
  (casync--mix-changed m))

(defun casync-unmix-all (m)
  "Remove all input channels from mix M.  Return M."
  (casync--check-mix m)
  (setf (casync--mix-ins m) nil)
  (casync--mix-changed m))

(defun casync-toggle (m states)
  "Change the attributes of inputs of mix M according to STATES.  Return M.
STATES is a list of (CHANNEL . ATTRIBUTES) entries.  ATTRIBUTES is a
plist merged into the current attributes of CHANNEL, which joins M if it
is not an input yet:

  `:mute'   take values but discard them.
  `:pause'  take no values.
  `:solo'   forward only the soloed inputs, even muted ones.  See
            `casync-solo-mode' for the treatment of the others."
  (casync--check-mix m)
  (unless (casync--finite-list-p states)
    (signal 'wrong-type-argument (list 'listp states)))
  (dolist (state states)
    (casync--check-channel (car-safe state))
    (let ((attributes (cdr state)))
      (unless (and (casync--finite-list-p attributes)
                   (cl-evenp (length attributes))
                   (cl-loop for key in attributes by #'cddr
                            always (memq key '(:mute :pause :solo))))
        (error "Invalid mix attributes: %s" (cl-prin1-to-string attributes)))))
  (dolist (state states)
    (let* ((ch (car state))
           (merged (copy-sequence (cdr (assq ch (casync--mix-ins m))))))
      (cl-loop for (key value) on (cdr state) by #'cddr
               do (setq merged (plist-put merged key value)))
      (casync--mix-remove m ch)
      (push (cons ch merged) (casync--mix-ins m))))
  (casync--mix-changed m))

(defun casync-solo-mode (m mode)
  "Set how mix M treats other inputs while some input is soloed.  Return M.
With MODE `:mute', the initial mode, take their values and discard them.
An input that is also paused stays paused.  With MODE `:pause', take
values from the soloed inputs only, even from paused ones."
  (casync--check-mix m)
  (unless (memq mode '(:mute :pause))
    (error "Invalid solo mode: %S" mode))
  (setf (casync--mix-solo-mode m) mode)
  (casync--mix-changed m))

(defun casync--check-pub (p)
  "Signal `wrong-type-argument' unless P satisfies `casync--pub-p'."
  (unless (casync--pub-p p)
    (signal 'wrong-type-argument (list 'casync--pub-p p))))

(defun casync-pub (ch topic-fn &optional buf-fn)
  "Return a pub that routes values of CH by TOPIC-FN to subscribers.
When BUF-FN is non-nil, call (BUF-FN TOPIC) to obtain the buffer or
size for each subscribed topic's internal channel."
  (casync--check-channel ch)
  (casync--check-function topic-fn)
  (when buf-fn
    (casync--check-function buf-fn))
  (let ((p (casync--pub-create ch topic-fn buf-fn
                               (make-hash-table :test 'equal))))
    (casync-go
      (unwind-protect
          (let (v)
            (while (setq v (casync-<! ch))
              (let* ((topic (funcall topic-fn v))
                     (entry (gethash topic (casync--pub-mults p))))
                (when entry
                  (unless (casync->! (car entry) v)
                    (remhash topic (casync--pub-mults p)))))))
        (maphash (lambda (_topic entry) (casync-close! (car entry)))
                 (casync--pub-mults p))))
    p))

(cl-defun casync-sub (p topic ch &optional (close t))
  "Subscribe CH to TOPIC of pub P.
Close CH with the source unless CLOSE is nil."
  (casync--check-pub p)
  (casync--check-channel ch)
  (let ((entry (gethash topic (casync--pub-mults p))))
    (unless entry
      (let* ((buf-fn (casync--pub-buf-fn p))
             (src (casync-chan (when buf-fn (funcall buf-fn topic)))))
        (setq entry (cons src (casync-mult src)))
        (puthash topic entry (casync--pub-mults p))))
    (casync-tap (cdr entry) ch close)
    ch))

(defun casync-unsub (p topic ch)
  "Unsubscribe CH from TOPIC of pub P.  Return P."
  (casync--check-pub p)
  (casync--check-channel ch)
  (let* ((mults (casync--pub-mults p))
         (entry (gethash topic mults)))
    (when entry
      (casync-untap (cdr entry) ch)
      (when (null (casync--mult-taps (cdr entry)))
        (remhash topic mults)
        (casync-close! (car entry)))))
  p)

(cl-defun casync-unsub-all (p &optional (topic nil topic-supplied-p))
  "Unsubscribe all channels from pub P, or only from TOPIC when supplied.
Return P."
  (casync--check-pub p)
  (let ((mults (casync--pub-mults p)))
    (if topic-supplied-p
        (let ((entry (gethash topic mults)))
          (when entry
            (casync-untap-all (cdr entry))
            (remhash topic mults)
            (casync-close! (car entry))))
      (let ((entries nil))
        (maphash (lambda (_k entry) (push entry entries)) mults)
        (clrhash mults)
        (dolist (entry entries)
          (casync-untap-all (cdr entry))
          (casync-close! (car entry))))))
  p)

(defun casync--annotate-worker-error (err label)
  "Attach `casync-thread' LABEL to standard `error' signal ERR."
  (if (and label (eq (car-safe err) 'error) (stringp (cadr err)))
      (list 'error (format "%s (in casync-thread %s)" (cadr err) label))
    err))

(defun casync--symbols-in (form)
  "Return the symbols occurring anywhere in FORM."
  (let ((pending (list form))
        (symbols nil))
    (while pending
      (let ((item (pop pending)))
        (cond
         ((consp item)
          (push (cdr item) pending)
          (push (car item) pending))
         ((vectorp item)
          (setq pending (append item pending)))
         ((and item (symbolp item))
          (cl-pushnew item symbols :test #'eq)))))
    symbols))

(defun casync--trim-closure (fn)
  "Return FN without captured variables that its body never mentions.
Before Emacs 30, an interpreted closure is a list that captures its whole
lexical environment, including objects a child process cannot read."
  (pcase fn
    (`(closure ,env . ,definition)
     (let ((used (casync--symbols-in definition)))
       `(closure ,(or (cl-remove-if-not
                       (lambda (entry)
                         (or (not (consp entry)) (memq (car entry) used)))
                       env)
                      '(t))
                 ,@definition)))
    (_ fn)))

(defun casync--thread-call (fn &optional label)
  "Run FN in a child Emacs process and return a channel with its result.
Optional LABEL identifies the caller form in failure diagnostics."
  (casync--check-function fn)
  (let* ((fn (casync--trim-closure fn))
         (ch (casync-chan 1))
         (context (if label (format " (in casync-thread %s)" label) ""))
         (reading-result nil)
         (result nil)
         (before-procs (process-list))
         (before-bufs (buffer-list))
         (proc (let ((async-prompt-for-password nil)
                     (async-process-noquery-on-exit t))
                 (async-start
                  `(lambda ()
                     (setq load-path ',load-path)
                     (let ((payload
                            (condition-case-unless-debug err
                                (list 'casync--worker-result 'ok (funcall ',fn))
                              (error
                               (list 'casync--worker-result 'err err)))))
                       (let (print-level
                             print-length
                             (print-escape-nonascii t)
                             (print-circle t)
                             (print-symbols-bare t))
                         (cons 'casync--worker-b64
                               (base64-encode-string
                                (encode-coding-string (prin1-to-string payload)
                                                      'utf-8-emacs-unix)
                                t)))))
                  (lambda (value)
                    (when reading-result
                      (setq result value))))))
         (worker-procs (cl-set-difference (process-list) before-procs :test #'eq))
         (worker-bufs (cl-set-difference (buffer-list) before-bufs :test #'eq))
         (sentinel (process-sentinel proc))
         (token (casync-external-begin)))
    (setf (casync--channel-on-close ch)
          (lambda ()
            (casync-external-end token)
            (dolist (p worker-procs)
              (set-process-filter p nil)
              (set-process-sentinel p #'ignore)
              (when (process-live-p p)
                (delete-process p)))
            (dolist (b worker-bufs)
              (when (buffer-live-p b)
                (kill-buffer b)))))
    (set-process-sentinel
     proc
     (lambda (child event)
       (when (memq (process-status child) '(exit signal failed))
         (let ((failure nil))
           (unwind-protect
               (condition-case err
                   (progn
                     (unless (and (eq (process-status child) 'exit)
                                  (zerop (process-exit-status child)))
                       (error "Casync worker %s" (string-trim event)))
                     (setq reading-result t)
                     (unwind-protect
                         (funcall sentinel child event)
                       (setq reading-result nil))
                     (unless (and (eq (car-safe result) 'casync--worker-b64)
                                  (stringp (cdr result)))
                       (error "Casync worker returned no result"))
                     (let* ((decoded (decode-coding-string
                                      (base64-decode-string (cdr result))
                                      'utf-8-emacs-unix))
                            (payload (car (read-from-string decoded))))
                       (pcase payload
                         (`(casync--worker-result ok ,val)
                          (when val
                            (casync-offer! ch val)))
                         (`(casync--worker-result err ,worker-err)
                          (setq failure
                                (casync--annotate-worker-error worker-err label)))
                         (_
                          (error "Casync worker returned malformed payload")))))
                 (error
                  (setq failure
                        (if (eq (car-safe err) 'error)
                            (casync--annotate-worker-error err label)
                          (list 'error
                                (format "Casync worker%s: %s"
                                        context (error-message-string err)))))))
             (casync-close! ch))
           (when failure
             (casync--dispatch (lambda () (casync--handle-error failure))))))))
    ch))

(defmacro casync-thread (&rest body)
  "Evaluate BODY in a subordinate Emacs process via `async-start'.
Return a channel that receives the non-nil result and closes, or closes
immediately on nil or error (routing errors to `casync-error-handler').
Captured lexical values must be printable.  The child runs `emacs -Q'
with the `load-path' of the parent, so BODY can `require' the libraries
it needs."
  (declare (indent 0))
  (let ((label (and body
                    (let ((print-level 2)
                          (print-length 3)
                          (print-circle t))
                      (prin1-to-string (car body))))))
    `(casync--thread-call (lambda () ,@body) ,label)))

(defun casync-callback-chan (fn &optional buffer)
  "Call FN with a callback and return a channel for the callback's value.
The channel receives the first value passed to the callback and closes,
or only closes when that value is nil.  Later calls have no effect.
The operation counts as an external event source until the channel
closes.  When FN itself signals, close the channel and signal the error
to the caller.  BUFFER is passed to `casync-chan' and defaults to 1."
  (casync--check-function fn)
  (let ((ch (casync-chan (or buffer 1)))
        (token (casync-external-begin))
        (started nil))
    (setf (casync--channel-on-close ch)
          (lambda () (casync-external-end token)))
    (unwind-protect
        (progn
          (funcall fn (lambda (&optional value)
                        (unless (casync--channel-closed ch)
                          (when value
                            (casync-put! ch value))
                          (casync-close! ch))))
          (setq started t))
      (unless started
        (casync-close! ch)))
    ch))

(define-error 'casync-backpressure-error "Subprocess output queue overflow")

(cl-defun casync-process-chan (command &key name buffer coding
                                       (max-queue-bytes 1048576) (max-items 256)
                                       (backpressure :block))
  "Run COMMAND and return a channel of its output strings.
COMMAND is a list of a program and its arguments.  The channel delivers
standard output and standard error in chunks of arbitrary size, keeps
their order, and closes after the last one once the process has exited.
Report an exit by signal or with non-zero status through
`casync-error-handler'.  Closing the channel early kills the process.

MAX-QUEUE-BYTES and MAX-ITEMS bound the waiting queue by decoded string
bytes and chunk count.  Each is a positive integer or nil for no limit.
The channel BUFFER and one outstanding put are separate.
BACKPRESSURE selects how to handle a full queue:
  :block pauses pipe reads, retaining at most one additional filter
    chunk until it can be sent.  This requires a POSIX shell.
  :drop-oldest evicts waiting chunks until the new chunk fits, discarding
    an oversized chunk if it cannot fit even in an empty queue.
  :error stops the child and reports `casync-backpressure-error' through
    `casync-error-handler', draining previously accepted output.

NAME is the process name.  BUFFER is passed to `casync-chan'.  CODING is
the `:coding' argument of `make-process'."
  (when max-queue-bytes (casync--check-positive-integer max-queue-bytes))
  (when max-items (casync--check-positive-integer max-items))
  (unless (memq backpressure '(:block :drop-oldest :error))
    (error "Invalid backpressure strategy: %s" (cl-prin1-to-string backpressure)))
  (let ((ch (casync-chan buffer))
        (queue (casync--buffer-create 'fixed))
        (bytes 0)
        (name (or name "casync-process"))
        (blocking (and (eq backpressure :block) (or max-items max-queue-bytes)))
        sending pending exited eof token proc pipe)
    (cl-labels
        ((would-overflow (size)
           (or (and max-items (>= (casync--buffer-count queue) max-items))
               (and max-queue-bytes (> (+ bytes size) max-queue-bytes))))
         (dequeue ()
           (let ((chunk (casync--buffer-dequeue queue)))
             (cl-decf bytes (string-bytes chunk))
             chunk))
         (send ()
           (when (and exited eof) (casync-external-end token))
           (unless sending
             (let ((chunk (cond
                           ((casync--buffer-head queue) (dequeue))
                           (pending (prog1 pending (setq pending nil))))))
               (cond
                (chunk
                 (setq sending t)
                 (casync-put! ch chunk
                              (lambda (accepted)
                                (setq sending nil)
                                (when (and accepted (not (casync--channel-closed ch)))
                                  (send)))
                              nil))
                ((and exited eof) (casync-close! ch)))))
           (when (and pipe (not eof) (not pending) (not (would-overflow 1))
                      (eq (process-status pipe) 'stop))
             (continue-process pipe)))
         (stop ()
           (casync-external-end token)
           (dolist (p (delq nil (list proc pipe)))
             (set-process-filter p #'ignore)
             (set-process-sentinel p #'ignore)
             (when (process-live-p p) (delete-process p))))
         (report (failure)
           (casync--dispatch (lambda () (casync--handle-error failure))))
         (receive (_process chunk)
           (unless (string-empty-p chunk)
             (let ((size (string-bytes chunk)))
               (when (and (eq backpressure :drop-oldest)
                          (or (null max-queue-bytes) (<= size max-queue-bytes)))
                 (while (and (casync--buffer-head queue) (would-overflow size))
                   (dequeue)))
               (cond
                ((not (would-overflow size))
                 (cl-incf bytes size)
                 (casync--buffer-enqueue queue chunk))
                (blocking (setq pending chunk))
                ((eq backpressure :error)
                 (setq exited t eof t)
                 (stop)
                 (report (list 'casync-backpressure-error name size))))
               (send)
               (when (and pipe (or pending (would-overflow 1)))
                 (stop-process pipe)))))
         (finish (process event)
           (when (memq (process-status process) '(exit signal))
             (setq exited t)
             (unless pipe (setq eof t))
             (unless (and (eq (process-status process) 'exit)
                          (zerop (process-exit-status process)))
               (report (list 'error (format "Process %s: %s"
                                            (process-name process)
                                            (string-trim event)))))
             (send))))
      ;; Emacs discards unread data on child exit if its filter is t.
      ;; A separate pipe has its own EOF and survives a paused child's exit.
      (unwind-protect
          (progn
            (when blocking
              (let ((program (or (executable-find (car command))
                                 (signal 'file-missing
                                         (list "Cannot find program" (car command))))))
                (setq command (append '("sh" "-c" "exec \"$@\" >&2" "casync")
                                      (cons program (cdr command)))))
              (setq pipe
                    (make-pipe-process
                     :name (concat name "-output") :buffer nil :coding coding
                     :noquery t :filter #'receive
                     :sentinel (lambda (p _event)
                                 (when (eq (process-status p) 'closed)
                                   (setq eof t)
                                   (send))))))
            (setq proc
                  (make-process :name name :command command :connection-type 'pipe
                                :coding coding :noquery t :stderr pipe
                                ;; The redirected stdout descriptor is unused.
                                :filter (if pipe t #'receive) :sentinel #'finish)))
        (when (and pipe (not proc)) (delete-process pipe)))
      (setq token (casync-external-begin))
      (setf (casync--channel-on-close ch) #'stop)
      ch)))

(cl-defun casync-pipeline-async (n to af from &optional (close t))
  "Take values from FROM, apply async AF with parallelism N, put on TO in order.
AF is called as (AF INPUT RESULT-CH) and must put results on RESULT-CH and
close it.  Stop consuming FROM if TO closes.  Close TO when FROM is
exhausted unless CLOSE is nil.  Return TO."
  (casync--check-positive-integer n)
  (casync--check-channel to)
  (casync--check-function af)
  (casync--check-channel from)
  (let ((results (casync-chan n))
        (permits (casync-chan n)))
    (dotimes (_ n) (casync-offer! permits t))
    (casync-go-loop ()
      (if (or (casync--channel-closed to)
              (null (casync-<! permits)))
          (casync-close! results)
        (let ((input (casync--take-while-open! from to)))
          (if (null input)
              (casync-close! results)
            (let ((rc (casync-chan 1)))
              (condition-case err
                  (funcall af input rc)
                (error
                 (casync-close! rc)
                 (casync--handle-error err)))
              (if (casync->! results rc)
                  (casync-recur)
                (casync-close! rc)))))))
    (casync-go-loop ()
      (let ((rc (casync-<! results)))
        (if (null rc)
            (when close (casync-close! to))
          (let ((open t)
                (v nil))
            (while (and open (setq v (casync-<! rc)))
              (setq open (casync->! to v)))
            (if open
                (progn
                  (casync-offer! permits t)
                  (casync-recur))
              (casync-close! rc)
              (casync-close! permits)
              (casync-close! results)
              (while (setq rc (casync-poll! results))
                (casync-close! rc)))))))
    to))

(cl-defun casync-pipeline (n to f from &optional (close t))
  "Apply function F to each value from FROM with parallelism N, put on TO.
Drop inputs for which F returns nil.  Return TO.  F runs in this Emacs;
see `casync-pipeline-blocking' for blocking or CPU-bound functions."
  (casync--check-function f)
  (casync-pipeline-async
   n to
   (lambda (input rc)
     (casync-go
       (unwind-protect
           (let ((value (funcall f input)))
             (when value
               (casync->! rc value)))
         (casync-close! rc))))
   from close))

(cl-defun casync-pipeline-blocking (n to f from &optional (close t))
  "Like `casync-pipeline', but call F in a child Emacs for each value.
Up to N child processes started like `casync-thread' run at a time, so F
may block or use the CPU without freezing this Emacs.  F, the values
from FROM and the results must have a readable printed representation.
TO and CLOSE are as in `casync-pipeline'.  Return TO."
  (casync--check-function f)
  (casync-pipeline-async
   n to
   (lambda (input rc)
     (let ((worker (casync--thread-call
                    ;; A list avoids capturing the channels of this call.
                    `(lambda ()
                       (funcall ',(casync--trim-closure f) ',input))
                    "casync-pipeline-blocking")))
       (setf (casync--channel-on-close rc)
             (lambda () (casync-close! worker)))
       (casync-pipe worker rc)))
   from close))

(provide 'casync)

;;; casync.el ends here
