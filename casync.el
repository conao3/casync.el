;;; casync.el --- Elisp port of clojure.core.async  -*- lexical-binding: t; -*-

;; Copyright (C) 2024  Naoya Yamashita

;; Author: Naoya Yamashita <conao3@gmail.com>
;; Version: 0.0.1
;; Keywords: convenience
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
(require 'subr-x)

(defgroup casync nil
  "Elisp port of clojure.core.async."
  :group 'convenience
  :link '(url-link :tag "Github" "https://github.com/conao3/casync.el"))


(defsubst casync--get (object key)
  "Return the value stored under KEY in tagged-plist OBJECT."
  (plist-get (cdr object) key))

(defun casync--set (object key value)
  "Store VALUE under KEY in tagged-plist OBJECT and return OBJECT."
  (setcdr object (plist-put (cdr object) key value))
  object)


(defun casync--check-positive-integer (n)
  "Signal `wrong-type-argument' unless N is a positive integer."
  (unless (and (integerp n) (> n 0))
    (signal 'wrong-type-argument (list 'natnump n))))

(defun casync-buffer (n)
  "Return a fixed buffer with capacity N."
  (casync--check-positive-integer n)
  (list 'casync--fixed :head nil :tail nil :count 0 :n n))

(defun casync-dropping-buffer (n)
  "Return a dropping buffer of size N that drops new items when full."
  (casync--check-positive-integer n)
  (list 'casync--dropping :head nil :tail nil :count 0 :n n))

(defun casync-sliding-buffer (n)
  "Return a sliding buffer of size N that drops old items when full."
  (casync--check-positive-integer n)
  (list 'casync--sliding :head nil :tail nil :count 0 :n n))

(defun casync-promise-buffer ()
  "Return a promise buffer holding a single value permanently."
  (list 'casync--promise :value nil :set nil))

(defun casync-buffer-p (object)
  "Return non-nil when OBJECT is a casync buffer."
  (and (memq (car-safe object)
             '(casync--fixed casync--dropping casync--sliding casync--promise))
       t))

(defalias 'casync--buffer-p #'casync-buffer-p)

(defun casync--check-buffer (buffer)
  "Signal `wrong-type-argument' unless BUFFER satisfies `casync-buffer-p'."
  (unless (casync-buffer-p buffer)
    (signal 'wrong-type-argument (list 'casync-buffer-p buffer))))

(defun casync--buffer-enqueue (buffer item)
  "Append ITEM to queue BUFFER in constant time."
  (let ((cell (list item))
        (tail (casync--get buffer :tail)))
    (if tail
        (setcdr tail cell)
      (casync--set buffer :head cell))
    (casync--set buffer :tail cell)
    (casync--set buffer :count (1+ (casync--get buffer :count)))))

(defun casync--buffer-dequeue (buffer)
  "Remove and return the oldest item from queue BUFFER in constant time."
  (let ((head (casync--get buffer :head)))
    (when (null head)
      (error "Buffer is empty"))
    (let ((next (cdr head)))
      (casync--set buffer :head next)
      (unless next
        (casync--set buffer :tail nil))
      (casync--set buffer :count (1- (casync--get buffer :count)))
      (car head))))

(defun casync-unblocking-buffer-p (buffer)
  "Return non-nil when adding to BUFFER never blocks."
  (casync--check-buffer buffer)
  (and (memq (car buffer) '(casync--dropping casync--sliding casync--promise)) t))

(defun casync-buffer-count (buffer)
  "Return the number of items currently in BUFFER."
  (casync--check-buffer buffer)
  (if (eq (car buffer) 'casync--promise)
      (if (casync--get buffer :set) 1 0)
    (casync--get buffer :count)))

(defun casync-buffer-full-p (buffer)
  "Return non-nil when BUFFER cannot accept more items without blocking."
  (casync--check-buffer buffer)
  (and (eq (car buffer) 'casync--fixed)
       (>= (casync--get buffer :count)
           (casync--get buffer :n))))

(defun casync-buffer-add! (buffer item)
  "Add ITEM to BUFFER and return BUFFER."
  (casync--check-buffer buffer)
  (pcase (car buffer)
    ('casync--fixed
     (when (casync-buffer-full-p buffer)
       (error "Buffer is full"))
     (casync--buffer-enqueue buffer item))
    ('casync--dropping
     (when (< (casync--get buffer :count) (casync--get buffer :n))
       (casync--buffer-enqueue buffer item)))
    ('casync--sliding
     (casync--buffer-enqueue buffer item)
     (when (> (casync--get buffer :count) (casync--get buffer :n))
       (casync--buffer-dequeue buffer)))
    ('casync--promise
     (unless (casync--get buffer :set)
       (casync--set buffer :value item)
       (casync--set buffer :set t))))
  buffer)

(defun casync-buffer-remove! (buffer)
  "Remove and return the next item from BUFFER."
  (casync--check-buffer buffer)
  (if (eq (car buffer) 'casync--promise)
      (casync--get buffer :value)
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
  "Report ERR by logging it."
  (message "Unhandled casync error: %S" err))

(defun casync--handle-error (err)
  "Report ERR through `casync-error-handler', isolating handler errors."
  (condition-case handler-err
      (funcall casync-error-handler err)
    (error
     (ignore-errors
       (display-warning
        'casync
        (format "Error in `casync-error-handler' (%S) while handling %S"
                handler-err err)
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
  "Reject blocking calls from a go block, scheduler callback or active pump."
  (when (or casync--draining casync--in-go casync--pumping)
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
Signal an error on timeout or when no progress can be made."
  (casync--check-blocking)
  (let ((deadline (and timeout (+ (float-time) timeout))))
    (unwind-protect
        (let ((casync--pumping t))
          (while (not (funcall donep))
            (casync--run-pending donep)
            (unless (funcall donep)
              (when (and deadline (>= (float-time) deadline))
                (error "Pump timed out"))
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

(defconst casync--max-queue-size 1024
  "Maximum number of pending puts or takes a channel may hold.")

(defun casync--make-handler (flag fn blockable &optional inline cleanup)
  "Return a handler with commit cell FLAG and callback FN.
BLOCKABLE permits parking.  INLINE records a blocking result without
dispatch.  CLEANUP, when non-nil, removes losing alternatives at commit."
  (list 'casync--handler :flag flag :fn fn :blockable blockable
        :inline inline :cleanup cleanup))

(defun casync--handler-active-p (handler)
  "Return non-nil when HANDLER has not yet committed."
  (car (casync--get handler :flag)))

(defun casync--handler-commit (handler)
  "Mark HANDLER committed and remove its losing alternatives."
  (setcar (casync--get handler :flag) nil)
  (let ((cleanup (casync--get handler :cleanup)))
    (when cleanup (funcall cleanup))))

(defun casync--notify (handler value)
  "Deliver VALUE to the committed HANDLER."
  (let ((fn (casync--get handler :fn)))
    (if (casync--get handler :inline)
        (funcall fn value)
      (casync--dispatch (lambda () (funcall fn value))))))

(defun casync--handler-blockable (handler)
  "Return non-nil when HANDLER may park."
  (casync--get handler :blockable))

(defun casync-chan (&optional buffer)
  "Return a new channel.
BUFFER is nil for an unbuffered channel, a positive integer for a
fixed buffer of that size, or a buffer object."
  (list 'casync--channel
        :buf (cond
              ((null buffer) nil)
              ((integerp buffer)
               (if (> buffer 0)
                   (casync-buffer buffer)
                 (error "Buffer size must be positive")))
              ((casync--buffer-p buffer) buffer)
              (t (error "Invalid buffer: %S" buffer)))
        :takes nil
        :puts nil
        :closed nil))

(defun casync-channel-p (object)
  "Return non-nil when OBJECT is a channel."
  (eq (car-safe object) 'casync--channel))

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

(defun casync--channel-pop (ch key handler-of &optional exclude)
  "Pop an active entry from CH under KEY.
HANDLER-OF extracts its handler.  Skip handlers sharing EXCLUDE's flag."
  (let* ((head (cons nil (casync--get ch key)))
         (previous head)
         (result nil))
    (while (and (not result) (cdr previous))
      (let* ((entry (cadr previous))
             (handler (funcall handler-of entry)))
        (cond
         ((not (casync--handler-active-p handler))
          (setcdr previous (cddr previous)))
         ((and exclude (eq exclude (casync--get handler :flag)))
          (setq previous (cdr previous)))
         (t
          (setq result entry)
          (setcdr previous (cddr previous))))))
    (casync--set ch key (cdr head))
    result))

(defun casync--channel-poll-active-take (ch &optional exclude)
  "Pop the first active taker of CH whose flag differs from EXCLUDE."
  (casync--channel-pop ch :takes #'identity exclude))

(defun casync--channel-poll-active-put (ch &optional exclude)
  "Pop the first active put of CH whose flag differs from EXCLUDE."
  (casync--channel-pop ch :puts #'cdr exclude))

(defun casync--channel-flush-buffer-to-takers (ch)
  "Deliver buffered values of CH to any waiting takers."
  (let ((buf (casync--get ch :buf)))
    (while (and buf
                (> (casync-buffer-count buf) 0)
                (casync--get ch :takes))
      (let ((taker (casync--channel-poll-active-take ch)))
        (when taker
          (casync--handler-commit taker)
          (casync--notify taker (casync-buffer-remove! buf)))))))

(defun casync--channel-fill-buffer-from-puts (ch)
  "Move pending puts of CH into its buffer while room remains."
  (let ((buf (casync--get ch :buf)))
    (while (and buf
                (not (casync-buffer-full-p buf))
                (casync--get ch :puts))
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
    (let ((buf (casync--get ch :buf)))
      (cond
       ((and buf (> (casync-buffer-count buf) 0))
        (casync--handler-commit handler)
        (let ((val (casync-buffer-remove! buf)))
          (casync--channel-fill-buffer-from-puts ch)
          (casync--box val)))
       (t
        (let ((put (casync--channel-poll-active-put ch (casync--get handler :flag))))
          (cond
           (put
            (casync--handler-commit (cdr put))
            (casync--handler-commit handler)
            (casync--notify (cdr put) t)
            (casync--box (car put)))
           ((casync--get ch :closed)
            (casync--handler-commit handler)
            (casync--box nil))
           (enqueue
            (when (casync--handler-blockable handler)
              (casync--set ch :takes
                           (cl-delete-if-not #'casync--handler-active-p
                                             (casync--get ch :takes)))
              (when (>= (length (casync--get ch :takes)) casync--max-queue-size)
                (error "Too many pending takes"))
              (casync--set ch :takes
                           (nconc (casync--get ch :takes) (list handler))))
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
     ((casync--get ch :closed)
      (casync--handler-commit handler)
      (casync--box nil))
     (t
      (let ((buf (casync--get ch :buf)))
        (cond
         ((and buf (not (casync-buffer-full-p buf)))
          (casync--handler-commit handler)
          (casync-buffer-add! buf val)
          (casync--channel-flush-buffer-to-takers ch)
          (casync--box t))
         (t
          (let ((taker (casync--channel-poll-active-take ch (casync--get handler :flag))))
            (cond
             (taker
              (casync--handler-commit taker)
              (casync--handler-commit handler)
              (casync--notify taker val)
              (casync--box t))
             (enqueue
              (when (casync--handler-blockable handler)
                (casync--set ch :puts
                             (cl-delete-if-not
                              (lambda (p) (casync--handler-active-p (cdr p)))
                              (casync--get ch :puts)))
                (when (>= (length (casync--get ch :puts)) casync--max-queue-size)
                  (error "Too many pending puts"))
                (casync--set ch :puts
                             (nconc (casync--get ch :puts) (list (cons val handler)))))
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

(defun casync-take! (ch fn &optional on-caller)
  "Take a value from CH and call FN with it.
When ON-CALLER is non-nil and a value is immediately available, call
FN synchronously; otherwise FN runs on the scheduler."
  (casync--check-function fn)
  (let* ((handler (casync--make-handler (list t) fn t))
         (box (casync--channel-take! ch handler t)))
    (when box
      (let ((val (casync--unbox box)))
        (if on-caller
            (funcall fn val)
          (casync--dispatch (lambda () (funcall fn val))))))
    nil))

(defun casync-put! (ch val &optional fn on-caller)
  "Put VAL on CH and call FN with t on success or nil when CH is closed.
FN defaults to `ignore'.  When ON-CALLER is non-nil and the put
completes immediately, call FN synchronously; otherwise FN runs on the
scheduler."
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
  (unless (casync--get ch :closed)
    (casync--set ch :closed t)
    (let ((buf (casync--get ch :buf))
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
    (let ((on-close (casync--get ch :on-close)))
      (when on-close
        (casync--set ch :on-close nil)
        (funcall on-close))))
  nil)

(defun casync-<!! (ch)
  "Take a value from CH, pumping the scheduler until one arrives."
  (car (casync-alts!! (list ch))))

(defun casync->!! (ch val)
  "Put VAL on CH, pumping the scheduler until the put completes.
Return t on success or nil when CH is closed."
  (car (casync-alts!! (list (list ch val)))))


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
  `(casync--park-result (iter-yield (list :checked :take ,ch))))

(defmacro casync->! (ch val)
  "Park the current go block until VAL is put on CH.
Valid only inside the body of `casync-go'."
  `(casync--park-result (iter-yield (list :checked :put ,ch ,val))))

(defmacro casync-alts! (ops &rest opts)
  "Park the current go block until one of OPS completes.
OPS evaluates to a list whose elements are channels (take operations)
or (CHANNEL VALUE) lists (put operations).  OPTS may include
`:default VALUE' and `:priority t'.  Return (VALUE PORT).
Valid only inside the body of `casync-go'."
  `(casync--park-result (iter-yield (list :checked :alts ,ops (list ,@opts)))))

(defmacro casync--alts-with-op! (ops &rest opts)
  "Internal variant of `casync-alts!' over OPS and OPTS returning (VALUE PORT OP)."
  `(casync--park-result (iter-yield (list :checked :alts-op ,ops (list ,@opts)))))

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
           (cons casync--go-done-tag (progn ,@body))))
      t))))

(defun casync--run-go (machine &optional wrapped)
  "Start go MACHINE and return its result channel.
When WRAPPED is non-nil, expect completion to carry `casync--go-done-tag'."
  (let ((it (funcall machine))
        (result-ch (casync-chan 1)))
    (casync--dispatch (lambda () (casync--go-resume it result-ch nil nil wrapped)))
    result-ch))

(defun casync--deliver-go-result (result-ch value)
  "Deliver VALUE on RESULT-CH and close it."
  (when (not (null value))
    (casync-put! result-ch value #'ignore))
  (casync-close! result-ch))

(defun casync--go-resume (it result-ch value &optional failure wrapped)
  "Resume go iterator IT with VALUE and dispatch its next park request.
RESULT-CH receives its final value.  Signal FAILURE at the park
expression inside IT when non-nil.  When WRAPPED is non-nil, treat an
untagged `iter-end-of-sequence' as an unhandled error."
  (let ((request
         (condition-case err
             (let ((casync--in-go t)
                   (casync--park-failure failure))
               (cons 'request (iter2-next it value)))
           (iter-end-of-sequence
            (let ((final (cdr err)))
              (if (not wrapped)
                  (casync--deliver-go-result result-ch final)
                (if (and (consp final) (eq (car final) casync--go-done-tag))
                    (casync--deliver-go-result result-ch (cdr final))
                  (casync-close! result-ch)
                  (casync--handle-error err))))
            nil)
           (quit
            (casync-close! result-ch)
            (signal (car err) (cdr err)))
           (error
            (casync-close! result-ch)
            (casync--handle-error err)
            nil))))
    (when request
      (let* ((op (cdr request))
             (checked (eq (car-safe op) :checked)))
        (condition-case err
            (casync--go-dispatch-request it result-ch
                                         (if checked (cdr op) op)
                                         wrapped)
          (error
           (casync--dispatch
            (lambda ()
              (if checked
                  (casync--go-resume it result-ch nil err wrapped)
                ;; Former macro expansions have no park-side error check.
                (casync-close! result-ch)
                (casync--handle-error err))))))))))

(defun casync--go-dispatch-request (it result-ch request &optional wrapped)
  "Perform park REQUEST for go iterator IT bound to RESULT-CH.
Pass WRAPPED through to subsequent resumptions."
  (let ((resume (lambda (value) (casync--go-resume it result-ch value nil wrapped))))
    (pcase request
      (`(:take ,ch)
       (casync-take! ch resume))
      (`(:put ,ch ,val)
       (casync-put! ch val resume))
      (`(:alts ,ops ,opts)
       (casync--alts ops opts resume))
      (`(:alts-op ,ops ,opts)
       (casync--alts ops opts resume nil t))
      (_ (error "Unknown park request: %S" request)))))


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
           (key (if takep :takes :puts)))
      (when (casync-channel-p ch)
        (casync--set ch key
                     (cl-delete-if
                      (lambda (entry)
                        (eq flag (casync--get (if takep entry (cdr entry)) :flag)))
                      (casync--get ch key)))))))

(defun casync--check-alts-opts (opts)
  "Validate alt option plist OPTS."
  (unless (casync--finite-list-p opts)
    (error "Alt options must be a proper plist"))
  (let ((rest opts))
    (while rest
      (unless (cdr rest)
        (error "Alt options must contain key-value pairs: %S" opts))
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
        (error "Invalid alt operation: %S" op))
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

(defun casync--alts!! (ops opts &optional return-op)
  "Blocking implementation behind `casync-alts!!' for OPS and OPTS.
When RETURN-OP is non-nil, return (VALUE PORT OP)."
  (casync--check-blocking)
  (let ((got nil)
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
                (casync--pump (lambda () got)))
              result)
          (quit (if result result (signal (car err) (cdr err)))))
      (when (and submitted (car flag))
        (let ((inhibit-quit t))
          (casync--unregister-alts ops flag))))))

(defun casync-alts!! (ops &rest opts)
  "Try alt operations OPS with OPTS, pumping until one completes.
Return (VALUE PORT).  An interrupted wait removes its pending operations.
If the interruption happens after a match, return the committed result."
  (casync--alts!! ops opts nil))

(defun casync--alts-with-op!! (ops &rest opts)
  "Internal variant of `casync-alts!!' over OPS and OPTS returning (VALUE PORT OP)."
  (casync--alts!! ops opts t))

(eval-and-compile

(defun casync--valid-alt-binding-symbol-p (sym)
  "Return non-nil when SYM may appear in `casync-alt!' clause bindings."
  (and (symbolp sym)
       (not (eq sym t))
       (not (keywordp sym))))

(defun casync--build-alt (alts-fn clauses)
  "Build an alt form invoking ALTS-FN over CLAUSES.
Each clause is a port followed by an action (BINDINGS BODY...), or an
option pair `:default DEFAULT' or `:priority PRIORITY'."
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
        (has-default nil)
        (default-form nil)
        (has-priority nil)
        (prio-sym nil)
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
         ((eq head :priority)
          (when has-priority
            (error "Duplicate :priority option in `casync-alt'"))
          (setq has-priority t
                prio-sym (gensym "casync--alt-prio-"))
          (push (list prio-sym action) bindings))
         ((keywordp head)
          (error "Unknown option %S in `casync-alt'" head))
         (t
          (unless (and (consp action) (casync--finite-list-p action))
            (error "Invalid `casync-alt' clause action for %S: expected (BINDINGS BODY...), got %S"
                   head action))
          (let ((bind-list (car action)))
            (unless (and (casync--finite-list-p bind-list)
                         (<= (length bind-list) 2)
                         (cl-every #'casync--valid-alt-binding-symbol-p bind-list))
              (error "Invalid `casync-alt' bindings %S in clause for %S"
                     bind-list head))
            (let ((psym (gensym "casync--alt-p-")))
              (push (list psym head) bindings)
              (push psym ports)
              (let ((vvar (nth 0 bind-list))
                    (cvar (nth 1 bind-list))
                    (body (cdr action)))
                (push `((eq ,op-sym ,psym)
                        (let (,@(when vvar `((,vvar ,val-sym)))
                              ,@(when cvar `((,cvar ,port-sym))))
                          ,@body))
                      conds))))))))
    (when (and (null ports) (not has-default))
      (error "No clauses in `casync-alt'"))
    `(let* (,@(nreverse bindings)
            (,res-sym (,alts-fn (list ,@(nreverse ports))
                                ,@(when has-priority `(:priority ,prio-sym))
                                ,@(when has-default '(:default nil))))
            (,val-sym (nth 0 ,res-sym))
            (,port-sym (nth 1 ,res-sym))
            (,op-sym (nth 2 ,res-sym)))
       (cond ,@(nreverse conds)
             ,@(when has-default
                 `(((eq ,port-sym :default) ,default-form)))))))

(defmacro casync-alt! (&rest clauses)
  "Select among CLAUSES inside a go block.
Each clause is OP followed by (BINDINGS BODY...), `:default EXPR', or
`:priority EXPR'.  OP is a channel for a take, or a (CHANNEL VALUE) list
for a put.  BINDINGS names up to two variables for result and channel."
  (casync--build-alt 'casync--alts-with-op! clauses))

(defmacro casync-alt!! (&rest clauses)
  "Select among CLAUSES, pumping the scheduler until one completes.
Each clause is OP followed by (BINDINGS BODY...), `:default EXPR', or
`:priority EXPR'.  OP is a channel for a take, or a (CHANNEL VALUE) list
for a put.  BINDINGS names up to two variables for result and channel."
  (casync--build-alt 'casync--alts-with-op!! clauses)))


(defcustom casync-timeout-resolution 0.01
  "Granularity in seconds for coalescing timeout channels."
  :type 'number
  :group 'casync)

(defvar casync--timeouts nil
  "Deadline-sorted list of (DEADLINE . CHANNEL) pending timeouts.")

(defvar casync--timeout-timer nil
  "The single Emacs timer scheduled for the soonest pending timeout.")

(defun casync--timeout-insert (entry)
  "Insert (DEADLINE . CHANNEL) ENTRY into `casync--timeouts' in ascending order."
  (let ((deadline (car entry)))
    (if (or (null casync--timeouts)
            (< deadline (caar casync--timeouts)))
        (setq casync--timeouts (cons entry casync--timeouts))
      (let ((prev casync--timeouts))
        (while (and (cdr prev) (<= (caadr prev) deadline))
          (setq prev (cdr prev)))
        (setcdr prev (cons entry (cdr prev)))))))

(defun casync--timeout-reuse (deadline)
  "Return a pending timeout channel coalescing with quantized DEADLINE."
  (let ((min-deadline (- deadline (* casync-timeout-resolution 0.001)))
        (limit (+ deadline (* casync-timeout-resolution 1.001)))
        (rest casync--timeouts)
        (found nil))
    (while (and rest (not found) (<= (caar rest) limit))
      (when (>= (caar rest) min-deadline)
        (setq found (cdar rest)))
      (setq rest (cdr rest)))
    found))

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
  "Return a channel that closes after MSECS milliseconds.
When MSECS is zero or negative, return an already-closed channel.
Nearby deadlines may share a channel.  Closing that channel early
cancels the timer for all its takers."
  (unless (numberp msecs)
    (signal 'wrong-type-argument (list 'numberp msecs)))
  (if (<= msecs 0)
      (let ((ch (casync-chan)))
        (casync-close! ch)
        ch)
    (let* ((res casync-timeout-resolution)
           (raw (+ (float-time) (/ msecs 1000.0)))
           (deadline (if (> res 0)
                         (* (ceiling (/ raw res)) (float res))
                       raw)))
      (or (and (> res 0) (casync--timeout-reuse deadline))
          (let ((ch (casync-chan)))
            (casync--timeout-insert (cons deadline ch))
            (setq casync--external-pending (1+ casync--external-pending))
            (casync--set ch :on-close
                         (lambda ()
                           (let ((entry (rassq ch casync--timeouts)))
                             (when entry
                               (setq casync--timeouts
                                     (delq entry casync--timeouts))
                               (cl-decf casync--external-pending)
                               (casync--timeout-reschedule)))))
            (casync--timeout-reschedule)
            ch)))))


(defun casync-reduced (value)
  "Wrap VALUE to signal early termination of `casync-reduce'."
  (list 'casync--reduced :value value))

(defun casync-reduced-p (object)
  "Return non-nil when OBJECT is an early reduction result."
  (eq (car-safe object) 'casync--reduced))

(defun casync--reduced-value (object)
  "Return the value wrapped by `casync-reduced' OBJECT."
  (casync--get object :value))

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
        (while (and open rest)
          (setq open (casync->! ch (pop rest))))
        (when (and open close)
          (casync-close! ch))))))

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
    (let ((v (casync-<! from)))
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
            (while (and (not (and (casync--get tc :closed)
                                  (casync--get fc :closed)))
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
  "Return a channel of values from CH for which PRED returns non-nil.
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
  "Return a channel of groups of consecutive values from CH with equal (F value).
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

(defun casync--mult-p (object)
  "Return non-nil when OBJECT is a casync mult."
  (eq (car-safe object) 'casync--mult))

(defun casync--check-mult (m)
  "Signal `wrong-type-argument' unless M satisfies `casync--mult-p'."
  (unless (casync--mult-p m)
    (signal 'wrong-type-argument (list 'casync--mult-p m))))

(defun casync-mult (ch)
  "Return a mult that broadcasts every value of CH to its taps."
  (casync--check-channel ch)
  (let ((m (list 'casync--mult :ch ch :taps nil)))
    (casync-go-loop ()
      (let ((v (casync-<! ch)))
        (if (null v)
            (dolist (tap (copy-sequence (casync--get m :taps)))
              (when (cdr tap)
                (casync-close! (car tap))))
          (dolist (tap (copy-sequence (casync--get m :taps)))
            (unless (casync->! (car tap) v)
              (casync-untap m (car tap))))
          (casync-recur))))
    m))

(cl-defun casync-tap (m ch &optional (close t))
  "Add CH as a tap of mult M.  Close CH with M's source unless CLOSE is nil."
  (casync--check-mult m)
  (casync--check-channel ch)
  (casync--set m :taps (cons (cons ch close) (casync--get m :taps)))
  ch)

(defun casync-untap (m ch)
  "Remove CH from the taps of mult M.  Return M."
  (casync--check-mult m)
  (casync--check-channel ch)
  (casync--set m :taps
               (cl-remove ch (casync--get m :taps) :key #'car :test #'eq))
  m)

(defun casync-untap-all (m)
  "Remove all taps from mult M.  Return M."
  (casync--check-mult m)
  (casync--set m :taps nil)
  m)

(defun casync--mix-p (object)
  "Return non-nil when OBJECT is a casync mix."
  (eq (car-safe object) 'casync--mix))

(defun casync--check-mix (m)
  "Signal `wrong-type-argument' unless M satisfies `casync--mix-p'."
  (unless (casync--mix-p m)
    (signal 'wrong-type-argument (list 'casync--mix-p m))))

(defun casync-mix (out)
  "Return a mix that forwards values from its admixed inputs to OUT."
  (casync--check-channel out)
  (let ((m (list 'casync--mix
                 :out out
                 :ins nil
                 :change (casync-chan (casync-sliding-buffer 1)))))
    (casync-go-loop ()
      (unless (casync--get out :closed)
        (let ((ins (casync--get m :ins)))
          (if (null ins)
              (progn (casync-<! (casync--get m :change)) (casync-recur))
            (let* ((res (casync-alts! (cons (casync--get m :change) ins)))
                   (v (nth 0 res))
                   (ch (nth 1 res)))
              (cond
               ((eq ch (casync--get m :change)) (casync-recur))
               ((null v)
                (casync--set m :ins (cl-remove ch (casync--get m :ins) :test #'eq))
                (casync-recur))
               ((casync->! out v)
                (casync-recur))))))))
    m))

(defun casync-admix (m ch)
  "Add input channel CH to mix M.  Return M."
  (casync--check-mix m)
  (casync--check-channel ch)
  (casync--set m :ins (cons ch (casync--get m :ins)))
  (casync-put! (casync--get m :change) t #'ignore)
  m)

(defun casync-unmix (m ch)
  "Remove input channel CH from mix M.  Return M."
  (casync--check-mix m)
  (casync--check-channel ch)
  (casync--set m :ins (cl-remove ch (casync--get m :ins) :test #'eq))
  (casync-put! (casync--get m :change) t #'ignore)
  m)

(defun casync-unmix-all (m)
  "Remove all input channels from mix M.  Return M."
  (casync--check-mix m)
  (casync--set m :ins nil)
  (casync-put! (casync--get m :change) t #'ignore)
  m)

(defun casync--pub-p (object)
  "Return non-nil when OBJECT is a casync pub."
  (eq (car-safe object) 'casync--pub))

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
  (let ((p (list 'casync--pub
                 :ch ch
                 :topic-fn topic-fn
                 :buf-fn buf-fn
                 :mults (make-hash-table :test 'equal))))
    (casync-go
      (unwind-protect
          (let (v)
            (while (setq v (casync-<! ch))
              (let* ((topic (funcall topic-fn v))
                     (entry (gethash topic (casync--get p :mults))))
                (when entry
                  (unless (casync->! (car entry) v)
                    (remhash topic (casync--get p :mults)))))))
        (maphash (lambda (_topic entry) (casync-close! (car entry)))
                 (casync--get p :mults))))
    p))

(cl-defun casync-sub (p topic ch &optional (close t))
  "Subscribe CH to TOPIC of pub P.  Close CH with the source unless CLOSE is nil."
  (casync--check-pub p)
  (casync--check-channel ch)
  (let ((entry (gethash topic (casync--get p :mults))))
    (unless entry
      (let* ((buf-fn (casync--get p :buf-fn))
             (src (casync-chan (when buf-fn (funcall buf-fn topic)))))
        (setq entry (cons src (casync-mult src)))
        (puthash topic entry (casync--get p :mults))))
    (casync-tap (cdr entry) ch close)
    ch))

(defun casync-unsub (p topic ch)
  "Unsubscribe CH from TOPIC of pub P.  Return P."
  (casync--check-pub p)
  (casync--check-channel ch)
  (let* ((mults (casync--get p :mults))
         (entry (gethash topic mults)))
    (when entry
      (casync-untap (cdr entry) ch)
      (when (null (casync--get (cdr entry) :taps))
        (remhash topic mults)
        (casync-close! (car entry)))))
  p)

(cl-defun casync-unsub-all (p &optional (topic nil topic-supplied-p))
  "Unsubscribe all channels from pub P, or only from TOPIC when supplied.
Return P."
  (casync--check-pub p)
  (let ((mults (casync--get p :mults)))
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

(defun casync--thread-call (fn &optional label)
  "Run FN in a child Emacs process and return a channel with its result.
Optional LABEL identifies the caller form in failure diagnostics."
  (casync--check-function fn)
  (let* ((ch (casync-chan 1))
         (context (if label (format " (in casync-thread %s)" label) ""))
         (reading-result nil)
         (result nil)
         (before-procs (process-list))
         (before-bufs (buffer-list))
         (proc (let ((async-prompt-for-password nil)
                     (async-process-noquery-on-exit t))
                 (async-start
                  `(lambda ()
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
         (sentinel (process-sentinel proc)))
    (cl-incf casync--external-pending)
    (casync--set ch :on-close
                 (lambda ()
                   (cl-decf casync--external-pending)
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
Captured lexical values must be printable, and the child runs `emacs -Q'
without inheriting the parent `load-path' unless passed explicitly."
  (declare (indent 0))
  (let ((label (and body
                    (let ((print-level 2)
                          (print-length 3)
                          (print-circle t))
                      (prin1-to-string (car body))))))
    `(casync--thread-call (lambda () ,@body) ,label)))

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
      (if (or (casync--get to :closed)
              (null (casync-<! permits)))
          (casync-close! results)
        (if (casync--get to :closed)
            (casync-close! results)
          (let ((input (casync-<! from)))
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
                  (casync-close! rc))))))))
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
F maps one input to one output.  Return TO."
  (casync--check-function f)
  (casync-pipeline-async
   n to
   (lambda (input rc)
     (casync-go
       (unwind-protect
           (casync->! rc (funcall f input))
         (casync-close! rc))))
   from close))

(defalias 'casync-pipeline-blocking #'casync-pipeline
  "Like `casync-pipeline'.
Offload genuinely blocking or CPU-bound work with `casync-thread' inside F.")

(provide 'casync)

;;; casync.el ends here
