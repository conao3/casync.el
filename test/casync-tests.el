;;; casync-tests.el --- Test definitions for casync  -*- lexical-binding: t; -*-

;; Copyright (C) 2024-2026  Naoya Yamashita

;; Author: Naoya Yamashita <conao3@gmail.com>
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

;; Test definitions for `casync'.


;;; Code:

(require 'cort)
(require 'ert)
(require 'casync)


(defmacro casync-test-fresh (&rest body)
  "Evaluate BODY with a fresh, isolated scheduler state."
  `(let ((casync--run-queue nil)
         (casync--run-queue-tail nil)
         (casync--draining nil)
         (casync--pumping nil)
         (casync--in-go nil)
         (casync--park-failure nil)
         (casync--external-pending 0)
         (casync--timer nil)
         (casync--timeouts nil)
         (casync--timeout-timer nil)
         (casync-error-handler #'casync--default-error-handler))
     (unwind-protect
         (progn ,@body)
       (dolist (entry (copy-sequence casync--timeouts))
         (ignore-errors (casync-close! (cdr entry))))
       (setq casync--timeouts nil
             casync--run-queue nil
             casync--run-queue-tail nil)
       (when (timerp casync--timer)
         (cancel-timer casync--timer)
         (setq casync--timer nil))
       (when (timerp casync--timeout-timer)
         (cancel-timer casync--timeout-timer)
         (setq casync--timeout-timer nil)))))

(defmacro casync-deftest-thunk (name op expect &rest body)
  "Define cort test NAME comparing the result of BODY to EXPECT with OP.
BODY runs inside a lexically-compiled function so that `casync-go'
expands correctly, and with a fresh scheduler state."
  (declare (indent 3))
  (let ((fn (intern (concat "casync-test--" (symbol-name name)))))
    `(progn
       (defun ,fn () (casync-test-fresh ,@body))
       (cort-deftest ,name '((,op (,fn) ,expect))))))


(cort-deftest casync-scheduler/fifo-order
  '((:equal
     (casync-test-fresh
      (let ((log '()))
        (casync--dispatch (lambda () (push 1 log)))
        (casync--dispatch (lambda () (push 2 log)))
        (casync--dispatch (lambda () (push 3 log)))
        (casync--run-pending)
        (nreverse log)))
     '(1 2 3))))

(cort-deftest casync-scheduler/trampoline-nested-dispatch
  '((:equal
     (casync-test-fresh
      (let ((log '()))
        (casync--dispatch
         (lambda ()
           (push 1 log)
           (casync--dispatch (lambda () (push 2 log)))))
        (casync--run-pending)
        (nreverse log)))
     '(1 2))))

(cort-deftest casync-scheduler/error-routed-to-handler
  '((:eq
     (casync-test-fresh
      (let ((captured nil))
        (let ((casync-error-handler (lambda (e) (setq captured e))))
          (casync--dispatch (lambda () (error "Boom")))
          (casync--run-pending))
        (car captured)))
     'error)))

(cort-deftest casync-scheduler/pump-until-done
  '((:eq
     (casync-test-fresh
      (let ((done nil))
        (casync--dispatch (lambda () (setq done t)))
        (casync--pump (lambda () done))
        done))
     t)))

(cort-deftest casync-scheduler/pump-deadlock-errors
  '((:cort-error error
     (casync-test-fresh (casync--pump (lambda () nil))))))

(cort-deftest casync-scheduler/blocking-inside-scheduler-errors
  '((:eq
     (casync-test-fresh
      (let ((captured nil))
        (casync--dispatch
         (lambda ()
           (condition-case _e
               (casync--pump (lambda () t))
             (error (setq captured t)))))
        (casync--run-pending)
        captured))
     t)))


(casync-deftest-thunk casync-scheduler/yields-between-batches :equal '(1 2 t)
  (let ((casync--drain-budget 0)
        (count 0))
    (dotimes (_ 2) (casync--dispatch (lambda () (cl-incf count))))
    (casync--run-pending)
    (let ((first count))
      (casync--pump (lambda () (= count 2)))
      (list first count (null casync--timer)))))

(casync-deftest-thunk casync-scheduler/quit-keeps-other-work :eq t
  (let ((ran nil))
    (casync--dispatch (lambda () (signal 'quit nil)))
    (casync--dispatch (lambda () (setq ran t)))
    (condition-case nil (casync--run-pending) (quit nil))
    (and casync--timer
         (progn (casync--pump (lambda () ran))
                (null casync--timer)))))

(casync-deftest-thunk casync-channel/quit-unregisters-alts
    :equal '(t nil nil :kept nil)
  (let* ((in (casync-chan 1))
         (out (casync-chan))
         (timeout (casync-timeout 10000))
         (timer (run-at-time 0.02 nil (lambda () (signal 'quit nil)))))
    (unwind-protect
        (let ((quit-seen
               (condition-case nil
                   (casync-alts!! (list in (list out :abandoned)) :priority t)
                 (quit t))))
          (list quit-seen (casync--channel-takes in) (casync--channel-puts out)
                (progn (casync-offer! in :kept) (casync-poll! in))
                (casync-poll! out)))
      (cancel-timer timer)
      (casync-close! timeout))))

(casync-deftest-thunk casync-channel/match-before-quit-delivers-take :equal '(t :sent)
  (let ((ch (casync-chan))
        (sent nil))
    (casync--dispatch (lambda ()
                        (setq sent (casync-offer! ch :sent))
                        (signal 'quit nil)))
    (let ((value (condition-case nil (casync-<!! ch) (quit :quit))))
      (casync--run-pending)
      (list sent value))))

(casync-deftest-thunk casync-channel/match-before-quit-confirms-put :equal '(t :sent)
  (let ((ch (casync-chan))
        (value nil))
    (casync--dispatch (lambda ()
                        (setq value (casync-poll! ch))
                        (signal 'quit nil)))
    (let ((sent (condition-case nil (casync->!! ch :sent) (quit :quit))))
      (casync--run-pending)
      (list sent value))))

(casync-deftest-thunk casync-channel/deadlock-unregisters-single-operations :equal '(nil nil)
  (let ((ch (casync-chan)))
    (ignore-errors (casync-<!! ch))
    (ignore-errors (casync->!! ch :abandoned))
    (list (casync--channel-takes ch) (casync--channel-puts ch))))

(casync-deftest-thunk casync-alts/same-channel-cannot-match-itself :equal '(:external nil)
  (let ((ch (casync-chan)))
    (casync--dispatch (lambda () (casync-put! ch :external #'ignore)))
    (let ((winner (casync-alts!! (list ch (list ch :self)) :priority t)))
      (list (car winner) (casync--channel-puts ch)))))

(casync-deftest-thunk casync-alts/invalid-later-operation-clears-earlier-take :eq nil
  (let ((ch (casync-chan)))
    (ignore-errors (casync-alts!! (list ch (list ch nil)) :priority t))
    (casync--channel-takes ch)))

(cort-deftest casync-channel/buffered-put-take
  '((:= (casync-test-fresh
         (let ((c (casync-chan 1)))
           (casync->!! c 42)
           (casync-<!! c)))
        42)))

(cort-deftest casync-channel/take-parks-then-put
  '((:eq (casync-test-fresh
          (let ((c (casync-chan)) (result :none))
            (casync-take! c (lambda (v) (setq result v)))
            (casync->!! c :test-val)
            result))
         :test-val)))

(cort-deftest casync-channel/put-parks-then-take
  '((:eq (casync-test-fresh
          (let ((c (casync-chan)))
            (casync-put! c :v (lambda (_r) nil))
            (casync-<!! c)))
         :v)))

(cort-deftest casync-channel/take-parks-then-buffered-put
  '((:eq (casync-test-fresh
          (let ((c (casync-chan 1)) (result :none))
            (casync-take! c (lambda (v) (setq result v)))
            (casync->!! c :buffered)
            result))
         :buffered)))

(cort-deftest casync-channel/offer-poll
  '((:equal (casync-test-fresh
             (let ((c (casync-chan 2)) (log '()))
               (push (casync-offer! c 1) log)
               (push (casync-offer! c 2) log)
               (push (casync-offer! c 3) log)
               (push (casync-<!! c) log)
               (push (casync-poll! c) log)
               (push (casync-poll! c) log)
               (nreverse log)))
            '(t t nil 1 2 nil))
    (:equal (casync-test-fresh
             (let ((c (casync-chan)) (log '()))
               (push (casync-offer! c 1) log)
               (push (casync-poll! c) log)
               (nreverse log)))
            '(nil nil))))

(cort-deftest casync-channel/put-nil-rejected
  '((:cort-error error
     (casync-test-fresh (casync->!! (casync-chan 1) nil)))))

(cort-deftest casync-channel/pending-put-limit
  '((:cort-error error
     (casync-test-fresh
      (let ((c (casync-chan)))
        (dotimes (_ 1024) (casync-put! c 1 #'ignore))
        (casync-put! c 42 #'ignore))))
    (:= (casync-test-fresh
         (let ((c (casync-chan)))
           (dotimes (x 1024) (casync-put! c x #'ignore))
           (ignore-errors (casync-put! c 9999 #'ignore))
           (casync-<!! c)))
        0)))

(cort-deftest casync-channel/close-drains-buffer-then-nil
  '((:equal (casync-test-fresh
             (let ((c (casync-chan 2)) (log '()))
               (casync->!! c :a)
               (casync->!! c :b)
               (casync-close! c)
               (push (casync-<!! c) log)
               (push (casync-<!! c) log)
               (push (casync-<!! c) log)
               (push (casync-<!! c) log)
               (nreverse log)))
            '(:a :b nil nil))))

(casync-deftest-thunk casync-channel/close-preserves-parked-put-fifo
    :equal '(nil :pending :a :b :c nil (t t))
  (let ((ch (casync-chan 1))
        (log nil))
    (casync-offer! ch :a)
    (casync-put! ch :b (lambda (ok) (push ok log)))
    (casync-put! ch :c (lambda (ok) (push ok log)))
    (casync-close! ch)
    (list (casync-offer! ch :late)
          (if log :notified :pending)
          (casync-<!! ch) (casync-<!! ch) (casync-<!! ch) (casync-<!! ch)
          (nreverse log))))

(cort-deftest casync-channel/put-on-closed-returns-false
  '((:eq (casync-test-fresh
          (let ((c (casync-chan)))
            (casync-close! c)
            (casync->!! c :x)))
         nil)))

(cort-deftest casync-channel/close-releases-pending-takers
  '((:eq (casync-test-fresh
          (let ((c (casync-chan)) (result :none))
            (casync-take! c (lambda (v) (setq result v)))
            (casync-close! c)
            (casync--pump (lambda () (not (eq result :none))))
            result))
         nil)))


(casync-deftest-thunk casync-go/returns-value := 10
  (let ((c (casync-chan 1)))
    (casync->!! c 10)
    (casync-<!! (casync-go (casync-<! c)))))

(casync-deftest-thunk casync-go/writes-work := 11
  (casync-<!! (casync-go
               (let ((c (casync-chan 1)))
                 (casync->! c 11)
                 (casync-<! c)))))

(casync-deftest-thunk casync-go/nil-result :eq nil
  (casync-<!! (casync-go nil)))

(casync-deftest-thunk casync-go/take-in-let-binding := 42
  (let ((c (casync-chan 1)))
    (casync->!! c 42)
    (casync-<!! (casync-go (let ((x (casync-<! c))) x)))))

(casync-deftest-thunk casync-go/park-across-if :eq :yes
  (let ((c (casync-chan 1)))
    (casync->!! c t)
    (casync-<!! (casync-go (if (casync-<! c) :yes :no)))))

(casync-deftest-thunk casync-go/park-across-while :equal '(1 2 3)
  (let ((c (casync-chan 5)))
    (dolist (x '(1 2 3)) (casync->!! c x))
    (casync-close! c)
    (casync-<!! (casync-go
                 (let ((acc nil) (v nil))
                   (while (setq v (casync-<! c))
                     (push v acc))
                   (nreverse acc))))))

(casync-deftest-thunk casync-go/park-across-condition-case := 42
  (let ((c (casync-chan 1)))
    (casync->!! c 42)
    (casync-<!! (casync-go
                 (condition-case _e (casync-<! c) (error :err))))))

(casync-deftest-thunk casync-go/nests := 23
  (casync-<!! (casync-<!! (casync-go (casync-go 23)))))

(casync-deftest-thunk casync-go/body-error-routed-to-handler :eq 'error
  (let ((captured nil))
    (let ((casync-error-handler (lambda (e) (setq captured e))))
      (casync-go (error "Boom"))
      (casync--pump (lambda () captured)))
    (car captured)))

(casync-deftest-thunk casync-go/body-error-closes-result :eq nil
  (let ((casync-error-handler #'ignore))
    (casync-<!! (casync-go (error "Boom")))))

(casync-deftest-thunk casync-go/blocking-take-inside-go-errors :eq 'error
  (let ((captured nil))
    (let ((casync-error-handler (lambda (e) (setq captured (car e)))))
      (casync-go (casync-<!! (casync-chan)))
      (casync--pump (lambda () captured)))
    captured))

(cort-deftest casync-go/nested-lambda-park-errors
  '((:cort-error error
     (eval '(casync-go (mapcar (lambda (_x) (casync-<! (casync-chan))) '(1))) t))
    (:cort-error error
     (eval '(casync-go (lambda () (casync-<! (casync-chan)))) t))))

(casync-deftest-thunk casync-go/nested-go-inside-lambda-allowed :equal '(:a :b)
  (let ((c1 (casync-test--ident :a))
        (c2 (casync-test--ident :b)))
    (let ((chs (casync-<!!
                (casync-go
                  (mapcar (lambda (c) (casync-go (casync-<! c)))
                          (list c1 c2))))))
      (mapcar #'casync-<!! chs))))

(casync-deftest-thunk casync-go/user-iter-end-of-sequence-routed-to-error-handler
    :equal '(nil iter-end-of-sequence nil iter-end-of-sequence)
  (let ((errors nil))
    (let ((casync-error-handler (lambda (e) (push (car e) errors))))
      (let ((r1 (casync-<!!
                 (casync-go
                   (iter-next (funcall (iter2-lambda () nil))))))
            (r2 (casync-<!!
                 (casync-go
                   (signal 'iter-end-of-sequence :spoof)))))
        (setq errors (nreverse errors))
        (list r1 (nth 0 errors) r2 (nth 1 errors))))))

(casync-deftest-thunk casync-promise-chan/fulfills-pending-takers :equal '(:val :val)
  (let ((c (casync-promise-chan)) (r1 :none) (r2 :none))
    (casync-take! c (lambda (v) (setq r1 v)))
    (casync-take! c (lambda (v) (setq r2 v)))
    (casync->!! c :val)
    (list r1 r2)))

(casync-deftest-thunk casync-promise-chan/later-puts-dropped :eq :val
  (let ((c (casync-promise-chan)))
    (casync->!! c :val)
    (casync->!! c :LOST)
    (casync-<!! c)))

(casync-deftest-thunk casync-promise-chan/takes-keep-returning-value :equal '(:val :val :val)
  (let ((c (casync-promise-chan)))
    (casync->!! c :val)
    (list (casync-<!! c) (casync-<!! c) (casync-<!! c))))

(casync-deftest-thunk casync-promise-chan/close-after-value-keeps-value :equal '(:val :val)
  (let ((c (casync-promise-chan)))
    (casync->!! c :val)
    (casync-close! c)
    (list (casync-<!! c) (casync-<!! c))))

(casync-deftest-thunk casync-promise-chan/close-before-value-pending-takers-nil :equal '(nil nil)
  (let ((c (casync-promise-chan)) (r1 :none) (r2 :none))
    (casync-take! c (lambda (v) (setq r1 v)))
    (casync-take! c (lambda (v) (setq r2 v)))
    (casync-close! c)
    (casync--pump (lambda () (and (not (eq r1 :none)) (not (eq r2 :none)))))
    (list r1 r2)))

(casync-deftest-thunk casync-promise-chan/close-before-value-takes-nil :eq nil
  (let ((c (casync-promise-chan)))
    (casync-close! c)
    (casync-<!! c)))


(casync-deftest-thunk casync-promise-chan/put-status-and-first-value
    :equal '(t t nil :first :first)
  (let ((ch (casync-promise-chan)))
    (list (casync-offer! ch :first)
          (casync->!! ch :ignored)
          (progn (casync-close! ch) (casync-offer! ch :closed))
          (casync-poll! ch)
          (casync-<!! ch))))

(casync-deftest-thunk casync-go-loop/accumulate :equal '(1 2 3)
  (let ((c (casync-chan 5)))
    (dolist (x '(1 2 3)) (casync->!! c x))
    (casync-close! c)
    (casync-<!! (casync-go-loop ((acc nil))
                  (let ((v (casync-<! c)))
                    (if v
                        (casync-recur (cons v acc))
                      (nreverse acc)))))))


(defun casync-test--ident (v)
  "Return a fresh channel already holding value V."
  (let ((c (casync-chan 1)))
    (casync-put! c v #'ignore)
    c))

(casync-deftest-thunk casync-alts/take := 42
  (let ((c (casync-chan 1)))
    (casync->!! c 42)
    (nth 0 (casync-<!! (casync-go (casync-alts! (list c)))))))

(casync-deftest-thunk casync-alts/returns-port :eq t
  (let ((c (casync-chan 1)))
    (casync->!! c 42)
    (let ((res (casync-<!! (casync-go (casync-alts! (list c))))))
      (eq (nth 1 res) c))))

(casync-deftest-thunk casync-alts/default :equal '(42 :default)
  (casync-<!! (casync-go (casync-alts! (list (casync-chan 1)) :default 42))))

(casync-deftest-thunk casync-alts/priority-prefers-first-ready
    :equal '(:first t :second)
  (let* ((first (casync-test--ident :first))
         (second (casync-test--ident :second))
         (result (casync-alts!! (list first second) :priority t)))
    (list (car result) (eq (cadr result) first) (casync-poll! second))))

(casync-deftest-thunk casync-alts/nil-default-does-not-register
    :equal '((nil :default) nil nil)
  (let* ((take (casync-chan))
         (put (casync-chan))
         (result (casync-<!!
                  (casync-go
                    (casync-alts! (list take (list put :x))
                                  :priority t :default nil)))))
    (list result (casync--channel-takes take) (casync--channel-puts put))))

(casync-deftest-thunk casync-alts/invalid-shapes-do-not-consume-ready-value
    :equal '(t t t :ready)
  (let ((ch (casync-test--ident :ready)))
    (list (condition-case nil
              (casync-alts!! (list ch (list ch :bad :extra)) :priority t)
            (error t))
          (condition-case nil
              (casync-alts!! (list ch (list ch nil)) :priority t)
            (error t))
          (condition-case nil
              (casync-alts!! (cons ch :improper) :priority t)
            (error t))
          (casync-poll! ch))))

(casync-deftest-thunk casync-alts/park-failure-removes-only-its-registrations
    :equal '(t nil t :kept)
  (let ((casync--max-queue-size 1)
        (first (casync-chan))
        (busy (casync-chan))
        (value nil))
    (casync-take! busy (lambda (v) (setq value v)))
    (let ((failed (condition-case nil
                      (casync-alts!! (list first busy) :priority t)
                    (error t))))
      (list failed (casync--channel-takes first)
            (casync->!! busy :kept) value))))

(casync-deftest-thunk casync-alts/winner-clears-losing-handlers-before-resume
    :equal '(t nil nil nil (:winner t))
  (let* ((win (casync-chan))
         (take (casync-chan))
         (put (casync-chan))
         (out (casync-go
                (let ((result (casync-alts! (list take (list put :loser) win))))
                  (list (car result) (eq (cadr result) win))))))
    (casync--pump (lambda () (casync--channel-takes win)))
    (list (casync-offer! win :winner)
          (casync--channel-takes take)
          (casync--channel-puts put)
          (casync-poll! out)
          (casync-<!! out))))

(casync-deftest-thunk casync-alts/random-checks-all
    :equal '(:one :one :two :two :three :three)
  (let (winners)
    (dotimes (first 3)
      (dotimes (second 2)
        (let ((draws (list first second 0))
              (ports (mapcar #'casync-test--ident '(:one :two :three))))
          (cl-letf (((symbol-function 'random)
                     (lambda (limit)
                       (unless (= limit (length draws)) (error "Unexpected bound"))
                       (pop draws))))
            (push (car (casync-alts!! ports)) winners))
          (when draws (error "Incomplete shuffle")))))
    (nreverse winners)))

(casync-deftest-thunk casync-alts/put-on-closed-no-error :eq :ok
  (let ((open (casync-chan)) (closed (casync-chan)))
    (casync-close! closed)
    (dotimes (_ 1500)
      (casync-alts!! (list open (list closed t)) :priority t))
    :ok))

(cort-deftest casync-alts/put-nil-invalid
  '((:cort-error error
     (casync-test-fresh
      (casync-alts!! (list (casync-chan) (list (casync-chan) nil)))))))

(casync-deftest-thunk casync-alt/take-clause :equal '(42 :foo)
  (let ((c (casync-chan 1)))
    (casync->!! c 42)
    (casync-<!! (casync-go (casync-alt! c ((v) (list v :foo)))))))

(casync-deftest-thunk casync-alt/default := 42
  (casync-<!! (casync-go (casync-alt! (casync-chan) ((v) :failed) :default 42))))


(casync-deftest-thunk casync-alt/blocking-put-selects-correct-clause
    :equal '((t t) :sent)
  (let ((ch (casync-chan 1)))
    (list (casync-alt!!
           ch (() :wrong-clause)
           (list ch :sent) ((value port) (list value (eq port ch))))
          (casync-poll! ch))))

(casync-deftest-thunk casync-alt/parking-put-selects-correct-clause
    :equal '((t t) :sent)
  (let ((ch (casync-chan 1)))
    (list (casync-<!!
           (casync-go
            (casync-alt!
             ch (() :wrong-clause)
             (list ch :sent) ((value port) (list value (eq port ch))))))
          (casync-poll! ch))))

(casync-deftest-thunk casync-alt/default-is-lazy :equal '(:ready :fallback)
  (let ((ch (casync-chan 1)))
    (casync-offer! ch :ready)
    (list (casync-alt!! ch ((value) value) :default (error "Unexpected default"))
          (casync-alt!! ch ((value) value) :default :fallback))))

(casync-deftest-thunk casync-timeout/returns-nil :eq nil
  (casync-<!! (casync-timeout 20)))

(casync-deftest-thunk casync-timeout/interval :eq t
  (let ((start (float-time)))
    (casync-<!! (casync-timeout 100))
    (>= (- (float-time) start) 0.08)))

(casync-deftest-thunk casync-timeout/cancel-reschedules-the-remaining-deadline
    :equal '((1 t t t) 0 nil nil)
  (let* ((first (casync-timeout 10000))
         (last (casync-timeout 20000))
         (timer casync--timeout-timer)
         (state nil))
    (unwind-protect
        (progn
          (casync-close! first)
          (casync-close! first)
          (setq state (list casync--external-pending
                            (eq (cdar casync--timeouts) last)
                            (not (memq timer timer-list))
                            (not (null (memq casync--timeout-timer timer-list))))))
      (casync-close! first)
      (casync-close! last))
    (list state casync--external-pending casync--timeout-timer casync--timeouts)))

(casync-deftest-thunk casync-timeout/ordering :equal '(3 1 2 0)
  (let ((order nil)
        (t0 (casync-timeout 400))
        (t1 (casync-timeout 300))
        (t2 (casync-timeout 350))
        (t3 (casync-timeout 250)))
    (casync-go (casync-<! t0) (push 0 order))
    (casync-go (casync-<! t1) (push 1 order))
    (casync-go (casync-<! t2) (push 2 order))
    (casync-go (casync-<! t3) (push 3 order))
    (casync--pump (lambda () (= (length order) 4)))
    (nreverse order)))


(casync-deftest-thunk casync-ops/to-chan-into :equal '(0 1 2 3 4 5 6 7 8 9)
  (casync-<!! (casync-into nil (casync-to-chan! (number-sequence 0 9)))))

(casync-deftest-thunk casync-ops/onto-chan :equal '(0 1 2 3 4)
  (let ((ch (casync-chan 10)))
    (casync-onto-chan! ch (number-sequence 0 4))
    (casync-<!! (casync-into nil ch))))

(casync-deftest-thunk casync-ops/pipe :equal '(1 2 3 4 5)
  (let ((out (casync-chan)))
    (casync-pipe (casync-to-chan! '(1 2 3 4 5)) out)
    (casync-<!! (casync-into nil out))))

(casync-deftest-thunk casync-ops/reduce-sum := 45
  (casync-<!! (casync-reduce #'+ 0 (casync-to-chan! (number-sequence 0 9)))))

(casync-deftest-thunk casync-ops/reduce-empty := 0
  (casync-<!! (casync-reduce #'+ 0 (casync-to-chan! nil))))

(casync-deftest-thunk casync-ops/reduce-reduced :eq :foo
  (casync-<!! (casync-reduce (lambda (acc x) (if (= x 2) (casync-reduced :foo) acc))
                             0 (casync-to-chan! (number-sequence 0 9)))))

(casync-deftest-thunk casync-ops/take :equal '(0 1 2)
  (casync-<!! (casync-into nil (casync-take 3 (casync-to-chan! (number-sequence 0 9))))))

(casync-deftest-thunk casync-ops/merge :equal '(0 0 0 0 1 1 1 1 2 2 2 2 3 3 3 3)
  (sort (casync-<!! (casync-into nil
                                 (casync-merge
                                  (list (casync-to-chan! '(0 1 2 3))
                                        (casync-to-chan! '(0 1 2 3))
                                        (casync-to-chan! '(0 1 2 3))
                                        (casync-to-chan! '(0 1 2 3))))))
        #'<))

(casync-deftest-thunk casync-ops/split :equal '((2 4 6) (1 3 5))
  (let ((parts (casync-split (lambda (x) (= 0 (% x 2)))
                             (casync-to-chan! '(1 2 3 4 5 6)) 8 8)))
    (list (casync-<!! (casync-into nil (nth 0 parts)))
          (casync-<!! (casync-into nil (nth 1 parts))))))

(casync-deftest-thunk casync-ops/unique :equal '(1 2 3 4)
  (casync-<!! (casync-into nil (casync-unique (casync-to-chan! '(1 1 2 2 3 3 3 3 4))))))

(casync-deftest-thunk casync-ops/unique-treats-all-symbols-as-input
    :equal '(casync--none :other casync--none)
  (casync-<!! (casync-into nil
                           (casync-unique
                            (casync-to-chan!
                             '(casync--none casync--none :other casync--none))))))

(casync-deftest-thunk casync-ops/keep-transforms-non-nil-results
    :equal '(0 4 8)
  (let ((in (casync-to-chan! '(0 1 2 3 4 5))))
    (casync-<!!
     (casync-into nil (casync-keep (lambda (x) (and (cl-evenp x) (* 2 x))) in 2)))))

(casync-deftest-thunk casync-ops/filter-preserves-input-values-and-order
    :equal '(3 1 3)
  (let ((in (casync-to-chan! '(3 2 1 3 4))))
    (casync-<!! (casync-into nil (casync-filter #'cl-oddp in)))))

(casync-deftest-thunk casync-ops/filter-all-discarded-closes-output :eq nil
  (casync-<!! (casync-filter #'ignore (casync-to-chan! '(1 2 3)))))

(casync-deftest-thunk casync-ops/keep-error-closes-and-reports
    :equal '((1) ("Bad input"))
  (let* ((log nil)
         (casync-error-handler (lambda (err) (push (error-message-string err) log)))
         (in (casync-to-chan! '(1 :error) 2))
         (out (casync-keep (lambda (x) (if (eq x :error) (error "Bad input") x)) in)))
    (list (casync-<!! (casync-into nil out)) log)))

(casync-deftest-thunk casync-ops/partition :equal '((1 2) (2 3))
  (casync-<!! (casync-into nil (casync-partition 2 (casync-to-chan! '(1 2 2 3))))))

(casync-deftest-thunk casync-ops/partition-by :equal '(("a" "b") (1 :2 3) ("c"))
  (casync-<!! (casync-into nil
                           (casync-partition-by
                            #'stringp (casync-to-chan! '("a" "b" 1 :2 3 "c"))))))

(casync-deftest-thunk casync-ops/partition-by-treats-all-symbols-as-keys
    :equal '((casync--none casync--none) (:other) (casync--none))
  (casync-<!! (casync-into nil
                           (casync-partition-by
                            #'identity
                            (casync-to-chan!
                             '(casync--none casync--none :other casync--none))))))

(casync-deftest-thunk casync-ops/mult :equal '((0 1 2 3) (0 1 2 3))
  (let ((a (casync-chan 4)) (b (casync-chan 4)) (src (casync-chan)))
    (let ((m (casync-mult src)))
      (casync-tap m a)
      (casync-tap m b)
      (casync-pipe (casync-to-chan! '(0 1 2 3)) src)
      (list (casync-<!! (casync-into nil a))
            (casync-<!! (casync-into nil b))))))

(casync-deftest-thunk casync-ops/mult-leaves-opted-out-tap-open
    :equal '((:one) :one t :after)
  (let* ((src (casync-to-chan! '(:one)))
         (mult (casync-mult src))
         (close (casync-tap mult (casync-chan 1)))
         (keep (casync-tap mult (casync-chan 1) nil)))
    (list (casync-<!! (casync-into nil close))
          (casync-<!! keep)
          (casync-offer! keep :after)
          (casync-<!! keep))))

(casync-deftest-thunk casync-ops/mix :equal '(1 2 3 4 5 6)
  (let* ((out (casync-chan)) (mx (casync-mix out)))
    (casync-admix mx (casync-to-chan! '(1 2 3)))
    (casync-admix mx (casync-to-chan! '(4 5 6)))
    (sort (casync-<!! (casync-into nil (casync-take 6 out))) #'<)))

(casync-deftest-thunk casync-ops/pub-sub
    :equal '((1 2 3) (1 2 3) ("a" "b" "c") ("a" "b" "c"))
  (let* ((a-ints (casync-chan 5)) (b-ints (casync-chan 5))
         (a-strs (casync-chan 5)) (b-strs (casync-chan 5))
         (src (casync-chan))
         (p (casync-pub src (lambda (x) (if (stringp x) :string :int)))))
    (casync-sub p :string a-strs)
    (casync-sub p :string b-strs)
    (casync-sub p :int a-ints)
    (casync-sub p :int b-ints)
    (casync-pipe (casync-to-chan! '(1 "a" 2 "b" 3 "c")) src)
    (list (casync-<!! (casync-into nil a-ints))
          (casync-<!! (casync-into nil b-ints))
          (casync-<!! (casync-into nil a-strs))
          (casync-<!! (casync-into nil b-strs)))))


(casync-deftest-thunk casync-thread/computes := 42
  (casync-<!! (casync-thread (+ 2 40))))

(casync-deftest-thunk casync-thread/in-go := 30
  (casync-<!! (casync-go (+ 10 (casync-<! (casync-thread (* 4 5)))))))

(casync-deftest-thunk casync-process/sentinel-can-complete-blocking-take :eq :done
  (let* ((ch (casync-chan 1))
         (proc (make-process
                :name "casync-external" :command '("sh" "-c" "sleep 0.05")
                :noquery t
                :sentinel (lambda (p _)
                            (when (eq (process-status p) 'exit)
                              (casync-offer! ch :done))))))
    (unwind-protect (casync-<!! ch)
      (delete-process proc))))

(casync-deftest-thunk casync-go/park-error-reaches-body-handler :eq :caught
  (let ((ch (casync-chan)))
    (casync-<!!
     (casync-go
      (condition-case nil
          (casync->! ch nil)
        (error :caught))))))

(casync-deftest-thunk casync-go/park-errors-can-recover-and-park-again
    :equal '(:caught :kept)
  (let ((ch (casync-test--ident :kept)))
    (casync-<!!
     (casync-go
       (unwind-protect
           (condition-case nil
               (casync-alts! (list ch (list ch nil)) :priority t)
             (error
              (list (condition-case nil
                        (casync-<! 'invalid-channel)
                      (wrong-type-argument :caught))
                    (casync-<! ch))))
         (casync-close! ch))))))

(casync-deftest-thunk casync-timeout/close-releases-timer :equal '(0 nil nil)
  (casync-close! (casync-timeout 10000))
  (list casync--external-pending casync--timeout-timer casync--timeouts))

(casync-deftest-thunk casync-thread/failures-close-results :equal '(nil nil 2 0)
  (let* ((errors nil)
         (casync-error-handler (lambda (err) (push err errors)))
         (failed (casync-thread (error "Child body failed")))
         (exited (casync-thread (kill-emacs 3)))
         (results (list (casync-<!! failed) (casync-<!! exited))))
    (casync--pump (lambda () (= (length errors) 2)) 1)
    (append results (list (length errors) casync--external-pending))))

(casync-deftest-thunk casync-thread/exit-without-result-rejects-printed-output
    :equal '(nil error 0)
  (let* ((failure nil)
         (casync-error-handler (lambda (err) (setq failure err)))
         (ch (casync-thread (prin1 :noise) (kill-emacs 0)))
         (value (casync-<!! ch)))
    (casync--pump (lambda () failure) 1)
    (list value (car failure) casync--external-pending)))

(casync-deftest-thunk casync-thread/close-cancels-only-its-worker :equal '(42 0 t)
  (let ((existing (process-list))
        (cancel (casync-thread (sleep-for 10) :late))
        (keep (casync-thread 42)))
    (casync-close! cancel)
    (let ((result (casync-<!! keep)))
      (list result casync--external-pending
            (not (cl-some (lambda (p) (and (not (memq p existing))
                                          (process-live-p p)))
                          (process-list)))))))

(casync-deftest-thunk casync-pipeline-async/respects-parallelism :equal '(2 (1 2 3))
  (let ((out (casync-chan))
        (in (casync-to-chan! '(1 2 3)))
        (started nil))
    (casync-pipeline-async 2 out (lambda (value ch) (push (cons value ch) started)) in)
    (casync--pump (lambda () (and started (null casync--run-queue))))
    (let ((count (length started))
          (first-jobs started))
      (dolist (job first-jobs)
        (casync-offer! (cdr job) (car job))
        (casync-close! (cdr job)))
      (let ((result (casync-into nil out)))
        (casync--pump (lambda () (= (length started) 3)))
        (unless (memq (car started) first-jobs)
          (casync-offer! (cdar started) (caar started))
          (casync-close! (cdar started)))
        (list count (casync-<!! result))))))

(casync-deftest-thunk casync-pipeline/map-error-drains-other-inputs :equal '((2) 1)
  (let ((errors nil)
        (out (casync-chan)))
    (let ((casync-error-handler (lambda (err) (push err errors))))
      (casync-pipeline
       1 out (lambda (x) (if (= x 1) (error "Bad input") x))
       (casync-to-chan! '(1 2)))
      (list (casync-<!! (casync-into nil out)) (length errors)))))

(casync-deftest-thunk casync-pipeline-async/inc :equal '(1 2 3 4 5)
  (let ((to (casync-chan)) (from (casync-to-chan! (number-sequence 0 4))))
    (casync-pipeline-async
     2 to
     (lambda (v ch) (casync-go (casync->! ch (1+ v)) (casync-close! ch)))
     from)
    (casync-<!! (casync-into nil to))))

(casync-deftest-thunk casync-pipeline-async/multiplier :equal '(0 0 1 0 1 2 0 1 2 3)
  (let ((to (casync-chan)) (from (casync-to-chan! (number-sequence 1 4))))
    (casync-pipeline-async
     2 to
     (lambda (v ch) (casync-go (dotimes (i v) (casync->! ch i)) (casync-close! ch)))
     from)
    (casync-<!! (casync-into nil to))))

(casync-deftest-thunk casync-pipeline/map :equal '(1 2 3 4 5)
  (let ((to (casync-chan)) (from (casync-to-chan! (number-sequence 0 4))))
    (casync-pipeline 2 to #'1+ from)
    (casync-<!! (casync-into nil to))))

(casync-deftest-thunk casync-pipeline/sizes :eq t
  (let ((ok t))
    (dolist (spec '((1 . 0) (1 . 10) (10 . 10) (20 . 10)))
      (let* ((n (car spec)) (size (cdr spec))
             (input (number-sequence 0 (1- size)))
             (to (casync-chan))
             (out (casync-<!! (casync-into nil
                                           (progn (casync-pipeline n to #'identity
                                                                   (casync-to-chan! input))
                                                  to)))))
        (unless (equal out input) (setq ok nil))))
    ok))

(casync-deftest-thunk casync-exceptions/put-callback :eq 'error
  (let ((captured nil) (c (casync-chan)))
    (let ((casync-error-handler (lambda (e) (setq captured (car e)))))
      (casync-put! c :foo (lambda (_) (error "Boom")))
      (casync-take! c #'ignore)
      (casync--pump (lambda () captured)))
    captured))

(casync-deftest-thunk casync-exceptions/take-callback :eq 'error
  (let ((captured nil) (c (casync-chan)))
    (let ((casync-error-handler (lambda (e) (setq captured (car e)))))
      (casync-take! c (lambda (_) (error "Boom")))
      (casync-put! c :foo #'ignore)
      (casync--pump (lambda () captured)))
    captured))


(cort-deftest casync-go/park-outside-go-errors
  '((:cort-error error
     (casync-<! (casync-chan)))))

(cort-deftest casync-go/park-in-cleanup-rejected
  '((:cort-error error
     (eval '(casync-go
             (unwind-protect (casync-<! (casync-chan))
               (casync-<! (casync-chan))))
           t))))


(cort-deftest casync-buffer/fixed
  '((:equal
     (let ((b (casync-buffer 2)) (log '()))
       (push (casync-buffer-count b) log)
       (casync-buffer-add! b :1)
       (push (casync-buffer-count b) log)
       (casync-buffer-add! b :2)
       (push (casync-buffer-count b) log)
       (push (casync-buffer-remove! b) log)
       (push (casync-buffer-full-p b) log)
       (push (casync-buffer-count b) log)
       (push (casync-buffer-remove! b) log)
       (push (casync-buffer-count b) log)
       (nreverse log))
     '(0 1 2 :1 nil 1 :2 0))
    (:eq (casync-unblocking-buffer-p (casync-buffer 1)) nil)))

(cort-deftest casync-buffer/fixed-remove-empty-errors
  '((:cort-error error
     (casync-buffer-remove! (casync-buffer 2)))))

(cort-deftest casync-buffer/dropping
  '((:equal
     (let ((b (casync-dropping-buffer 2)) (log '()))
       (push (casync-buffer-count b) log)
       (casync-buffer-add! b :1)
       (push (casync-buffer-count b) log)
       (casync-buffer-add! b :2)
       (push (casync-buffer-count b) log)
       (push (casync-buffer-full-p b) log)
       (casync-buffer-add! b :3)
       (push (casync-buffer-count b) log)
       (push (casync-buffer-remove! b) log)
       (push (casync-buffer-count b) log)
       (push (casync-buffer-remove! b) log)
       (push (casync-buffer-count b) log)
       (nreverse log))
     '(0 1 2 nil 2 :1 1 :2 0))
    (:eq (casync-unblocking-buffer-p (casync-dropping-buffer 1)) t)))

(cort-deftest casync-buffer/sliding
  '((:equal
     (let ((b (casync-sliding-buffer 2)) (log '()))
       (push (casync-buffer-count b) log)
       (casync-buffer-add! b :1)
       (push (casync-buffer-count b) log)
       (casync-buffer-add! b :2)
       (push (casync-buffer-count b) log)
       (push (casync-buffer-full-p b) log)
       (casync-buffer-add! b :3)
       (push (casync-buffer-count b) log)
       (push (casync-buffer-remove! b) log)
       (push (casync-buffer-count b) log)
       (push (casync-buffer-remove! b) log)
       (push (casync-buffer-count b) log)
       (nreverse log))
     '(0 1 2 nil 2 :2 1 :3 0))
    (:eq (casync-unblocking-buffer-p (casync-sliding-buffer 1)) t)))

(cort-deftest casync-buffer/promise
  '((:equal
     (let ((b (casync-promise-buffer)) (log '()))
       (push (casync-buffer-count b) log)
       (casync-buffer-add! b :1)
       (push (casync-buffer-count b) log)
       (casync-buffer-add! b :2)
       (push (casync-buffer-count b) log)
       (push (casync-buffer-full-p b) log)
       (casync-buffer-add! b :3)
       (push (casync-buffer-count b) log)
       (push (casync-buffer-remove! b) log)
       (push (casync-buffer-count b) log)
       (push (casync-buffer-remove! b) log)
       (push (casync-buffer-close! b) log)
       (push (casync-buffer-remove! b) log)
       (nreverse log))
     '(0 1 1 nil 1 :1 1 :1 nil :1))
    (:eq (casync-unblocking-buffer-p (casync-promise-buffer)) t)))


(casync-deftest-thunk casync-scheduler/test-fresh-cleans-timers-and-state
    :equal '(0 0 t)
  (casync-test-fresh
   (setq casync-error-handler #'ignore)
   (let ((tm (casync-timeout 10000)))
     (casync-go (casync-<! tm))
     (casync--dispatch #'ignore)))
  (list (cl-count-if (lambda (tm) (eq (timer--function tm) #'casync--drain-timer))
                     timer-list)
        (cl-count-if (lambda (tm) (eq (timer--function tm) #'casync--timeout-fire))
                     timer-list)
        (eq casync-error-handler #'casync--default-error-handler)))


(casync-deftest-thunk casync-scheduler/error-handler-failure-isolated
    :equal '(t (2 3))
  (let ((casync-error-handler (lambda (_e) (error "Handler failed")))
        (ran-after nil)
        (out (casync-chan)))
    (casync--dispatch (lambda () (error "First failure")))
    (casync--dispatch (lambda () (setq ran-after t)))
    (casync-test--settle)
    (casync-pipeline-async
     1 out
     (lambda (x rc)
       (when (= x 1)
         (error "Sync af failure"))
       (casync-offer! rc x)
       (casync-close! rc))
     (casync-to-chan! '(1 2 3)))
    (list ran-after (casync-<!! (casync-into nil out)))))

(casync-deftest-thunk casync-alts/blocking-ready-returns-without-draining-unrelated-queue
    :equal '(:ready 0 100)
  (let ((ch (casync-test--ident :ready))
        (ran 0))
    (dotimes (_ 100)
      (casync--dispatch (lambda () (cl-incf ran))))
    (let ((val (casync-<!! ch))
          (before-drain ran))
      (casync--pump (lambda () (= ran 100)))
      (list val before-drain ran))))

(casync-deftest-thunk casync-scheduler/external-cancel-timer-recovers :equal '(1 2)
  (let ((log nil))
    (casync--dispatch (lambda () (push 1 log)))
    (cancel-timer casync--timer)
    (casync--dispatch (lambda () (push 2 log)))
    (let ((deadline (+ (float-time) 1.0)))
      (while (and (< (length log) 2) (< (float-time) deadline))
        (accept-process-output nil 0.01)))
    (nreverse log)))

(casync-deftest-thunk casync-scheduler/external-timer-completes-blocking-take
    :eq :from-timer
  (let* ((ch (casync-chan))
         (tm (run-at-time 0.02 nil (lambda () (casync-put! ch :from-timer #'ignore)))))
    (unwind-protect
        (casync-<!! ch)
      (cancel-timer tm))))

(casync-deftest-thunk casync-channel/close-refills-buffer-and-matches-parked-puts
    :equal '((:a :b :c nil) (t t))
  (let ((ch (casync-chan 1))
        (takes nil)
        (puts nil))
    (casync-offer! ch :a)
    (casync-put! ch :b (lambda (ok) (push ok puts)))
    (casync-put! ch :c (lambda (ok) (push ok puts)))
    ;; Simulate pre-existing queued takers alongside buffered + parked puts.
    (dolist (_ '(1 2 3 4))
      (let ((h (casync--make-handler (list t) (lambda (v) (push v takes)) t)))
        (setf (casync--channel-takes ch) (nconc (casync--channel-takes ch) (list h)))))
    (casync-close! ch)
    (casync--pump (lambda () (and (= (length takes) 4) (= (length puts) 2))))
    (list (nreverse takes) (nreverse puts))))

(cort-deftest casync-alts/proper-list-p-compat
  '((:equal
     (let ((c1 (list 'a))
           (c2 (list 'a 'b)))
       (setcdr c1 c1)
       (setcdr (cdr c2) c2)
       (list (casync--finite-list-p nil)
             (casync--finite-list-p '(a b c))
             (casync--finite-list-p :atom)
             (casync--finite-list-p '(a . b))
             (casync--finite-list-p '(a b . c))
             (casync--finite-list-p c1)
             (casync--finite-list-p c2)))
     '(t t nil nil nil nil nil))))


(cort-deftest casync-validation/buffers-and-predicates
  '((:equal
     (list (casync-buffer-p (casync-buffer 1))
           (casync-buffer-p (casync-dropping-buffer 1))
           (casync-buffer-p (casync-sliding-buffer 1))
           (casync-buffer-p (casync-promise-buffer))
           (casync-buffer-p (casync-chan 1))
           (casync-buffer-p '(1 2))
           (casync-buffer-p nil))
     '(t t t t nil nil nil))
    (:cort-error wrong-type-argument (casync-buffer 0))
    (:cort-error wrong-type-argument (casync-buffer -1))
    (:cort-error wrong-type-argument (casync-buffer "2"))
    (:cort-error wrong-type-argument (casync-dropping-buffer 0))
    (:cort-error wrong-type-argument (casync-sliding-buffer 0))
    (:cort-error wrong-type-argument (casync-buffer-count '(not-a-buffer)))))

(cort-deftest casync-validation/public-entry-types
  '((:equal
     (let ((plain (list 1 2)))
       (list (condition-case nil (casync-close! plain) (wrong-type-argument :rejected))
             plain))
     '(:rejected (1 2)))
    (:cort-error wrong-type-argument (casync-partition 0 (casync-chan)))
    (:cort-error wrong-type-argument (casync-take "2" (casync-chan)))
    (:cort-error wrong-type-argument (casync-timeout "10"))
    (:cort-error wrong-type-argument
     (casync-pipeline-async 0 (casync-chan) #'ignore (casync-chan)))
    (:cort-error wrong-type-argument (casync-tap :bad (casync-chan)))
    (:cort-error wrong-type-argument (casync-untap (casync-mult (casync-chan)) :bad))
    (:cort-error wrong-type-argument (casync-admix :bad (casync-chan)))
    (:cort-error wrong-type-argument (casync-unmix (casync-mix (casync-chan)) :bad))
    (:cort-error wrong-type-argument (casync-sub :bad :topic (casync-chan)))))

(casync-deftest-thunk casync-channel/put-optional-callback :eq :two-arg
  (let ((ch (casync-chan 1)))
    (casync-put! ch :two-arg)
    (casync-<!! ch)))

(casync-deftest-thunk casync-go-loop/recur-arity-mismatch
    :equal '(nil nil 2)
  (let ((errors nil))
    (let ((casync-error-handler (lambda (e) (push e errors))))
      (let ((r1 (casync-<!!
                 (casync-go-loop ((a 1) (b 2))
                   (if (= a 1) (casync-recur 10) (+ a b)))))
            (r2 (casync-<!!
                 (casync-go-loop ((a 1) (b 2))
                   (if (= a 1) (casync-recur 10 20 30) (+ a b))))))
        (list r1 r2 (length errors))))))

(casync-deftest-thunk casync-alt/priority-option
    :equal '(:first :second :first :second)
  (let ((c1 (casync-test--ident :first))
        (c2 (casync-test--ident :second))
        (c3 (casync-test--ident :first))
        (c4 (casync-test--ident :second)))
    (list (casync-alt!! c1 ((v) v) c2 ((v) v) :priority t)
          (casync-poll! c2)
          (casync-<!!
           (casync-go
             (casync-alt! c3 ((v) v) c4 ((v) v) :priority t)))
          (casync-poll! c4))))

(cort-deftest casync-alt/syntax-and-opts-validation
  '((:cort-error error (macroexpand '(casync-alt!)))
    (:cort-error error (macroexpand '(casync-alt! c)))
    (:cort-error error (macroexpand '(casync-alt! [] 1)))
    (:cort-error error (macroexpand '(casync-alt! c ((v) . v))))
    (:cort-error error (macroexpand '(casync-alt! c 1 :timeout 1)))
    (:cort-error error (macroexpand '(casync-alt! c ((a b c) a))))
    (:cort-error error (macroexpand '(casync-alt! c ((:kw) :bad))))
    (:cort-error error (macroexpand '(casync-alt! c ((v) v) :default 1 :default 2)))
    (:cort-error error (macroexpand '(casync-alt! c ((v) v) :priority t :priority nil)))
    (:cort-error error (macroexpand '(casync-alt! c ((v) v) :unknown t)))
    (:cort-error error (casync-test-fresh (casync-alts!! nil)))
    (:equal (casync-test-fresh (casync-alts!! nil :default :ok)) '(:ok :default))
    (:cort-error error (casync-test-fresh (casync-alts!! (list (casync-chan)) :unknown t)))
    (:cort-error error (casync-test-fresh (casync-alts!! (list (casync-chan)) :casync-return-op t)))
    (:cort-error error (casync-test-fresh (casync-alts!! (list (casync-chan)) :priority)))))


(casync-deftest-thunk casync-thread/password-and-stdout-noise-and-async-send
    :equal '(:clean-result 0)
  (let* ((ch (casync-thread
               (princ "Password: \n")
               (princ "unbalanced ( #<broken\n")
               (async-send :progress 50)
               :clean-result))
         (val (casync-<!! ch)))
    (list val casync--external-pending)))

(casync-deftest-thunk casync-thread/abnormal-exits-and-unreadable-closure-cleanup
    :equal '((nil nil nil nil)
             (casync-test-worker-err :code 7)
             t t 4 0 nil nil)
  (let ((before-bufs (buffer-list))
        (before-procs (process-list))
        (errors nil))
    (let ((casync-error-handler (lambda (err) (push err errors))))
      (let* ((captured-buf (current-buffer))
             (c-exit (casync-thread (kill-emacs 1)))
             (c-sig (casync-thread (signal-process (emacs-pid) 9)))
             (c-custom (casync-thread
                         (define-error 'casync-test-worker-err "Worker custom")
                         (signal 'casync-test-worker-err '(:code 7))))
             (c-unreadable (casync-thread (buffer-name captured-buf)))
             (vals (list (casync-<!! c-exit)
                         (casync-<!! c-sig)
                         (casync-<!! c-custom)
                         (casync-<!! c-unreadable))))
        (casync--pump (lambda () (= (length errors) 4)) 2)
        (let* ((custom-err (assq 'casync-test-worker-err errors))
               (rendered (mapconcat (lambda (e) (format "%S" e)) errors "\n"))
               (leaked-bufs
                (cl-remove-if-not
                 (lambda (b)
                   (string-prefix-p "*emacs" (buffer-name b)))
                 (cl-set-difference (buffer-list) before-bufs :test #'eq)))
               (leaked-procs
                (cl-remove-if-not
                 #'process-live-p
                 (cl-set-difference (process-list) before-procs :test #'eq))))
          (list vals
                custom-err
                (not (null (string-match-p "kill-emacs" rendered)))
                (not (null (string-match-p "buffer-name" rendered)))
                (length errors)
                casync--external-pending
                leaked-bufs
                leaked-procs))))))


(defun casync-test--make-filled-chan (items)
  "Return an open buffered channel preloaded with ITEMS."
  (let ((ch (casync-chan (max 1 (length items)))))
    (dolist (x items)
      (casync-offer! ch x))
    ch))

(defun casync-test--settle ()
  "Drain all currently scheduled thunks."
  (while casync--run-queue
    (casync--run-pending)))

(casync-deftest-thunk casync-ops/closed-destination-withdraws-take :eq t
  (let ((calls 0))
    (dolist (pipeline '(nil t))
      (dolist (preclosed '(nil t))
        (let ((src (casync-chan))
              (dst (casync-chan)))
          (when preclosed (casync-close! dst))
          (unless (eq dst
                      (if pipeline
                          (casync-pipeline-async
                           1 dst (lambda (_ rc) (cl-incf calls) (casync-close! rc)) src)
                        (casync-pipe src dst)))
            (error "Wrong destination"))
          (casync-test--settle)
          (unless (or preclosed (casync--channel-takes src))
            (error "Expected a parked take"))
          (casync-close! dst)
          (when (casync-offer! src 17) (error "Input consumed after close"))
          (casync-test--settle))))
    (zerop calls)))

(casync-deftest-thunk casync-ops/transfer-error-respects-ownership :eq t
  (let* ((errors nil)
         (casync-error-handler (lambda (err) (push (error-message-string err) errors)))
         (owned (casync-to-chan! [7 nil 8] 2))
         (borrowed (casync-chan 2))
         (done (casync-onto-chan! borrowed [7 nil 8] nil)))
    (casync-test--settle)
    (and (equal errors '("Cannot put nil on a channel" "Cannot put nil on a channel"))
         (null (casync-<!! done))
         (equal (casync-poll! owned) 7)
         (null (casync-offer! owned 9))
         (equal (casync-poll! borrowed) 7)
         (casync-offer! borrowed 9))))

(casync-deftest-thunk casync-ops/downstream-close-stops-upstream
    :equal '(t t t t t t t t t t)
  (let ((results nil))
    ;; onto-chan!
    (let ((dst (casync-chan)))
      (casync-close! dst)
      (let ((done (casync-onto-chan! dst '(1 2 3))))
        (casync-<!! done)
        (push (null (casync-poll! dst)) results)))
    ;; pipe
    (let ((src (casync-test--make-filled-chan '(1 2 3 4 5)))
          (out (casync-chan)))
      (casync-pipe src out)
      (casync-<!! out)
      (casync-close! out)
      (casync-test--settle)
      (push (not (null (casync-poll! src))) results))
    ;; take
    (let* ((src (casync-test--make-filled-chan '(1 2 3 4 5)))
           (out (casync-take 4 src)))
      (casync-<!! out)
      (casync-close! out)
      (casync-test--settle)
      (push (not (null (casync-poll! src))) results))
    ;; merge
    (let* ((src (casync-test--make-filled-chan '(1 2 3 4 5)))
           (out (casync-merge (list src))))
      (casync-<!! out)
      (casync-close! out)
      (casync-test--settle)
      (push (not (null (casync-poll! src))) results))
    ;; split
    (let* ((src (casync-test--make-filled-chan '(1 2 3 4 5 6)))
           (parts (casync-split #'cl-evenp src)))
      (casync-close! (nth 0 parts))
      (casync-close! (nth 1 parts))
      (casync-test--settle)
      (push (not (null (casync-poll! src))) results))
    ;; unique
    (let* ((src (casync-test--make-filled-chan '(1 2 3 4 5)))
           (out (casync-unique src)))
      (casync-<!! out)
      (casync-close! out)
      (casync-test--settle)
      (push (not (null (casync-poll! src))) results))
    ;; partition
    (let* ((src (casync-test--make-filled-chan '(1 2 3 4 5 6)))
           (out (casync-partition 2 src)))
      (casync-<!! out)
      (casync-close! out)
      (casync-test--settle)
      (push (not (null (casync-poll! src))) results))
    ;; partition-by
    (let* ((src (casync-test--make-filled-chan '(1 2 3 4 5 6)))
           (out (casync-partition-by #'identity src)))
      (casync-<!! out)
      (casync-close! out)
      (casync-test--settle)
      (push (not (null (casync-poll! src))) results))
    ;; mix
    (let* ((src (casync-test--make-filled-chan '(1 2 3 4 5)))
           (out (casync-chan))
           (mx (casync-mix out)))
      (casync-admix mx src)
      (casync-<!! out)
      (casync-close! out)
      (casync-test--settle)
      (push (not (null (casync-poll! src))) results))
    ;; pipeline-async
    (let* ((src (casync-test--make-filled-chan '(1 2 3 4 5)))
           (to (casync-chan)))
      (casync-pipeline-async
       1 to
       (lambda (v rc)
         (casync-go
           (casync->! rc v)
           (casync-close! rc)))
       src)
      (casync-<!! to)
      (casync-close! to)
      (casync-test--settle)
      (push (not (null (casync-poll! src))) results))
    (nreverse results)))

(casync-deftest-thunk casync-ops/user-fn-error-closes-outputs
    :equal '(((2) nil 1) (((1)) 1) (((:a . 1)) 1))
  (let (split-res part-res pub-res)
    ;; split
    (let ((errs 0))
      (let ((casync-error-handler (lambda (_e) (cl-incf errs))))
        (let ((parts (casync-split
                      (lambda (x)
                        (if (eq x :boom) (error "Split boom") (cl-evenp x)))
                      (casync-to-chan! '(2 :boom 4)) 2 2)))
          (setq split-res
                (list (casync-<!! (casync-into nil (nth 0 parts)))
                      (casync-<!! (casync-into nil (nth 1 parts)))
                      errs)))))
    ;; partition-by
    (let ((errs 0))
      (let ((casync-error-handler (lambda (_e) (cl-incf errs))))
        (let ((out (casync-partition-by
                    (lambda (x)
                      (if (eq x :boom) (error "Partition-by boom") x))
                    (casync-to-chan! '(1 2 :boom 3)) 2)))
          (setq part-res
                (list (casync-<!! (casync-into nil out))
                      errs)))))
    ;; pub
    (let ((errs 0))
      (let ((casync-error-handler (lambda (_e) (cl-incf errs))))
        (let* ((src (casync-chan 4))
               (p (casync-pub
                   src
                   (lambda (x)
                     (if (eq (car x) :boom) (error "Pub boom") (car x)))))
               (sub (casync-sub p :a (casync-chan 4))))
          (casync-onto-chan! src '((:a . 1) (:boom . 2) (:a . 3)))
          (setq pub-res
                (list (casync-<!! (casync-into nil sub))
                      errs)))))
    (list split-res part-res pub-res)))

(casync-deftest-thunk casync-ops/mult-auto-removes-closed-tap
    :equal '((10 20) 1)
  (let* ((src (casync-chan))
         (m (casync-mult src))
         (closed-tap (casync-tap m (casync-chan 2)))
         (live-tap (casync-tap m (casync-chan 2))))
    (casync-close! closed-tap)
    (casync->!! src 10)
    (casync->!! src 20)
    (casync-close! src)
    (list (casync-<!! (casync-into nil live-tap))
          (length (casync--mult-taps m)))))

(casync-deftest-thunk casync-ops/pub-buf-fn-and-unsub-and-untap-unmix-all
    :equal '(((:a . 1)) ((:a . 1) (:a . 2)) 1 0 nil nil nil (10))
  (let* ((src (casync-chan 8))
         (buf-topics nil)
         (p (casync-pub src
                        (lambda (x) (car x))
                        (lambda (topic)
                          (push topic buf-topics)
                          4)))
         (s1 (casync-sub p :a (casync-chan 4)))
         (s2 (casync-sub p :a (casync-chan 4)))
         (s3 (casync-sub p :b (casync-chan 4)))
         (s4 (casync-sub p :c (casync-chan 4))))
    (casync->!! src '(:a . 1))
    (casync--pump (lambda ()
                    (and (> (casync-buffer-count (casync--channel-buf s1)) 0)
                         (> (casync-buffer-count (casync--channel-buf s2)) 0))))
    (casync-unsub p :a s1)
    (casync->!! src '(:a . 2))
    (casync--pump (lambda ()
                    (= (casync-buffer-count (casync--channel-buf s2)) 2)))
    (casync-unsub p :a s2)
    (let ((after-unsub-a (gethash :a (casync--pub-mults p)))
          (s1-open (not (casync--channel-closed s1))))
      (casync-unsub-all p :b)
      (let ((after-topic-unsub (hash-table-count (casync--pub-mults p))))
        (casync-unsub-all p)
        (let ((mult-count (hash-table-count (casync--pub-mults p)))
              (s3-open (not (casync--channel-closed s3)))
              (s4-open (not (casync--channel-closed s4))))
          (casync-close! s1)
          (casync-close! s2)
          (casync-close! src)
          (when (and s1-open s3-open s4-open)
            ;; Also verify untap-all and unmix-all.
            (let* ((msrc (casync-chan 2))
                   (m (casync-mult msrc))
                   (t1 (casync-tap m (casync-chan 2)))
                   (mx-out (casync-chan 2))
                   (mx (casync-mix mx-out))
                   (in1 (casync-test--make-filled-chan '(10 20))))
              (casync-untap-all m)
              (casync->!! msrc :ignored)
              (casync-close! msrc)
              (casync-admix mx in1)
              (let ((first-mixed (casync-<!! mx-out)))
                (casync-unmix-all mx)
                (casync-test--settle)
                (list (casync-<!! (casync-into nil s1))
                      (casync-<!! (casync-into nil s2))
                      after-topic-unsub
                      mult-count
                      after-unsub-a
                      (casync-poll! t1)
                      (casync-poll! mx-out)
                      (list first-mixed))))))))))


(casync-deftest-thunk casync-ops/into-and-to-chan-sequences
    :equal '((10 20 30 40) (10 20) [10 20 30 40] [])
  (let ((base '(10 20)))
    (list (casync-<!! (casync-into base (casync-to-chan! [30 40])))
          base
          (casync-<!! (casync-into [10 20] (casync-to-chan! [30 40])))
          (casync-<!! (casync-into [] (casync-to-chan! nil))))))

(casync-deftest-thunk casync-buffer/large-fifo-and-into
    :equal '(t 0 nil nil)
  (let* ((items (number-sequence 1 6000))
         (ch (casync-chan 6000))
         (buf (casync--channel-buf ch)))
    (dolist (x items)
      (casync-offer! ch x))
    (casync-close! ch)
    (let ((out (casync-<!! (casync-into nil ch))))
      (list (equal out items)
            (casync-buffer-count buf)
            (casync--buffer-head buf)
            (casync--buffer-tail buf)))))

(casync-deftest-thunk casync-timeout/zero-and-negative-are-closed
    :equal '(t t nil nil 0 nil nil)
  (let ((zero (casync-timeout 0))
        (negative (casync-timeout -10)))
    (list (casync--channel-closed zero) (casync--channel-closed negative)
          (casync-<!! zero) (casync-<!! negative)
          casync--external-pending casync--timeout-timer casync--timeouts)))

(casync-deftest-thunk casync-timeout/early-close-leaves-equal-deadlines-pending
    :equal '(nil 2 t nil 1 0)
  (let ((orig-float-time (symbol-function 'float-time)))
    (cl-letf (((symbol-function 'float-time)
               (lambda (&optional time)
                 (if time (funcall orig-float-time time) 1000.0))))
      (let* ((a (casync-timeout 100))
             (b (casync-timeout 100))
             (before casync--external-pending))
        (casync-close! a)
        (let ((state (list (eq a b) before
                           (casync--channel-closed a) (casync--channel-closed b)
                           casync--external-pending)))
          (casync-close! b)
          (append state (list casync--external-pending)))))))

(casync-deftest-thunk casync-ops/untap-and-unmix
    :equal '((10) (10 20) (100 200 300) 999)
  (let* ((msrc (casync-chan))
         (m (casync-mult msrc))
         (t1 (casync-tap m (casync-chan 4)))
         (t2 (casync-tap m (casync-chan 4))))
    (casync->!! msrc 10)
    (casync--pump (lambda ()
                    (and (= (casync-buffer-count (casync--channel-buf t1)) 1)
                         (= (casync-buffer-count (casync--channel-buf t2)) 1))))
    (casync-untap m t1)
    (casync->!! msrc 20)
    (casync-close! msrc)
    (casync-close! t1)
    (let* ((out (casync-chan 8))
           (mx (casync-mix out))
           (in1 (casync-chan 4))
           (in2 (casync-chan 4)))
      (casync-admix mx in1)
      (casync-admix mx in2)
      (casync-offer! in1 100)
      (casync--pump (lambda () (= (casync-buffer-count (casync--channel-buf out)) 1)))
      (casync-unmix mx in1)
      (casync-test--settle)
      (casync-offer! in1 999)
      (casync-offer! in2 200)
      (casync-offer! in2 300)
      (casync-close! in2)
      (casync--pump (lambda () (= (casync-buffer-count (casync--channel-buf out)) 3)))
      (casync-close! out)
      (list (casync-<!! (casync-into nil t1))
            (casync-<!! (casync-into nil t2))
            (casync-<!! (casync-into nil out))
            (casync-poll! in1)))))

(casync-deftest-thunk casync-pipeline/blocking-and-af-sync-error
    :equal '((10 20 30) (10 30) 1)
  (let ((to1 (casync-chan))
        (to2 (casync-chan))
        (errs 0))
    (casync-pipeline-blocking 2 to1 (lambda (x) (* x 10))
                              (casync-to-chan! '(1 2 3)))
    (let ((casync-error-handler (lambda (_e) (cl-incf errs))))
      (casync-pipeline-async
       2 to2
       (lambda (v rc)
         (when (= v 2)
           (error "Synchronous af failure"))
         (casync-go
           (casync->! rc (* v 10))
           (casync-close! rc)))
       (casync-to-chan! '(1 2 3)))
      (list (casync-<!! (casync-into nil to1))
            (casync-<!! (casync-into nil to2))
            errs))))

(casync-deftest-thunk casync-channel/on-caller-and-pending-take-limit
    :equal '(:none :v1 :v2 :none t t t :first)
  (let ((c1 (casync-test--ident :v1))
        (c2 (casync-test--ident :v2))
        (c3 (casync-chan 1))
        (c4 (casync-chan 1))
        (r-async-take :none)
        (r-sync-take :none)
        (r-async-put :none)
        (r-sync-put :none))
    (casync-take! c1 (lambda (v) (setq r-async-take v)) nil)
    (let ((snap-async-take r-async-take))
      (casync-test--settle)
      (casync-take! c2 (lambda (v) (setq r-sync-take v)) t)
      (casync-put! c3 :p1 (lambda (ok) (setq r-async-put ok)) nil)
      (let ((snap-async-put r-async-put))
        (casync-test--settle)
        (casync-put! c4 :p2 (lambda (ok) (setq r-sync-put ok)) t)
        (let ((limit-ch (casync-chan))
              (first-taken nil)
              (limit-err nil))
          (casync-take! limit-ch (lambda (v) (setq first-taken v)))
          (dotimes (_ 1023)
            (casync-take! limit-ch #'ignore))
          (setq limit-err
                (condition-case nil
                    (progn (casync-take! limit-ch #'ignore) nil)
                  (error t)))
          (casync->!! limit-ch :first)
          (list snap-async-take
                r-async-take
                r-sync-take
                snap-async-put
                r-async-put
                r-sync-put
                limit-err
                first-taken))))))

(casync-deftest-thunk casync-channel/dropping-and-sliding-integration
    :equal '((:a :b) (:c :d))
  (let ((drop-ch (casync-chan (casync-dropping-buffer 2)))
        (slide-ch (casync-chan (casync-sliding-buffer 2))))
    (dolist (v '(:a :b :c :d))
      (casync->!! drop-ch v)
      (casync->!! slide-ch v))
    (casync-close! drop-ch)
    (casync-close! slide-ch)
    (list (casync-<!! (casync-into nil drop-ch))
          (casync-<!! (casync-into nil slide-ch)))))

(casync-deftest-thunk casync-ops/close-nil-keeps-outputs-open
    :equal '((1 2 :after)
             (3 4 :after)
             ((:k . 1) :after)
             (10 20 :after)
             (100 200 :after))
  (let ((out-onto (casync-chan 4))
        (out-pipe (casync-chan 4))
        (pub-src (casync-chan 4))
        (out-sub (casync-chan 4))
        (out-pipe-fn (casync-chan 4))
        (out-pipe-async (casync-chan 4)))
    ;; onto-chan! with close = nil
    (casync-<!! (casync-onto-chan! out-onto '(1 2) nil))
    (casync-offer! out-onto :after)
    (casync-close! out-onto)
    ;; pipe with close = nil
    (let ((in-pipe (casync-to-chan! '(3 4))))
      (casync-pipe in-pipe out-pipe nil)
      (casync--pump (lambda () (= (casync-buffer-count (casync--channel-buf out-pipe)) 2)))
      (casync-test--settle)
      (casync-offer! out-pipe :after)
      (casync-close! out-pipe))
    ;; sub with close = nil
    (let ((p (casync-pub pub-src #'car)))
      (casync-sub p :k out-sub nil)
      (casync->!! pub-src '(:k . 1))
      (casync-close! pub-src)
      (casync--pump (lambda () (= (casync-buffer-count (casync--channel-buf out-sub)) 1)))
      (casync-test--settle)
      (casync-offer! out-sub :after)
      (casync-close! out-sub))
    ;; pipeline with close = nil
    (casync-pipeline 2 out-pipe-fn (lambda (x) (* x 10))
                     (casync-to-chan! '(1 2)) nil)
    (casync--pump (lambda () (= (casync-buffer-count (casync--channel-buf out-pipe-fn)) 2)))
    (casync-test--settle)
    (casync-offer! out-pipe-fn :after)
    (casync-close! out-pipe-fn)
    ;; pipeline-async with close = nil
    (casync-pipeline-async
     2 out-pipe-async
     (lambda (x rc)
       (casync-go
         (casync->! rc (* x 100))
         (casync-close! rc)))
     (casync-to-chan! '(1 2)) nil)
    (casync--pump (lambda () (= (casync-buffer-count (casync--channel-buf out-pipe-async)) 2)))
    (casync-test--settle)
    (casync-offer! out-pipe-async :after)
    (casync-close! out-pipe-async)
    (list (casync-<!! (casync-into nil out-onto))
          (casync-<!! (casync-into nil out-pipe))
          (casync-<!! (casync-into nil out-sub))
          (casync-<!! (casync-into nil out-pipe-fn))
          (casync-<!! (casync-into nil out-pipe-async)))))

(casync-deftest-thunk casync-process/filter-and-sentinel-stream
    :equal "alpha\nbeta\ngamma\n"
  (let* ((ch (casync-chan 16))
         (proc (make-process
                :name "casync-filter-stream"
                :command '("sh" "-c"
                           "printf 'alpha\\n'; sleep 0.01; printf 'beta\\n'; sleep 0.01; printf 'gamma\\n'")
                :noquery t
                :filter (lambda (_p chunk)
                          (when (> (length chunk) 0)
                            (casync-put! ch chunk)))
                :sentinel (lambda (p _event)
                            (when (memq (process-status p) '(exit signal failed))
                              (casync-close! ch))))))
    (unwind-protect
        (apply #'concat (casync-<!! (casync-into nil ch)))
      (when (process-live-p proc)
        (delete-process proc)))))

(casync-deftest-thunk casync-alt/multiple-operations-share-a-clause
    :equal '((:b t) (t t :sent) (:c t))
  (let ((a (casync-chan))
        (b (casync-test--ident :b))
        (c (casync-test--ident :c))
        (out (casync-chan 1)))
    (list (casync-alt!! [a b] ((v port) (list v (eq port b))))
          (append (casync-alt!! [a (list out :sent)] ((v port) (list v (eq port out))))
                  (list (casync-poll! out)))
          (casync-<!!
           (casync-go
             (casync-alt! a :unexpected
                          [b c] ((v port) (list v (eq port c)))))))))

(casync-deftest-thunk casync-alt/expression-results
    :equal '(:literal 3 quoted nil :empty-bindings)
  (list (casync-alt!! (casync-test--ident 1) :literal)
        (casync-alt!! (casync-test--ident 1) (+ 1 2))
        (casync-alt!! (casync-test--ident 1) 'quoted)
        (casync-alt!! (casync-test--ident 1) nil)
        (casync-alt!! (casync-test--ident 1) (() :empty-bindings))))

(casync-deftest-thunk casync-alt/ready-operation-wins-over-timeout :eq :ready
  (casync-alt!! (casync-test--ident :ready) ((v) v) :timeout 0))

(defun casync-test--timeout-error-p (thunk)
  "Return t when calling THUNK signals `casync-timeout-error'."
  (condition-case nil
      (progn (funcall thunk) nil)
    (casync-timeout-error t)))

(casync-deftest-thunk casync-blocking/timeouts-withdraw-the-operation
    :equal '(t t t t t nil nil 1)
  (let* ((ch (casync-chan))
         ;; Keep the pump alive so that only the time limit ends the wait.
         (alive (casync-timeout 60000))
         (results
          (list (casync-test--timeout-error-p (lambda () (casync-<!! ch 0.02)))
                (casync-test--timeout-error-p (lambda () (casync->!! ch 1 0.02)))
                (casync-test--timeout-error-p
                 (lambda () (casync-alts!! (list ch) :timeout 0.02 :priority t)))
                (casync-test--timeout-error-p
                 (lambda () (casync-alt!! ch 1 :timeout 0.02)))
                (let ((casync-blocking-timeout 0.02))
                  (casync-test--timeout-error-p (lambda () (casync-<!! ch)))))))
    (prog1 (append results (list (casync--channel-takes ch)
                                 (casync--channel-puts ch)
                                 casync--external-pending))
      (casync-close! alive))))

(casync-deftest-thunk casync-blocking/argument-overrides-default-timeout
    :equal '(:late t t)
  (let* ((casync-blocking-timeout 0.001)
         (ch (casync-chan))
         (timer (run-at-time 0.03 nil (lambda () (casync-put! ch :late)))))
    (unwind-protect
        (list (casync-<!! ch 5)
              (condition-case nil (casync-<!! ch "1") (wrong-type-argument t))
              ;; Only blocking operations accept `:timeout'.
              (let ((casync-error-handler #'ignore))
                (null (casync-<!! (casync-go (casync-alts! (list ch) :timeout 1))
                                  5))))
      (cancel-timer timer))))

(casync-deftest-thunk casync-blocking/nested-pump-in-timer
    :equal '(:outer :inner nil)
  (let* ((outer (casync-chan))
         (inner-value nil)
         (inhibited :unset)
         (timer (run-at-time
                 0.01 nil
                 (lambda ()
                   (let ((inner (casync-chan)))
                     (casync-go
                       (casync-<! (casync-timeout 10))
                       (setq inhibited inhibit-quit)
                       (casync->! inner :inner))
                     (setq inner-value (casync-<!! inner))
                     (casync-put! outer :outer))))))
    (unwind-protect
        (list (casync-<!! outer 5) inner-value inhibited)
      (cancel-timer timer))))

(casync-deftest-thunk casync-external/token-prevents-deadlock-and-ends-once
    :equal '(1 t 0 deadlock 0)
  (let* ((ch (casync-chan))
         ;; Unrelated idle work of Emacs must not count as progress.
         (timer-list nil)
         (token (casync-external-begin))
         (pending casync--external-pending)
         (waited (casync-test--timeout-error-p (lambda () (casync-<!! ch 0.02)))))
    (casync-external-end token)
    (casync-external-end token)
    (list pending waited casync--external-pending
          (condition-case nil
              (casync-<!! ch 0.5)
            (casync-timeout-error 'timeout)
            (error 'deadlock))
          casync--external-pending)))

(casync-deftest-thunk casync-callback-chan/delivers-first-value-only
    :equal '((:first) nil nil t 0)
  (let* ((later (casync-callback-chan
                 (lambda (callback)
                   (run-at-time 0.01 nil
                                (lambda ()
                                  (funcall callback :first)
                                  (funcall callback :second))))))
         (first (casync-<!! (casync-into nil later) 5))
         (empty (casync-<!! (casync-callback-chan #'funcall) 5))
         (none (casync-<!! (casync-callback-chan (lambda (cb) (funcall cb nil))) 5))
         (failed (condition-case nil
                     (casync-callback-chan (lambda (_) (error "Start failed")))
                   (error t))))
    (list first empty none failed casync--external-pending)))

(defmacro casync-test-with-output (options &rest body)
  "Run BODY with a cat process using OPTIONS and an isolated scheduler."
  (declare (indent 1))
  `(casync-test-fresh
    (let* ((failures nil)
           (casync-error-handler (lambda (err) (push err failures)))
           (ch (casync-process-chan '("cat") :name "casync-output-test" ,@options))
           (proc (get-process "casync-output-test"))
           (pipe (get-process "casync-output-test-output")))
      (unwind-protect
          (progn ,@body)
        (casync-close! ch)))))

(ert-deftest casync-process-chan/invalid-limits ()
  (dolist (options '((:max-items 0) (:max-items 1.5) (:max-queue-bytes -1)
                     (:max-queue-bytes t) (:backpressure :discard)))
    (should-error (apply #'casync-process-chan '("cat") options))))

(ert-deftest casync-process-chan/drop-oldest-items ()
  (casync-test-with-output (:max-items 2 :max-queue-bytes nil
                                       :backpressure :drop-oldest)
    ;; Feed known filter boundaries without depending on OS write coalescing.
    (dolist (chunk '("sending" "a" "b" "c" ""))
      (funcall (process-filter proc) proc chunk))
    (process-send-eof proc)
    (should (equal (casync-<!! (casync-into nil ch) 5) '("sending" "b" "c")))
    (should-not failures)))

(ert-deftest casync-process-chan/drop-oldest-bytes ()
  (casync-test-with-output (:max-items nil :max-queue-bytes 4
                                       :backpressure :drop-oldest)
    (dolist (chunk '("a" "b" "c" "é" "é" "oversized"))
      (funcall (process-filter proc) proc chunk))
    (process-send-eof proc)
    (should (equal (casync-<!! (casync-into nil ch) 5) '("a" "é" "é")))
    (should-not failures)))

(ert-deftest casync-process-chan/error-drains-accepted-output ()
  (casync-test-with-output (:max-items 1 :backpressure :error)
    (dolist (chunk '("a" "b" "overflow"))
      (funcall (process-filter proc) proc chunk))
    (should-not (process-live-p proc))
    (should (equal (casync-<!! (casync-into nil ch) 5) '("a" "b")))
    (should (equal failures '((casync-backpressure-error "casync-output-test" 8))))
    (should (zerop casync--external-pending))))

(ert-deftest casync-process-chan/oversized-error ()
  (casync-test-with-output (:max-queue-bytes 1 :backpressure :error)
    (funcall (process-filter proc) proc "ab")
    (casync--pump (lambda () failures) 5)
    (should (eq (caar failures) 'casync-backpressure-error))
    (should-not (casync-<!! ch 5))
    (should (zerop casync--external-pending))))

(ert-deftest casync-process-chan/paused-at-exit ()
  (casync-test-with-output (:max-items 1 :backpressure :block :coding 'utf-8)
    (let ((filter (process-filter pipe)))
      (funcall filter pipe "first")
      (funcall filter pipe "second")
      (should (eq 'stop (process-status pipe)))
      (process-send-string proc "last")
      (process-send-eof proc)
      (casync--pump (lambda () (eq (process-status proc) 'exit)) 5)
      (should (equal (apply #'concat (casync-<!! (casync-into nil ch) 5))
                     "firstsecondlast"))
      (should-not failures)
      (should (zerop casync--external-pending)))))

(ert-deftest casync-process-chan/block-byte-limit ()
  (casync-test-with-output (:max-queue-bytes 3 :max-items nil)
    (let ((filter (process-filter pipe)))
      (funcall filter pipe "a")
      (funcall filter pipe "bc")
      (should (eq 'open (process-status pipe)))
      (funcall filter pipe "oversized")
      (should (eq 'stop (process-status pipe)))
      (should (equal (casync-<!! ch 5) "a"))
      (should (equal (casync-<!! ch 5) "bc"))
      (casync--pump (lambda () (eq 'open (process-status pipe))) 5)
      (process-send-eof proc)
      (should (equal (casync-<!! ch 5) "oversized"))
      (should-not (casync-<!! ch 5))
      (should-not failures))))

(ert-deftest casync-process-chan/literal-arguments ()
  (casync-test-fresh
   (let* ((argument "a b '$HOME' * ; $(echo expanded)")
          (ch (casync-process-chan (list "printf" "%s" argument) :buffer 2)))
     (unwind-protect
         (should (equal (apply #'concat (casync-<!! (casync-into nil ch) 5))
                        argument))
       (casync-close! ch)))))

(ert-deftest casync-process-chan/large-output-with-final-stderr ()
  (casync-test-fresh
   (let ((ch (casync-process-chan
              '("sh" "-c" "head -c 1048576 /dev/zero && printf last >&2")
              :coding 'binary :max-items 1 :max-queue-bytes 16)))
     (unwind-protect
         (let ((output (apply #'concat (casync-<!! (casync-into nil ch) 10))))
           (should (equal output (concat (make-string 1048576 0) "last")))
           (should (zerop casync--external-pending)))
       (casync-close! ch)))))

(ert-deftest casync-process-chan/close-while-paused ()
  (casync-test-with-output (:max-items 1)
    (dotimes (_ 2) (funcall (process-filter pipe) pipe "a"))
    (should (eq 'stop (process-status pipe)))
    (casync-close! ch)
    (should-not (process-live-p proc))
    (should-not (process-live-p pipe))
    (should (zerop casync--external-pending))))

(casync-deftest-thunk casync-process-chan/streams-all-output
    :equal '(5000 t 0 nil)
  (let* ((failure nil)
         (casync-error-handler (lambda (err) (setq failure err)))
         (output (apply #'concat
                        (casync-<!!
                         (casync-into nil (casync-process-chan
                                           '("sh" "-c" "i=0; while [ $i -lt 5000 ]; do echo $i; i=$((i+1)); done")))
                         30)))
         (lines (split-string output "\n" t)))
    (list (length lines)
          (equal lines (mapcar #'number-to-string (number-sequence 0 4999)))
          casync--external-pending
          failure)))

(casync-deftest-thunk casync-process-chan/failure-is-reported-after-output
    :equal '("partial" "Process casync-test-fail: exited abnormally with code 3")
  (let* ((failure nil)
         (casync-error-handler (lambda (err) (setq failure err)))
         (ch (casync-process-chan '("sh" "-c" "printf partial; exit 3")
                                  :name "casync-test-fail" :buffer 4))
         (output (apply #'concat (casync-<!! (casync-into nil ch) 5))))
    (casync--pump (lambda () failure) 5)
    (list output (error-message-string failure))))

(casync-deftest-thunk casync-process-chan/close-kills-process :equal '(t nil 0)
  (let* ((before (process-list))
         (ch (casync-process-chan '("sleep" "60")))
         (proc (car (cl-set-difference (process-list) before))))
    (let ((live (and (process-live-p proc) t)))
      (casync-close! ch)
      (list live (process-live-p proc) casync--external-pending))))

(casync-deftest-thunk casync-ops/mult-offers-to-taps-concurrently
    :equal '(:one nil t :one :one :two)
  (let* ((src (casync-chan 2))
         (m (casync-mult src))
         (slow-a (casync-tap m (casync-chan)))
         (fast (casync-tap m (casync-chan)))
         (slow-b (casync-tap m (casync-chan))))
    (casync-offer! src :one)
    (casync-offer! src :two)
    (let ((first (casync-<!! fast 5)))
      (casync-test--settle)
      (let ((second (casync-poll! fast))
            (held (= (casync-buffer-count (casync--channel-buf src)) 1)))
        (list first second held
              (casync-<!! slow-a 5) (casync-<!! slow-b 5) (casync-<!! fast 5))))))

(casync-deftest-thunk casync-mix/mute-pause-and-solo
    :equal '((:b1) t (:b2) t (:b3 :a4) (:a5) t)
  (let* ((out (casync-chan 8))
         (m (casync-mix out))
         (a (casync-chan 8))
         (b (casync-chan 8))
         (drain (lambda ()
                  (casync-test--settle)
                  (let (values v)
                    (while (setq v (casync-poll! out)) (push v values))
                    (nreverse values))))
         (log nil))
    (casync-admix m b)
    ;; Muted input: consumed but not forwarded.
    (casync-toggle m (list (list a :mute t)))
    (casync-offer! a :a1)
    (casync-offer! b :b1)
    (push (funcall drain) log)
    (push (null (casync-poll! a)) log)
    ;; Paused input: not consumed.
    (casync-toggle m (list (list a :mute nil :pause t)))
    (casync-test--settle)
    (casync-offer! a :a4)
    (casync-offer! b :b2)
    (push (funcall drain) log)
    (push (= (casync-buffer-count (casync--channel-buf a)) 1) log)
    ;; Attributes merge, so clearing `:pause' releases the held value.
    (casync-offer! b :b3)
    (push (append (funcall drain)
                  (progn (casync-toggle m (list (list a :pause nil)))
                         (funcall drain)))
          log)
    ;; Solo with solo mode `:pause' leaves the other input untouched.
    (casync-solo-mode m :pause)
    (casync-toggle m (list (list a :solo t :mute t)))
    (casync-test--settle)
    (casync-offer! b :b6)
    (casync-offer! a :a5)
    (push (funcall drain) log)
    (push (eq (casync-poll! b) :b6) log)
    (nreverse log)))

(casync-deftest-thunk casync-mix/solo-mode-mute-discards-other-inputs
    :equal '((:a) nil)
  (let* ((out (casync-chan 8))
         (m (casync-mix out))
         (a (casync-test--ident :a))
         (b (casync-test--ident :b)))
    (casync-toggle m (list (list a :solo t) (list b)))
    (casync-test--settle)
    (casync-close! out)
    (list (casync-<!! (casync-into nil out)) (casync-poll! b))))

(cort-deftest casync-mix/argument-validation
  '((:cort-error error (casync-toggle (casync-mix (casync-chan)) (list (list (casync-chan) :loud t))))
    (:cort-error error (casync-toggle (casync-mix (casync-chan)) (list (list (casync-chan) :mute))))
    (:cort-error wrong-type-argument (casync-toggle (casync-mix (casync-chan)) '((:bad :mute t))))
    (:cort-error error (casync-solo-mode (casync-mix (casync-chan)) :loud))))

(casync-deftest-thunk casync-pipeline/nil-results-are-skipped :equal '((1 3 5) 0)
  (let* ((errors 0)
         (casync-error-handler (lambda (_) (cl-incf errors)))
         (to (casync-chan)))
    (casync-pipeline 2 to (lambda (x) (and (cl-oddp x) x))
                     (casync-to-chan! '(1 2 3 4 5)))
    (list (casync-<!! (casync-into nil to)) errors)))

(casync-deftest-thunk casync-pipeline/blocking-runs-in-child-processes
    :equal '((1 3) nil 0)
  (let ((to (casync-chan)))
    (casync-pipeline-blocking 3 to (lambda (x) (and (= (% x 2) 1) (cons x (emacs-pid))))
                              (casync-to-chan! '(1 2 3)))
    (let ((results (casync-<!! (casync-into nil to))))
      (list (mapcar #'car results)
            (memq (emacs-pid) (mapcar #'cdr results))
            casync--external-pending))))

(casync-deftest-thunk casync-pipeline/blocking-stops-workers-when-output-closes
    :equal '(t nil 0)
  (let ((before (process-list))
        (to (casync-chan)))
    (casync-pipeline-blocking 2 to (lambda (x) (sleep-for (if (= x 1) 1 60)) :done)
                              (casync-to-chan! '(1 2)))
    (let ((live (lambda ()
                  (cl-remove-if-not #'process-live-p
                                    (cl-set-difference (process-list) before)))))
      ;; Each worker has a process for its standard error.
      (casync--pump (lambda () (= (length (funcall live)) 4)) 5)
      ;; The failed delivery of the first result cancels the second worker.
      (casync-close! to)
      (list (not (null (funcall live)))
            (progn (casync--pump (lambda () (null (funcall live))) 30)
                   (funcall live))
            casync--external-pending))))

(casync-deftest-thunk casync-thread/child-inherits-load-path :eq t
  (let ((load-path (cons "/casync-test-directory" load-path)))
    (casync-<!! (casync-thread (and (member "/casync-test-directory" load-path) t)))))

(casync-deftest-thunk casync-channel/callbacks-run-on-caller-by-default
    :equal '(t :value)
  (let ((ch (casync-chan 1))
        (put nil)
        (taken nil))
    (casync-put! ch :value (lambda (ok) (setq put ok)))
    (casync-take! ch (lambda (v) (setq taken v)))
    (list put taken)))

(casync-deftest-thunk casync-scheduler/default-error-handler-warns
    :equal '((casync "Unhandled error: (error \"Boom\")" :error))
  (let ((warnings nil))
    (cl-letf (((symbol-function 'display-warning)
               (lambda (&rest args) (push args warnings))))
      (casync--dispatch (lambda () (error "Boom")))
      (casync--run-pending))
    warnings))

(casync-deftest-thunk casync-objects/print-bounded-summaries
    :equal '("#<casync-channel open unbuffered takes:1 puts:0>"
             "#<casync-channel closed #<casync-buffer fixed 1/2> takes:0 puts:0>"
             "#<casync-handler active>"
             "#<casync-buffer promise 0/1>"
             "#<casync-mult taps:0>"
             "#<casync-mix inputs:0>"
             "#<casync-pub topics:0>")
  (let ((parked (casync-chan))
        (closed (casync-chan 2)))
    ;; The parked handler refers back to its channel.
    (casync-go (casync-alts! (list parked (casync-chan))))
    (casync-test--settle)
    (casync-offer! closed :x)
    (casync-close! closed)
    (mapcar #'cl-prin1-to-string
            (list parked closed (car (casync--channel-takes parked))
                  (casync-promise-buffer) (casync-mult (casync-chan))
                  (casync-mix (casync-chan))
                  (casync-pub (casync-chan) #'identity)))))

(casync-deftest-thunk casync-objects/user-data-is-not-mistaken-for-objects
    :equal '(nil nil nil (casync--reduced :value 1))
  (list (casync-reduced-p '(casync--reduced :value 1))
        (casync-channel-p '(casync--channel))
        (casync-buffer-p '(casync--fixed))
        (casync-<!! (casync-reduce (lambda (_ x) x) 0
                                   (casync-to-chan! '((casync--reduced :value 1)))))))

(defun casync-test--pbt-next-rand (state)
  "Advance deterministic 30-bit LCG STATE and return new integer state."
  (logand (+ (* state 1103515245) 12345) #x3fffffff))

(defun casync-test--strictly-increasing-subseq-p (sub full)
  "Return non-nil when SUB is a strictly increasing subsequence of FULL."
  (let ((ok t)
        (prev nil)
        (rest-full full))
    (dolist (x sub)
      (when (and prev (<= x prev))
        (setq ok nil))
      (setq prev x)
      (while (and rest-full (not (eql (car rest-full) x)))
        (setq rest-full (cdr rest-full)))
      (if rest-full
          (setq rest-full (cdr rest-full))
        (setq ok nil)))
    ok))

(defun casync-test--run-pbt-scenario (seed)
  "Run one deterministic randomized channel scenario for SEED."
  (casync-test-fresh
   (let* ((rng seed)
          (next-int (lambda (bound)
                      (setq rng (casync-test--pbt-next-rand rng))
                      (% (ash rng -4) bound)))
          (kind-idx (funcall next-int 5))
          (cap (1+ (funcall next-int 4)))
          (kind (nth kind-idx '(unbuffered fixed dropping sliding promise)))
          (ch (pcase kind
                ('unbuffered (casync-chan))
                ('fixed (casync-chan cap))
                ('dropping (casync-chan (casync-dropping-buffer cap)))
                ('sliding (casync-chan (casync-sliding-buffer cap)))
                ('promise (casync-promise-chan))))
          (aux (casync-chan 2))
          (next-id 0)
          (accepted nil)
          (taken nil)
          (cb-counts nil)
          (op-log nil))
     (dotimes (_ 45)
       (let ((op (funcall next-int 8)))
         (pcase op
           (0 ;; casync-put!
            (let* ((id (cl-incf next-id))
                   (on-caller (= (funcall next-int 2) 1))
                   (cnt (list 0)))
              (push cnt cb-counts)
              (push (list 'put! id on-caller) op-log)
              (casync-put! ch id
                           (lambda (ok)
                             (cl-incf (car cnt))
                             (when ok (push id accepted)))
                           on-caller)))
           (1 ;; casync-take!
            (let* ((on-caller (= (funcall next-int 2) 1))
                   (cnt (list 0)))
              (push cnt cb-counts)
              (push (list 'take! on-caller) op-log)
              (casync-take! ch
                            (lambda (v)
                              (cl-incf (car cnt))
                              (when v (push v taken)))
                            on-caller)))
           (2 ;; casync-offer!
            (let ((id (cl-incf next-id)))
              (push (list 'offer! id) op-log)
              (when (casync-offer! ch id)
                (push id accepted))))
           (3 ;; casync-poll!
            (push '(poll!) op-log)
            (let ((v (casync-poll! ch)))
              (when v (push v taken))))
           (4 ;; casync-alts! take via go
            (let ((cnt (list 0))
                  (use-default (= (funcall next-int 2) 1)))
              (push cnt cb-counts)
              (push (list 'alts-take use-default) op-log)
              (casync-offer! aux :aux)
              (casync-go
                (let ((res (if use-default
                               (casync-alts! (list ch aux) :default :def)
                             (casync-alts! (list ch aux)))))
                  (cl-incf (car cnt))
                  (when (and (eq (nth 1 res) ch) (nth 0 res))
                    (push (nth 0 res) taken))))))
           (5 ;; casync-alts! put via go
            (let ((id (cl-incf next-id))
                  (cnt (list 0))
                  (use-default (= (funcall next-int 2) 1)))
              (push cnt cb-counts)
              (push (list 'alts-put id use-default) op-log)
              (casync-poll! aux)
              (casync-go
                (let ((res (if use-default
                               (casync-alts! (list (list ch id) (list aux :aux))
                                             :default nil)
                             (casync-alts! (list (list ch id) (list aux :aux))))))
                  (cl-incf (car cnt))
                  (when (and (eq (nth 1 res) ch) (nth 0 res))
                    (push id accepted))))))
           (6 ;; drain one scheduler batch
            (push '(drain) op-log)
            (casync--run-pending))
           (7 ;; close channel occasionally late in run
            (when (> (funcall next-int 4) 2)
              (push '(close!) op-log)
              (casync-close! ch))))))
     ;; Close channels and drain all remaining values and callbacks.
     (casync-close! ch)
     (casync-close! aux)
     (casync-test--settle)
     (if (eq kind 'promise)
         (let ((v (casync-poll! ch)))
           (when v (push v taken)))
       (let ((done nil))
         (while (not done)
           (let ((got nil)
                 (val nil))
             (casync-take! ch (lambda (v) (setq got t val v)) t)
             (casync-test--settle)
             (if (and got val)
                 (push val taken)
               (setq done t))))))
     (casync-test--settle)
     (let ((accepted-sorted (sort (copy-sequence accepted) #'<))
           (taken-chrono (reverse taken))
           (taken-sorted (sort (copy-sequence taken) #'<))
           (bad-cb (cl-find-if (lambda (c) (> (car c) 1)) cb-counts)))
       (when bad-cb
         (error "PBT callback ran more than once (seed=%d kind=%S ops=%S)"
                seed kind (reverse op-log)))
       (when (or (casync--channel-takes ch)
                 (casync--channel-puts ch)
                 (/= casync--external-pending 0))
         (error "PBT residual channel/scheduler state (seed=%d kind=%S takes=%S puts=%S ext=%d ops=%S)"
                seed kind (casync--channel-takes ch) (casync--channel-puts ch)
                casync--external-pending (reverse op-log)))
       (pcase kind
         ((or 'unbuffered 'fixed)
          (unless (equal taken-sorted accepted-sorted)
            (error "PBT conservation mismatch (seed=%d kind=%S accepted=%S taken=%S ops=%S)"
                   seed kind accepted-sorted taken-sorted (reverse op-log))))
         ((or 'dropping 'sliding)
          (unless (casync-test--strictly-increasing-subseq-p
                   taken-sorted accepted-sorted)
            (error "PBT dropping/sliding order violation (seed=%d kind=%S accepted=%S taken=%S ops=%S)"
                   seed kind accepted-sorted taken-chrono (reverse op-log))))
         ('promise
          (if accepted-sorted
              (let ((winner (car taken-chrono)))
                (unless (and winner
                             (memql winner accepted-sorted)
                             (cl-every (lambda (x) (eql x winner)) taken-chrono))
                  (error "PBT promise mismatch (seed=%d accepted=%S taken=%S ops=%S)"
                         seed accepted-sorted taken-chrono (reverse op-log))))
            (when taken-chrono
              (error "PBT unfulfilled promise yielded value (seed=%d taken=%S ops=%S)"
                     seed taken-chrono (reverse op-log)))))))
     t)))

(cort-deftest casync-pbt/deterministic-channel-invariants
  '((:eq
     (let ((ok t))
       (dotimes (i 80)
         (unless (casync-test--run-pbt-scenario (+ 1000 (* i 37)))
           (setq ok nil)))
       ok)
     t)
    (:eq
     ;; Strict FIFO ordering check across fixed and unbuffered channels:
     ;; put slots in issue order (filtered to accepted puts) must match
     ;; take slots in issue order (filtered to non-nil takes).
     (let ((ok t))
       (dotimes (i 30)
         (casync-test-fresh
          (let* ((rng (+ 9000 (* i 53)))
                 (ch (if (cl-evenp i) (casync-chan) (casync-chan (1+ (% i 4)))))
                 (next-id 0)
                 (put-slots nil)
                 (take-slots nil))
            (dotimes (_ 40)
              (setq rng (casync-test--pbt-next-rand rng))
              (pcase (% (ash rng -4) 5)
                (0 (let* ((id (cl-incf next-id))
                          (slot (list nil)))
                     (push slot put-slots)
                     (casync-put! ch id (lambda (okp) (when okp (setcar slot id))) t)))
                (1 (let ((slot (list nil)))
                     (push slot take-slots)
                     (casync-take! ch (lambda (v) (setcar slot v)) t)))
                (2 (let ((id (cl-incf next-id)))
                     (when (casync-offer! ch id)
                       (push (list id) put-slots))))
                (3 (let ((v (casync-poll! ch)))
                     (when v
                       (push (list v) take-slots))))
                (4 (casync-test--settle))))
            (casync-close! ch)
            (casync-test--settle)
            (let ((more t))
              (while more
                (let ((v :pending))
                  (casync-take! ch (lambda (r) (setq v r)) t)
                  (casync-test--settle)
                  (if v
                      (push (list v) take-slots)
                    (setq more nil)))))
            (let ((accepted-fifo (delq nil (mapcar #'car (reverse put-slots))))
                  (taken-fifo (delq nil (mapcar #'car (reverse take-slots)))))
              (unless (equal taken-fifo accepted-fifo)
                (error "PBT FIFO violation (i=%d accepted=%S taken=%S)"
                       i accepted-fifo taken-fifo))))))
       ok)
     t)))


(provide 'casync-tests)

;;; casync-tests.el ends here
