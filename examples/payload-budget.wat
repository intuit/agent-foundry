;; Return a routing decision without copying the payload into the result.
;; The demo uses a small threshold so both paths are easy to exercise.
(module
  (memory (export "memory") 1)
  (data (i32.const 0) "{\"large\":false}")
  (data (i32.const 32) "{\"large\":true}")

  ;; Keep the first 64 bytes for the two immutable JSON responses.
  (func (export "alloc") (param $len i32) (result i32)
    (if (i32.gt_u (local.get $len) (i32.const 65472)) (then unreachable))
    (i32.const 64))

  (func (export "handle") (param $ptr i32) (param $len i32) (result i64)
    ;; The high 32 bits hold the response address and the low 32 its length.
    (if (result i64) (i32.gt_u (local.get $len) (i32.const 32))
      (then (i64.or (i64.shl (i64.const 32) (i64.const 32)) (i64.const 14)))
      (else (i64.const 15)))))
