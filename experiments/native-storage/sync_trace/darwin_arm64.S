    .text
    .p2align 2
    .globl _relay_trace_fcntl
_relay_trace_fcntl:
    // darwin_arm64.c checks the command value against the SDK header.
    cmp w1, #51
    b.ne 1f
    // fcntl has two fixed arguments. The Darwin arm64 ABI passes optional
    // variadic arguments on the stack. Restore that stack before tail-call.
    stp x0, x1, [sp, #-16]!
    stp x29, x30, [sp, #-16]!
    bl _relay_record_fullsync
    ldp x29, x30, [sp], #16
    ldp x0, x1, [sp], #16
1:
    b _fcntl
