#pragma once
// Whether workers can be compiled with AVX2 and BMI.
static inline int dd_cpu_v3(void) {
#ifdef __x86_64__
    __builtin_cpu_init();
    return __builtin_cpu_supports("x86-64-v3") != 0;
#else
    return 0;
#endif
}
