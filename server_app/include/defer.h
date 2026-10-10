#ifndef KVSTORE_DEFER_H
#define KVSTORE_DEFER_H

/*
 * Exit_Space —— 作用域结束时自动执行的清理块（GCC / Clang 通用）
 *
 * 用途：避免在每个 return 前重复写 free/close 等收尾代码。无论函数从哪个
 * 分支返回（包括提前 return），紧跟 Exit_Space 的代码块都会在当前作用域
 * 结束时被自动执行。
 *
 * 用法（注意结尾必须带分号 ;）：
 *     char *buf = malloc(n);
 *     Exit_Space {
 *         free(buf);
 *     };                    // <- 分号不能少
 *     ...
 *     if (err) return -1;   // 这里也会先执行上面的清理块
 *     return 0;             // 正常返回同样执行
 *
 * 实现：
 *   - GCC ：嵌套函数 + __attribute__((cleanup))（GNU 扩展）。
 *   - Clang：block(^{}) + __attribute__((cleanup))，编译需加 -fblocks。
 *           为避免依赖 libBlocksRuntime，本头自带 _NSConcreteStackBlock 桩符号，
 *           仅适用于“不逃逸”的栈 block（清理块只在本作用域内被调用，不会被
 *           Block_copy 拷到堆上）——defer 场景正好满足。
 *
 * 注意：
 *   1. 结尾必须有分号 ;（Clang 下清理块是一条 block 赋值语句）。
 *   2. 清理块里用到的局部变量必须在 Exit_Space 之前声明，且：
 *        - GCC ：按引用捕获，取的是作用域结束那一刻的值；
 *        - Clang：按值捕获，取的是写下 Exit_Space 那一刻的快照，且块内只读
 *                （若要在块内写回外部变量，需把它声明为 __block）。
 *      “读取一个指针并释放它”这类最常见用法，两者行为一致。
 *   3. 同一作用域可写多个 Exit_Space，执行顺序与变量析构一致：后声明的先执行。
 *   4. 块内不要再 return / goto 跳出函数。
 */

#define _DEFER_CONCAT_(a, b) a##b
#define _DEFER_CONCAT(a, b) _DEFER_CONCAT_(a, b)

#if defined(__clang__)

/* 自带桩符号，避免链接 libBlocksRuntime；weak 允许多个 .c 同时包含本头文件 */
__attribute__((weak)) void *_NSConcreteStackBlock[32];

static inline void _defer_run(void (^*_blk)(void)) { (*_blk)(); }

#define Exit_Space                                   \
    __attribute__((cleanup(_defer_run), unused))     \
    void (^_DEFER_CONCAT(_defer_blk_, __LINE__))(void) = ^

#else /* GCC */

#define _DEFER_IMPL(fn, var)                            \
    auto void fn(int *);                                \
    __attribute__((cleanup(fn), unused)) int var;       \
    void fn(int *_defer_unused __attribute__((unused)))

#define Exit_Space \
    _DEFER_IMPL(_DEFER_CONCAT(_defer_fn_, __LINE__), _DEFER_CONCAT(_defer_var_, __LINE__))

#endif

#endif /* KVSTORE_DEFER_H */
