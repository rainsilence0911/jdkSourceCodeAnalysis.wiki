## 引言
CyclicBarrier能够实现所有的线程等待某个事件发生，当某个事件发生的时候所有的线程一起往下执行。

因为实现方法比CountDownLatch简单太多，所以直接贴源码

## 重要的源码
```java
    private int dowait(boolean timed, long nanos)
        throws InterruptedException, BrokenBarrierException,
               TimeoutException {
        final ReentrantLock lock = this.lock;
        // 这里类似于synchronized机制
        lock.lock();
        try {
            final Generation g = generation;

            if (g.broken)
                throw new BrokenBarrierException();

            if (Thread.interrupted()) {
                breakBarrier();
                throw new InterruptedException();
            }

            int index = --count;
            // 如果count不为0，则进入wait状态
            // 如果为0，唤醒所有的线程(signAll),执行barrierCommand方法并返回
            if (index == 0) {  // tripped
                boolean ranAction = false;
                try {
                    final Runnable command = barrierCommand;
                    if (command != null)
                        command.run();
                    ranAction = true;
                    nextGeneration();
                    return 0;
                } finally {
                    if (!ranAction)
                        breakBarrier();
                }
            }

            // loop until tripped, broken, interrupted, or timed out
            for (;;) {
                try {
                    if (!timed)
                        // 这里调用LockSupport.park(this)
                        trip.await();
                    else if (nanos > 0L)
                        nanos = trip.awaitNanos(nanos);
                } catch (InterruptedException ie) {
                    if (g == generation && ! g.broken) {
                        breakBarrier();
                        throw ie;
                    } else {
                        // We're about to finish waiting even if we had not
                        // been interrupted, so this interrupt is deemed to
                        // "belong" to subsequent execution.
                        Thread.currentThread().interrupt();
                    }
                }

                if (g.broken)
                    throw new BrokenBarrierException();

                if (g != generation)
                    return index;

                if (timed && nanos <= 0L) {
                    breakBarrier();
                    throw new TimeoutException();
                }
            }
        } finally {
            lock.unlock();
        }
    }
```

## 如何保证count的原子性和可见性？
```java
private int count;

synchronized setCount(int count) {
    this.count = count;
}

synchronized getCount(int count) {
    return this.count;
}
```
jmm 规范中规定，同步块中的变量满足原子性和可见性。不需要使用volatile关键字
