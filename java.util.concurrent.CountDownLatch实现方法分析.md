## 引言
先来段测试用例。当await方法被执行且countDown方法没有执行到count次，所有调用await的worker instance线程会被阻塞。当countDown方法被执行count次之后，await方法被唤醒。
```
public class Test {
	private static class Worker implements Runnable {
		private CountDownLatch latch;
		public Worker(CountDownLatch latch) {
			this.latch = latch;
		}
		@Override
		public void run() {
			try {
				latch.await();
			} catch (Exception e) {
				// TODO Auto-generated catch block
				e.printStackTrace();
			}
		}
	}
	public static void main(String[] args) throws Exception {
                int count = 1;
		CountDownLatch latch = new CountDownLatch(count);
		new Thread(new Worker(latch)).start();
		new Thread(new Worker(latch)).start();
		new Thread(new Worker(latch)).start();
		Thread.sleep(10000);
		latch.countDown();
		latch.await();
	}
}
```

## Step by step
### 外层结构
我们先来看看CountDownLatch的构造体和await以及countDown方法。可以看出，CountDownLatch完全依靠Sync来实现功能。
```
    public CountDownLatch(int count) {
        if (count < 0) throw new IllegalArgumentException("count < 0");
        this.sync = new Sync(count);
    }
    public void await() throws InterruptedException {
        sync.acquireSharedInterruptibly(1);
    }
    public boolean await(long timeout, TimeUnit unit)
        throws InterruptedException {
        return sync.tryAcquireSharedNanos(1, unit.toNanos(timeout));
    }
```
他实例化了一个Sync对象出来，他是AbstractQueuedSynchronizer的子类。他的源码如下：
```
    private static final class Sync extends AbstractQueuedSynchronizer {
        private static final long serialVersionUID = 4982264981922014374L;

        Sync(int count) {
            setState(count);
        }

        int getCount() {
            return getState();
        }

        protected int tryAcquireShared(int acquires) {
            return (getState() == 0) ? 1 : -1;
        }

        protected boolean tryReleaseShared(int releases) {
            // Decrement count; signal when transition to zero
            for (;;) {
                int c = getState();
                if (c == 0)
                    return false;
                int nextc = c-1;
                if (compareAndSetState(c, nextc))
                    return nextc == 0;
            }
        }
    }

```
可以看出，CountDownLatch，利用AbstractQueuedSynchronizer 提供的state功能来加锁。state就是传入的count，当试图去得到锁的时候(调用tryAcquireShared方法)，主要去看state是否为0，如果不为0，则加锁，park住当前thread.调用countDown方法，则state会减去1，当state=0，则唤醒等待队列中的线程。

### 实现的几个关键点
看到这里其实还只是浮于表面，本文主要围绕几个关键点(问题)展开分析。
1. 如何保证state的可见性和原子性？
2. 如果有多个thread同时被锁住，如何实现thread的等待队列
3. 如果state==0，如何利用队列唤醒所有的等待线程

## 如何保证state的可见性和原子性？
我们从AbstractQueuedSynchronizer 中摘抄关键代码如下
```
    // volatile定义保证了变量的可见性
    private volatile int state;

    // unsafe取出state offset，利用cas实现变量的原子性
    private static final Unsafe unsafe = Unsafe.getUnsafe();
    private static final long stateOffset;
    static {
        try {
            stateOffset = unsafe.objectFieldOffset
                (AbstractQueuedSynchronizer.class.getDeclaredField("state"));
        } catch(Exception e) {}
    }
    protected final boolean compareAndSetState(int expect, int update) {
        return unsafe.compareAndSwapInt(this, stateOffset, expect, update);
    }
```
