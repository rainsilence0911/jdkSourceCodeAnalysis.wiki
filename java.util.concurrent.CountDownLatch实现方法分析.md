## 引言
先来段测试用例。当await方法被执行且countDown方法没有执行到count次，所有调用await的worker instance线程会被阻塞。当countDown方法被执行count次之后，await方法被唤醒。
```java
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
```java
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
```java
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
可以看出，CountDownLatch实现的主线是利用AbstractQueuedSynchronizer 提供的state功能来加锁。state就是传入的count。调用await方法会试图去判断state是否为0，如果不为0，则加锁，park住当前线程。调用countDown方法，则state会减去1，当state=0，则唤醒等待队列中的线程。

### 实现的几个关键点
看到这里其实还只是浮于表面，本文主要围绕几个关键点(问题)展开分析。
1. 如何保证state的可见性和原子性？
2. 如果有多个thread同时被锁住，如何实现thread的等待队列
3. 如果state==0，如何利用队列唤醒所有的等待线程

第一个问题比较简单，第二第三个问题需要结合await方法和countDown方法的实现逻辑去回答。

## 如何保证state的可见性和原子性？
我们从AbstractQueuedSynchronizer 中摘抄关键代码如下
```java
    // volatile定义保证了变量的可见性
    private volatile int state;

    // unsafe取出state offset，利用cas操作实现变量的原子性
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
通过volatile变量来保证可见性。处理器为了提高处理速度，不直接和内存进行通讯，而是先将系统内存的数据读到内部缓存（L1,L2或其他）后再进行操作，但操作完之后不知道何时会写到内存，如果对声明了Volatile变量进行写操作，JVM就会向处理器发送一条Lock前缀的指令，将这个变量所在缓存行的数据写回到系统内存。但是就算写回到内存，如果其他处理器缓存的值还是旧的，再执行计算操作就会有问题，所以在多处理器下，为了保证各个处理器的缓存是一致的，就会实现缓存一致性协议，每个处理器通过嗅探在总线上传播的数据来检查自己缓存的值是不是过期了，当处理器发现自己缓存行对应的内存地址被修改，就会将当前处理器的缓存行设置成无效状态，当处理器要对这个数据进行修改操作的时候，会强制重新从系统内存里把数据读到处理器缓存里。

## await线
```java
    // CountDownLatch.java
    public void await() throws InterruptedException {
        sync.acquireSharedInterruptibly(1);
    }

    // AbstractQueuedSynchronizer.java
    // acquireSharedInterruptibly的实现
    public final void acquireSharedInterruptibly(int arg)
            throws InterruptedException {
        // 判断线程是否已经中断，如果是，则抛出异常。这里不是重点
        if (Thread.interrupted())
            throw new InterruptedException();
        // tryAcquireShared实现逻辑太简单，这里篇幅原因不贴了。
        // 大致逻辑是取出state看一看，是否为0，如果为0，则返回1,否则返回-1
        // 如果需要锁，则小于0，否则大于0
        if (tryAcquireShared(arg) < 0)
            // 重点在这里
            doAcquireSharedInterruptibly(arg);
    }

    private void doAcquireSharedInterruptibly(int arg)
        throws InterruptedException {
        final Node node = addWaiter(Node.SHARED);
        boolean failed = true;
        try {
            // 当前线程如果被唤醒，需要重新判断state的值，如果为0，
            // 需要唤醒node.next中的线程，所以这里需要死循环。
            for (;;) {
                final Node p = node.predecessor();
                // 这个if分支只有在countDown完成之后才有意义（精髓）。
                // 这里之所以是判断node.predecessor是否是head，
                // 是因为唤醒的顺序是从head.next开始的，
                // 那么next的线程被唤醒后要负责触发unpark head.next.next的线程，
                // 所以他必须判断自己的prev是不是head。
                // 如果是，并且state已经是0，妥妥的countDown结束的条件啊。
                // 那么将自己变成head，并且准备unpark 自己的next线程
                if (p == head) {
                    int r = tryAcquireShared(arg);
                    if (r >= 0) {
                        // 如果state=0，唤醒(unpark)next线程。
                        setHeadAndPropagate(node, r);
                        p.next = null; // help GC
                        failed = false;
                        return;
                    }
                }
                // wait逻辑主要在这里。
                if (shouldParkAfterFailedAcquire(p, node) &&
                    parkAndCheckInterrupt())
                    throw new InterruptedException();
            }
        } finally {
            if (failed)
                cancelAcquire(node);
        }
    }
    // 利用LockSupport.park将当前线程lock住。
    private final boolean parkAndCheckInterrupt() {
        LockSupport.park(this);
        return Thread.interrupted();
    }

    // 这个方法主要是将当前线程加入到等待队列中。head是一个空node。
    private Node addWaiter(Node mode) {
        // 为当前线程创建一个node
        Node node = new Node(Thread.currentThread(), mode);
        // 下面的代码将当前Node挂到了队列的末尾
        Node pred = tail;
        if (pred != null) {
            node.prev = pred;
            if (compareAndSetTail(pred, node)) {
                pred.next = node;
                return node;
            }
        }
        enq(node);
        return node;
    }
```
## countDown线
和await线比起来，countDown实现就真的很简单了。
```java
    // countDown方法只有一句执行语句：releaseShard
    public final boolean releaseShared(int arg) {
        // 对state做cas操作，state = state - 1
        // 如果state == 0，则返回true,否则false
        if (tryReleaseShared(arg)) {
            doReleaseShared();
            return true;
        }
        return false;
    }
    protected boolean tryReleaseShared(int releases) {
        for (;;) {
            int c = getState();
            if (c == 0)
                return false;
            int nextc = c-1;
            if (compareAndSetState(c, nextc))
                return nextc == 0;
        }
    }
    private void doReleaseShared() {
        for (;;) {
            Node h = head;
            if (h != null && h != tail) {
                int ws = h.waitStatus;
                // 判断节点是否处于等待状态，如果是，执行unpark
                if (ws == Node.SIGNAL) {
                    if (!compareAndSetWaitStatus(h, Node.SIGNAL, 0))
                        continue;            // loop to recheck cases
                    unparkSuccessor(h);
                }
                else if (ws == 0 &&
                         !compareAndSetWaitStatus(h, 0, Node.PROPAGATE))
                    continue;                // loop on failed CAS
            }
            if (h == head)                   // loop if head changed
                break;
        }
    }
    private void unparkSuccessor(Node node) {

        int ws = node.waitStatus;
        if (ws < 0)
            compareAndSetWaitStatus(node, ws, 0);

        // 这里的node就是外面的head
        Node s = node.next;
        // 如果head的next处于cancel状态，则从tail开始找到waitStatus<0的节点。
        if (s == null || s.waitStatus > 0) {
            s = null;
            for (Node t = tail; t != null && t != node; t = t.prev)
                if (t.waitStatus <= 0)
                    s = t;
        }
        // 解锁线程，解锁之后将会继续执行doAcquireSharedInterruptibly中for死循环的部分，
        // 直至进入setHeadAndPropagate方法
        if (s != null)
            LockSupport.unpark(s.thread);
    }
```
