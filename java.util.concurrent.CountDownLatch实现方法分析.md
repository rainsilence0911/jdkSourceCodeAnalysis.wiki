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

