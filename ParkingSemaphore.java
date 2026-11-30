import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;

public class ParkingSemaphore {

    private static final class SpinLock {
        private final AtomicBoolean busy = new AtomicBoolean();

        void lock() {
            while (!busy.compareAndSet(false, true)) { // volatile-чтение
                Thread.onSpinWait();
            }
        }

        void unlock() {
            busy.set(false); // volatile-запись
        }
    }

    private static final class Node {
        final Thread thread;
        final int need;
        volatile boolean ready;

        Node(Thread thread, int need) {
            this.thread = thread;
            this.need = need;
        }
    }

    private final SpinLock spin = new SpinLock();
    private final ArrayDeque<Node> queue = new ArrayDeque<>();
    private int permits;

    public ParkingSemaphore(int permits) {
        if (permits < 0) {
            throw new IllegalArgumentException("permits должен быть >= 0");
        }
        this.permits = permits;
    }

    public void acquire(int n) {
        if (n <= 0) {
            throw new IllegalArgumentException("n должен быть > 0");
        }
        Node me = new Node(Thread.currentThread(), n);

        spin.lock();
        try {
            if (queue.isEmpty() && permits >= n) {
                permits -= n;
                return;
            }
            queue.addLast(me);
        } finally {
            spin.unlock();
        }

        boolean wasInterrupted = false;
        while (!me.ready) {   // volatile-чтение
            LockSupport.park();
            if (Thread.interrupted()) {
                wasInterrupted = true;
            }
        }
        if (wasInterrupted) {
            Thread.currentThread().interrupt();
        }
    }

    public void release(int n) {
        if (n <= 0) {
            throw new IllegalArgumentException("n должен быть > 0");
        }
        List<Thread> wake = new ArrayList<>();
        spin.lock();
        try {
            permits += n;
            while (!queue.isEmpty() && permits >= queue.getFirst().need) {
                Node first = queue.removeFirst();
                permits -= first.need;
                first.ready = true;   // volatile-запись
                wake.add(first.thread);
            }
        } finally {
            spin.unlock();
        }
        for (Thread t : wake) {
            LockSupport.unpark(t);
        }
    }

    public int availablePermits() {
        spin.lock();
        int result = permits;
        spin.unlock();
        return result;
    }

    public static void main(String[] args) throws Exception {

        // Проверка 1: второй поток ждёт, пока занято, и входит после release.
        ParkingSemaphore s = new ParkingSemaphore(1);
        s.acquire(1);

        final boolean[] entered = new boolean[1];
        Thread second = new Thread(() -> {
            s.acquire(1);
            entered[0] = true;
            s.release(1);
        });
        second.start();

        Thread.sleep(300);
        if (entered[0]) {
            throw new AssertionError("второй поток должен ждать разрешения");
        }

        s.release(1);
        second.join(5000);
        if (!entered[0]) {
            throw new AssertionError("второй поток должен войти после release");
        }
        if (s.availablePermits() != 1) {
            throw new AssertionError("разрешение должно вернуться");
        }
        System.out.println("OK: второй поток подождал и вошёл, разрешение вернулось");

        // Проверка 2: acquire(2) ждёт ровно два разрешения.
        ParkingSemaphore two = new ParkingSemaphore(0);
        final boolean[] pairIn = new boolean[1];
        Thread pairWaiter = new Thread(() -> {
            two.acquire(2);
            pairIn[0] = true;
            two.release(2);
        });
        pairWaiter.start();
        Thread.sleep(300);
        two.release(1);
        Thread.sleep(200);
        if (pairIn[0]) {
            throw new AssertionError("acquire(2) должен ждать два разрешения");
        }
        two.release(1);
        pairWaiter.join(5000);
        if (!pairIn[0]) {
            throw new AssertionError("acquire(2) должен пройти после двух разрешений");
        }
        if (two.availablePermits() != 2) {
            throw new AssertionError("оба разрешения должны вернуться");
        }
        System.out.println("OK: acquire(2) ждёт два разрешения");

        // Проверка 3: interrupt не отменяет ожидание, флаг восстанавливается.
        ParkingSemaphore block = new ParkingSemaphore(0);
        final boolean[] flagSeen = new boolean[1];
        Thread blocked = new Thread(() -> {
            block.acquire(1);
            flagSeen[0] = Thread.currentThread().isInterrupted();
            block.release(1);
        });
        blocked.start();
        Thread.sleep(300);
        blocked.interrupt();
        Thread.sleep(200);
        if (!blocked.isAlive()) {
            throw new AssertionError("interrupt не должен отменять ожидание");
        }
        block.release(1);
        blocked.join(5000);
        if (!flagSeen[0]) {
            throw new AssertionError("флаг interrupt должен восстановиться");
        }
        System.out.println("OK: interrupt не отменяет ожидание");

        // Проверка 4: release(2) будит оба ждущих потока сразу.
        ParkingSemaphore pair = new ParkingSemaphore(0);
        final boolean[] flags = new boolean[2];
        Thread[] waiters = new Thread[2];
        for (int i = 0; i < waiters.length; i++) {
            final int id = i;
            waiters[i] = new Thread(() -> {
                pair.acquire(1);
                flags[id] = true;
            });
            waiters[i].start();
        }
        Thread.sleep(300);
        if (flags[0] || flags[1]) {
            throw new AssertionError("оба потока должны ждать, пока нет разрешений");
        }
        pair.release(2);
        for (Thread w : waiters) {
            w.join(5000);
            if (w.isAlive()) {
                throw new AssertionError("оба потока должны проснуться после release(2)");
            }
        }
        if (!flags[0] || !flags[1]) {
            throw new AssertionError("release(2) должен разбудить обоих ждущих");
        }
        if (pair.availablePermits() != 0) {
            throw new AssertionError("оба разрешения должны быть заняты");
        }
        pair.release(2);
        if (pair.availablePermits() != 2) {
            throw new AssertionError("оба разрешения должны вернуться");
        }
        System.out.println("OK: release(2) будит обоих ждущих");
    }
}
