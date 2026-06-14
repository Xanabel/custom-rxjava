package org.example;

import org.example.scheduler.ComputationScheduler;
import org.example.scheduler.IOThreadScheduler;
import org.example.scheduler.SingleThreadScheduler;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

public class ObservableTest {

    @Test
    void testMapOperator() {
        List<Integer> results = new ArrayList<>();

        Observable.just(1, 2, 3)
                .map(item -> item * 10)
                .subscribe(new Observer<Integer>() {
                    @Override public void onNext(Integer item) { results.add(item); }
                    @Override public void onError(Throwable t) { fail("Error: " + t.getMessage()); }
                    @Override public void onComplete() {}
                });

        assertEquals(List.of(10, 20, 30), results);
    }

    @Test
    void testFilterOperator() {
        List<Integer> results = new ArrayList<>();

        Observable.range(1, 10)
                .filter(item -> item % 2 == 0)
                .subscribe(new Observer<Integer>() {
                    @Override public void onNext(Integer item) { results.add(item); }
                    @Override public void onError(Throwable t) { fail("Error: " + t.getMessage()); }
                    @Override public void onComplete() {}
                });

        assertEquals(List.of(2, 4, 6, 8, 10), results);
    }

    @Test
    void testFlatMapOperator() {
        List<String> results = new ArrayList<>();

        Observable.<String>just("A", "B", "C")
                .<String>flatMap(letter -> Observable.just(letter + "1", letter + "2"))
                .subscribe(new Observer<String>() {
                    @Override public void onNext(String item) { results.add(item); }
                    @Override public void onError(Throwable t) { fail("Error: " + t.getMessage()); }
                    @Override public void onComplete() {}
                });

        assertEquals(6, results.size());
        assertTrue(results.contains("A1"));
        assertTrue(results.contains("C2"));
    }

    @Test
    void testErrorHandling() {
        List<String> errors = new ArrayList<>();

        Observable.<String>create(emitter -> {
            emitter.onNext("OK");
            throw new RuntimeException("Test error");
        }).subscribe(new Observer<String>() {
            @Override public void onNext(String item) {}
            @Override public void onError(Throwable t) { errors.add(t.getMessage()); }
            @Override public void onComplete() { fail("Should not complete"); }
        });

        assertEquals(1, errors.size());
        assertEquals("Test error", errors.get(0));
    }

    @Test
    void testDisposable() {
        SimpleDisposable disposable = new SimpleDisposable();
        assertFalse(disposable.isDisposed());
        disposable.dispose();
        assertTrue(disposable.isDisposed());
    }

    @Test
    void testSubscribeOn() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        List<String> threadNames = new ArrayList<>();

        Observable.just("Hello")
                .subscribeOn(new IOThreadScheduler())
                .subscribe(new Observer<String>() {
                    @Override public void onNext(String item) {
                        threadNames.add(Thread.currentThread().getName());
                        latch.countDown();
                    }
                    @Override public void onError(Throwable t) { fail("Error: " + t.getMessage()); }
                    @Override public void onComplete() {}
                });

        latch.await(2, TimeUnit.SECONDS);
        assertEquals(1, threadNames.size());
        assertTrue(threadNames.get(0).startsWith("IO-Thread"));
    }

    @Test
    void testObserveOn() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        List<String> threadNames = new ArrayList<>();

        Observable.just("World")
                .observeOn(new SingleThreadScheduler())
                .subscribe(new Observer<String>() {
                    @Override public void onNext(String item) {
                        threadNames.add(Thread.currentThread().getName());
                        latch.countDown();
                    }
                    @Override public void onError(Throwable t) { fail("Error: " + t.getMessage()); }
                    @Override public void onComplete() {}
                });

        latch.await(2, TimeUnit.SECONDS);
        assertEquals(1, threadNames.size());
        assertEquals("Single-Thread-0", threadNames.get(0));
    }

    @Test
    void testComputationScheduler() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(3);
        List<String> threadNames = new ArrayList<>();

        for (int i = 0; i < 3; i++) {
            Observable.just("Task " + i)
                    .observeOn(new ComputationScheduler())
                    .subscribe(new Observer<String>() {
                        @Override public void onNext(String item) {
                            threadNames.add(Thread.currentThread().getName());
                            latch.countDown();
                        }
                        @Override public void onError(Throwable t) { fail("Error: " + t.getMessage()); }
                        @Override public void onComplete() {}
                    });
        }

        latch.await(2, TimeUnit.SECONDS);
        assertEquals(3, threadNames.size());
        threadNames.forEach(name -> assertTrue(name.startsWith("Computation-Thread")));
    }

    @Test
    void testCombinedOperators() {
        List<Integer> results = new ArrayList<>();

        Observable.range(1, 10)
                .filter(x -> x % 2 != 0)
                .map(x -> x * 10)
                .filter(x -> x > 30)
                .subscribe(new Observer<Integer>() {
                    @Override public void onNext(Integer item) { results.add(item); }
                    @Override public void onError(Throwable t) { fail("Error: " + t.getMessage()); }
                    @Override public void onComplete() {}
                });

        assertEquals(List.of(50, 70, 90), results);
    }
}