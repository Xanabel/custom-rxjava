package org.example;

import org.example.scheduler.ComputationScheduler;
import org.example.scheduler.IOThreadScheduler;
import org.example.scheduler.SingleThreadScheduler;

public class Main {

    public static void main(String[] args) throws InterruptedException {

        System.out.println("========== ДЕМО 1: map + filter + IO Scheduler ==========");

        Observable.range(1, 10)
                .filter(x -> x % 2 != 0)
                .map(x -> x * 10)
                .subscribeOn(new IOThreadScheduler())
                .observeOn(new SingleThreadScheduler())
                .subscribe(new Observer<Integer>() {
                    @Override
                    public void onNext(Integer item) {
                        System.out.println("[onNext] " + item + " | поток: " + Thread.currentThread().getName());
                    }

                    @Override
                    public void onError(Throwable t) {
                        System.out.println("[onError] " + t.getMessage());
                    }

                    @Override
                    public void onComplete() {
                        System.out.println("[onComplete] поток: " + Thread.currentThread().getName());
                    }
                });

        Thread.sleep(1000);

        System.out.println("\n========== ДЕМО 2: flatMap ==========");

        Observable.just("A", "B", "C")
                .flatMap(letter -> Observable.just(letter + "1", letter + "2", letter + "3"))
                .subscribe(new Observer<String>() {
                    @Override
                    public void onNext(String item) {
                        System.out.println("[onNext] " + item);
                    }

                    @Override
                    public void onError(Throwable t) {
                        System.out.println("[onError] " + t.getMessage());
                    }

                    @Override
                    public void onComplete() {
                        System.out.println("[onComplete]");
                    }
                });

        Thread.sleep(500);

        System.out.println("\n========== ДЕМО 3: Computation Scheduler ==========");

        Observable.just("Task 1", "Task 2", "Task 3")
                .observeOn(new ComputationScheduler())
                .subscribe(new Observer<String>() {
                    @Override
                    public void onNext(String item) {
                        System.out.println("[onNext] " + item + " | поток: " + Thread.currentThread().getName());
                    }

                    @Override
                    public void onError(Throwable t) {
                        System.out.println("[onError] " + t.getMessage());
                    }

                    @Override
                    public void onComplete() {
                        System.out.println("[onComplete] поток: " + Thread.currentThread().getName());
                    }
                });

        Thread.sleep(500);
        System.out.println("\nВсе демонстрации завершены.");
    }
}