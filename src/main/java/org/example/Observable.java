package org.example;

import org.example.scheduler.Scheduler;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Predicate;

public class Observable<T> {

    private final ObservableOnSubscribe<T> source;

    private Observable(ObservableOnSubscribe<T> source) {
        this.source = source;
    }

    public static <T> Observable<T> create(ObservableOnSubscribe<T> source) {
        return new Observable<>(source);
    }

    public static <T> Observable<T> just(T... items) {
        return create(emitter -> {
            for (T item : items) {
                if (emitter.isDisposed()) return;
                emitter.onNext(item);
            }
            emitter.onComplete();
        });
    }

    public static Observable<Integer> range(int start, int count) {
        return create(emitter -> {
            for (int i = start; i < start + count; i++) {
                if (emitter.isDisposed()) return;
                emitter.onNext(i);
            }
            emitter.onComplete();
        });
    }

    public final Disposable subscribe(Observer<T> observer) {
        DefaultEmitter<T> emitter = new DefaultEmitter<>(observer);
        try {
            source.subscribe(emitter);
        } catch (Throwable t) {
            emitter.onError(t);
        }
        return emitter;
    }

    public final <R> Observable<R> map(Function<? super T, ? extends R> mapper) {
        return create(emitter ->
                this.subscribe(new Observer<T>() {
                    @Override
                    public void onNext(T item) {
                        if (emitter.isDisposed()) return;
                        try {
                            emitter.onNext(mapper.apply(item));
                        } catch (Throwable t) {
                            emitter.onError(t);
                        }
                    }

                    @Override
                    public void onError(Throwable t) {
                        emitter.onError(t);
                    }

                    @Override
                    public void onComplete() {
                        emitter.onComplete();
                    }
                })
        );
    }

    public final Observable<T> filter(Predicate<? super T> predicate) {
        return create(emitter ->
                this.subscribe(new Observer<T>() {
                    @Override
                    public void onNext(T item) {
                        if (emitter.isDisposed()) return;
                        try {
                            if (predicate.test(item)) {
                                emitter.onNext(item);
                            }
                        } catch (Throwable t) {
                            emitter.onError(t);
                        }
                    }

                    @Override
                    public void onError(Throwable t) {
                        emitter.onError(t);
                    }

                    @Override
                    public void onComplete() {
                        emitter.onComplete();
                    }
                })
        );
    }

    public final <R> Observable<R> flatMap(Function<? super T, ? extends Observable<R>> mapper) {
        return create(emitter ->
                this.subscribe(new Observer<T>() {
                    private final AtomicBoolean errorSent = new AtomicBoolean(false);

                    @Override
                    public void onNext(T item) {
                        if (emitter.isDisposed()) return;
                        try {
                            Observable<R> innerObservable = mapper.apply(item);
                            innerObservable.subscribe(new Observer<R>() {
                                @Override
                                public void onNext(R innerItem) {
                                    if (!emitter.isDisposed()) {
                                        emitter.onNext(innerItem);
                                    }
                                }

                                @Override
                                public void onError(Throwable t) {
                                    if (errorSent.compareAndSet(false, true)) {
                                        emitter.onError(t);
                                    }
                                }

                                @Override
                                public void onComplete() {
                                }
                            });
                        } catch (Throwable t) {
                            if (errorSent.compareAndSet(false, true)) {
                                emitter.onError(t);
                            }
                        }
                    }

                    @Override
                    public void onError(Throwable t) {
                        if (errorSent.compareAndSet(false, true)) {
                            emitter.onError(t);
                        }
                    }

                    @Override
                    public void onComplete() {
                        emitter.onComplete();
                    }
                })
        );
    }

    public final Observable<T> subscribeOn(Scheduler scheduler) {
        return create(emitter ->
                scheduler.execute(() -> {
                    try {
                        source.subscribe(emitter);
                    } catch (Throwable t) {
                        emitter.onError(t);
                    }
                })
        );
    }

    public final Observable<T> observeOn(Scheduler scheduler) {
        return create(emitter ->
                this.subscribe(new Observer<T>() {
                    @Override
                    public void onNext(T item) {
                        scheduler.execute(() -> {
                            if (!emitter.isDisposed()) {
                                emitter.onNext(item);
                            }
                        });
                    }

                    @Override
                    public void onError(Throwable t) {
                        scheduler.execute(() -> emitter.onError(t));
                    }

                    @Override
                    public void onComplete() {
                        scheduler.execute(emitter::onComplete);
                    }
                })
        );
    }

    private static class DefaultEmitter<T> implements Emitter<T> {
        private final Observer<T> observer;
        private final SimpleDisposable disposable = new SimpleDisposable();

        DefaultEmitter(Observer<T> observer) {
            this.observer = observer;
        }

        @Override
        public void onNext(T item) {
            if (!isDisposed()) {
                observer.onNext(item);
            }
        }

        @Override
        public void onError(Throwable t) {
            if (!isDisposed()) {
                observer.onError(t);
            }
        }

        @Override
        public void onComplete() {
            if (!isDisposed()) {
                observer.onComplete();
            }
        }

        @Override
        public void dispose() {
            disposable.dispose();
        }

        @Override
        public boolean isDisposed() {
            return disposable.isDisposed();
        }
    }
}