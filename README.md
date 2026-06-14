# Custom RxJava Library

Дисциплина: Многопоточное и асинхронное программирование на Java

Тема курсовой работы: Реализация аналогичной RxJava-библиотеки

---

## Описание проекта

Разработана собственная библиотека реактивного программирования, основанная на принципах RxJava. Библиотека реализует паттерн «Наблюдатель» (Observer), поддерживает асинхронное выполнение через Schedulers, операторы преобразования данных и управление жизненным циклом подписки.

---

## Архитектура проекта

```
src/main/java/org/example/
├── Disposable.java — интерфейс отмены подписки
├── Emitter.java — интерфейс эмиттера данных
├── Main.java — демонстрационная программа
├── Observable.java — основной класс реактивного потока
├── ObservableOnSubscribe.java — функциональный интерфейс источника данных
├── Observer.java — интерфейс наблюдателя
├── SimpleDisposable.java — реализация Disposable
└── scheduler/
├── ComputationScheduler.java — планировщик для CPU-bound задач
├── IOThreadScheduler.java — планировщик для I/O операций
├── Scheduler.java — интерфейс планировщика
└── SingleThreadScheduler.java — однопоточный планировщик

src/test/java/org/example/
└── ObservableTest.java — юнит-тесты (9 тестов)
```

---

## Реализованные компоненты

### Observer

Интерфейс с тремя методами:
- `onNext(T item)` — получение элемента потока
- `onError(Throwable t)` — обработка ошибки
- `onComplete()` — завершение потока

### Observable

Основной класс. Поддерживает:
- `create(ObservableOnSubscribe)` — создание потока из источника
- `just(T... items)` — поток из переданных значений
- `range(int start, int count)` — поток чисел в диапазоне

### Операторы преобразования

- `map(Function)` — преобразует каждый элемент потока
- `filter(Predicate)` — отфильтровывает элементы по условию
- `flatMap(Function)` — преобразует элемент в новый Observable, объединяя результаты

### Управление подписками

- `subscribe(Observer)` — подписка на поток
- `Disposable` — интерфейс с методами `dispose()` и `isDisposed()`
- `SimpleDisposable` — потокобезопасная реализация на `AtomicBoolean`

---

## Schedulers

Интерфейс `Scheduler` с методами `execute(Runnable)` и `shutdown()`.

### IOThreadScheduler

- Использует `CachedThreadPool`
- Потоки-демоны с именами `IO-Thread-*`
- **Назначение:** блокирующие операции (файлы, сеть, базы данных)
- **Особенность:** создаёт новые потоки по мере необходимости, переиспользует завершившиеся

### ComputationScheduler

- Использует `FixedThreadPool` с количеством потоков = `Runtime.getRuntime().availableProcessors()`
- Потоки-демоны с именами `Computation-Thread-*`
- **Назначение:** CPU-bound вычисления
- **Особенность:** не создаёт лишних потоков, чтобы избежать накладных расходов на переключение контекста

### SingleThreadScheduler

- Использует `SingleThreadExecutor`
- Поток-демон с именем `Single-Thread-0`
- **Назначение:** последовательное выполнение задач в одном потоке
- **Особенность:** гарантирует порядок выполнения

### subscribeOn и observeOn

- `subscribeOn(Scheduler)` — задаёт поток для выполнения подписки (источника данных)
- `observeOn(Scheduler)` — задаёт поток для обработки элементов (наблюдателя)

---

## Обработка ошибок

- Ошибки, возникшие в источнике, передаются в `onError()`
- В `flatMap` реализована защита от повторного вызова `onError` через `AtomicBoolean.compareAndSet`
- Emitter проверяет `isDisposed()` перед каждым вызовом методов Observer

---

## Тестирование

Покрытие тестами — 9 юнит-тестов:

| Тест | Что проверяет |
|---|---|
| `testMapOperator` | Преобразование элементов через map |
| `testFilterOperator` | Фильтрация элементов |
| `testFlatMapOperator` | Развёртывание в новый Observable |
| `testErrorHandling` | Передача исключений в onError |
| `testDisposable` | Отмена подписки (dispose/isDisposed) |
| `testSubscribeOn` | Выполнение подписки в IO-потоке |
| `testObserveOn` | Обработка в Single-потоке |
| `testComputationScheduler` | Параллельная обработка в Computation |
| `testCombinedOperators` | Цепочка filter → map → filter |

Все тесты успешно пройдены.

---

## Демонстрация

`Main.java` содержит три демонстрационных сценария:

1. **map + filter + IO/Single Schedulers** — преобразование потока чисел с асинхронным выполнением
2. **flatMap** — развёртывание букв в комбинации с цифрами
3. **ComputationScheduler** — параллельная обработка задач


## Вывод

Разработанная библиотека демонстрирует ключевые концепции реактивного программирования:
- Паттерн Observer
- Асинхронное выполнение через Schedulers
- Операторы преобразования потоков данных (map, filter, flatMap)
- Управление жизненным циклом подписки (Disposable)
- Корректная обработка ошибок

Реализация соответствует всем требованиям курсовой работы.

Автор: Белякова О.А.