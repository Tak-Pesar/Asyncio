<h1 align = 'center'>
  Asyncio Concurrency
</h1>

<p align = 'center'>
  Tasks , cancellation , structured concurrency and synchronization on top of the Asyncio loop
</p>

* * *

## 🧩 Overview

Everything in this document lives in `Tak\Asyncio` and `Tak\Asyncio\Sync` and behaves the same on **Revolt** Fibers and on **Swoole** Coroutines

| Piece | Purpose |
|------------|------------|
| `async()` , `Future` | Run a callable in the background and await its result |
| `spawn()` , `Task` | The same with an identity , a status , a parent and a cancellation of its own |
| `Cancellation` | `DeferredCancellation` , `TimeoutCancellation` , `CompositeCancellation` |
| `TaskGroup` | Structured concurrency with a failure policy , a concurrency limit , a deadline and supervision |
| `all()` , `settle()` , `race()` , `first()` , `any()` , `map()` , `filter()` , `timeout()` , `retry()` | Combinators |
| `Flow` | Lazy asynchronous streams with backpressure |
| `Sync\Mutex` , `Semaphore` , `RwLock` , `Queue` , `Channel` , `Event` , `Latch` , `Barrier` , `RateLimiter` | Synchronization between tasks |

* * *

## 🚀 Futures and tasks

```php
<?php

require 'vendor/autoload.php';

use Tak\Asyncio\Loop;

use Tak\Asyncio\Task;

use function Tak\Asyncio\async;

use function Tak\Asyncio\spawn;

use function Tak\Asyncio\await;

use function Tak\Asyncio\delay;

async(function() : void {
    $future = async(function(int $a,int $b) : int {
        delay(0.1);
        return $a + $b;
    },2,3);
    echo $future->await() , PHP_EOL;

    $task = spawn(function() : string {
        delay(5);
        return 'never';
    });
    echo $task->getId() , ' ' , $task->getStatus() , PHP_EOL;
    $task->cancel();
    $task->join();
    echo $task->getStatus() , PHP_EOL;

    var_dump(await([async(fn() : int => 1),async(fn() : int => 2)]));
});

Loop::run();
```

- `async($callback,...$arguments)` returns a `Future` , `await($cancellation)` waits for it , `isComplete()` , `ignore()` , `catch()` , `finally()` and `done()` observe it
- `spawn($callback,...$arguments)` returns a `Task` , which is a `Future` with `getId()` , `getName()` , `getParent()` , `getStatus()` ( `pending` , `running` , `done` , `failed` , `cancelled` ) , `getResult()` , `getError()` , `isFinished()` , `isCancelled()` , `cancel()` and `join()`
- `join()` waits until the task has finished and never throws , `await()` returns the result or throws the failure
- `Task::create($callback,$arguments,$cancellation,$name)` gives a task a name and an outer cancellation
- `Task::current()` is the task the code runs in , `cancellation()` is its cancellation
- A task that is cancelled also cancels the tasks that were spawned inside it
- A `DeferredFuture` is a future that is completed by hand with `complete($value)` or `error($throwable)`

On Swoole a new task runs at once until it suspends for the first time , on Revolt it starts on the next tick of the loop. Code that only relies on awaiting is not affected by the difference

* * *

## 🛑 Cancellation

```php
use Tak\Asyncio\DeferredCancellation;

use Tak\Asyncio\TimeoutCancellation;

use Tak\Asyncio\CompositeCancellation;

use Tak\Asyncio\Errors\TimeoutError;

use Tak\Asyncio\Errors\CancelledError;

use function Tak\Asyncio\delay;

use function Tak\Asyncio\timeout;

use function Tak\Asyncio\withCancellation;

$manual = new DeferredCancellation;

$deadline = new TimeoutCancellation(2);

$either = new CompositeCancellation($manual,$deadline);

try {
    delay(10,$either);
} catch(TimeoutError $error){
    echo 'two seconds passed' , PHP_EOL;
} catch(CancelledError $error){
    echo 'cancelled by hand' , PHP_EOL;
}

$value = timeout(fn() : string => slowCall(),1.5);

$value = withCancellation(fn() : string => slowCall(),$manual);
```

- Every blocking call of the library accepts a `Cancellation` or a timeout , sockets , DNS , HTTP , processes , queues , locks and database queries included
- Inside a task every such call also listens to the cancellation of the task itself , so `$task->cancel()` wakes the call it is waiting in
- A cancelled wait throws `Errors\CancelledError` , a deadline throws `Errors\TimeoutError` , a closed object throws `Errors\ClosedError`
- `TimeoutError` extends `\Error` and `CancelledError` extends `\RuntimeException` , so a plain `catch(\Exception)` does not swallow a timeout
- Cleanup belongs in `finally` , it runs when a task is cancelled

* * *

## 🌳 Structured concurrency

```php
use Tak\Asyncio\TaskGroup;

use Tak\Asyncio\FailurePolicy;

use function Tak\Asyncio\delay;

$pages = TaskGroup::scope(function(TaskGroup $group) : array {
    $first = $group->spawn(fn() : string => fetch('/a'));
    $second = $group->spawn(fn() : string => fetch('/b'));
    return [$first->await(),$second->await()];
},concurrency : 8,timeout : 10);

$group = new TaskGroup(FailurePolicy::Collect);

foreach($jobs as $job){
    $group->spawn(fn() : mixed => $job->run());
}

$results = $group->join();
```

| Policy | When a task fails |
|------------|------------|
| `FailurePolicy::Cancel` | The other tasks are cancelled and `join()` throws the first failure , this is the default |
| `FailurePolicy::Collect` | The others keep running and `join()` throws a `CompositeError` with every failure |
| `FailurePolicy::Ignore` | The failure is kept in `getErrors()` and `join()` returns the results of the others |

- `TaskGroup::scope()` never returns before every task of the group has finished , whether the callback returned or threw
- `concurrency` limits how many tasks of the group run at once , `timeout` cancels the group when it passes , `cancellation` links the group to an outer one
- `supervise($callback,$restarts,$backoff,$limit)` restarts a task that fails , with exponential backoff , at most `$restarts` times ( `-1` is forever )
- `shutdown($grace)` gives the tasks some time and cancels what is left , `cancel()` cancels at once , `wait()` waits without throwing
- `getTasks()` , `getResults()` , `getErrors()` , `count()` , `isCancelled()` and `isClosed()` inspect the group

* * *

## 🧮 Combinators

```php
use function Tak\Asyncio\all;

use function Tak\Asyncio\any;

use function Tak\Asyncio\map;

use function Tak\Asyncio\race;

use function Tak\Asyncio\first;

use function Tak\Asyncio\retry;

use function Tak\Asyncio\filter;

use function Tak\Asyncio\settle;

list($user,$orders) = all([fn() : array => loadUser(7),fn() : array => loadOrders(7)]);

list($errors,$results) = settle(['a'=>fn() : int => 1,'b'=>fn() : never => throw new \Exception('no')]);

$fastest = race([fn() : string => mirror('eu'),fn() : string => mirror('us')]);

$working = any([fn() : string => mirror('eu'),fn() : string => mirror('us')]);

$big = first($operations,fn(int $value) : bool => $value > 100);

$sizes = map($urls,fn(string $url) : int => strlen(download($url)),concurrency : 16);

$alive = filter($hosts,fn(string $host) : bool => ping($host),concurrency : 32);

$body = retry(fn(int $attempt) : string => download($url),attempts : 5,delay : 0.2,factor : 2,limit : 10,jitter : true);
```

| Function | Result |
|------------|------------|
| `all($operations)` | Every result with the keys kept , the first failure cancels the rest and is thrown |
| `settle($operations)` | `[ $errors , $results ]` , nothing is thrown |
| `race($operations)` | The first one that finishes , result or failure , the rest is cancelled |
| `first($operations,$predicate)` | The first result that is accepted , a `CompositeError` when none is |
| `any($operations)` | The first success |
| `map($items,$callback,$concurrency)` | `all()` over a callback with a limit of running tasks |
| `filter($items,$predicate,$concurrency)` | The items whose predicate returned true |
| `timeout($operation,$seconds)` | The result or a `TimeoutError` , the operation is cancelled |
| `retry($operation,...)` | Calls again with backoff until it succeeds , `when` decides which errors are retried |

An operation is a callable or a `Future`. Callables become tasks of the combinator and are cancelled and joined before it returns , futures that were passed in are left alone

* * *

## 🌊 Flows

A `Flow` is a lazy stream , the producer only runs as fast as the consumer reads

```php
use Tak\Asyncio\Flow;

$flow = Flow::generate(function(\Closure $emit) : void {
    for($page = 1;$page <= 100;$page++){
        $emit(loadPage($page));
    }
},buffer : 4);

$titles = $flow->filter(fn(array $page) : bool => $page['public'])->map(fn(array $page) : string => $page['title'],concurrency : 8)->take(10)->toArray();

foreach(Flow::interval(1.0,5) as $tick){
    echo $tick , PHP_EOL;
}

$merged = Flow::merge(Flow::from($first),Flow::from($second))->chunk(50);
```

- Sources : `Flow::generate($producer,$buffer)` , `Flow::from($iterable,$buffer)` , `Flow::merge(...$sources)` , `Flow::interval($seconds,$count)`
- Operators : `map($callback,$concurrency)` keeps the order , `filter()` , `tap()` , `take()` , `skip()` , `chunk()` , `buffer()`
- Consumers : `foreach` , `toArray()` , `each()` , `reduce()` , `first()` , or by hand with `continue($timeout,$cancellation)` and `getCurrent()`
- Leaving the `foreach` early or calling `dispose()` cancels the producer , its `finally` blocks run and a later `$emit()` throws `Errors\DisposedError`

* * *

## 🔒 Synchronization

```php
use Tak\Asyncio\Sync\Mutex;

use Tak\Asyncio\Sync\Queue;

use Tak\Asyncio\Sync\Channel;

use Tak\Asyncio\Sync\Semaphore;

use Tak\Asyncio\Sync\RateLimiter;

use function Tak\Asyncio\async;

$mutex = new Mutex;

$mutex->synchronized(function() use(& $balance) : void {
    $balance = recalculate($balance);
});

$semaphore = new Semaphore(4);

$lock = $semaphore->acquire(timeout : 2);

try {
    work();
} finally {
    $lock->release();
}

$queue = new Queue(100);

async(function() use($queue) : void {
    foreach($queue as $job){
        handle($job);
    }
});

$queue->push($job);

$queue->close();

$limiter = new RateLimiter(rate : 50,burst : 10);

$limiter->acquire();
```

| Class | Behaviour |
|------------|------------|
| `Mutex` | One holder at a time , `acquire()` returns a lock with `release()` , `synchronized($callback)` releases by itself |
| `Semaphore($permits)` | Up to `$permits` holders , `acquire()` , `tryAcquire()` , `use($callback)` |
| `RwLock` | Many readers or one writer , waiting writers are not starved by new readers |
| `Queue($capacity)` | FIFO , `push()` waits while the queue is full , `pop()` waits while it is empty , `0` is unbounded , `close()` ends the iteration |
| `Channel($capacity)` | A queue whose default capacity `0` is a rendezvous , `send()` returns when a receiver took the item |
| `Event` | `wait()` until someone calls `set()` , `clear()` arms it again |
| `Latch($count)` | `wait()` until `countDown()` reached zero |
| `Barrier($parties)` | `wait()` until that many tasks wait , then all continue together |
| `RateLimiter($rate,$burst)` | Token bucket , `acquire($tokens)` waits for tokens , `tryAcquire()` does not wait |
| `Pipe($capacity)` | The older minimal queue , kept for compatibility |

- Every waiting call takes a `timeout` in seconds ( `-1` waits forever ) and a `Cancellation`
- Waiters are served in the order they arrived
- A waiter that is cancelled or times out leaves the line without losing a permit or an item
- `tryAcquire()` , `tryPush()` and `tryPop()` never suspend
- `getWaitingCount()` , `count()` , `isFull()` , `isEmpty()` and `getAvailable()` show the state

* * *

## ⚙️ The loop

```php
use Tak\Asyncio\Loop;

Loop::set('revolt');

$timer = Loop::repeat(1.0,fn() : int => print('tick'.PHP_EOL));

Loop::delay(5.5,fn() : null => Loop::cancel($timer));

Loop::onSignal(SIGINT,fn() : never => exit(0));

Loop::run();

echo Loop::name() , PHP_EOL;
```

`Loop` forwards to the active `Driver` : `sleep()` , `delay()` , `repeat()` , `defer()` , `queue()` , `onReadable()` , `onWritable()` , `onSignal()` , `cancel()` , `reference()` , `unreference()` , `isReferenced()` , `setErrorHandler()` , `getSuspension()` and `run()`

- `exit()` inside a task , a timer or any other callback ends the script with its status on both drivers and the shutdown functions still run
- What a callback throws goes to the handler of `Loop::setErrorHandler()` and the loop goes on , without a handler it ends the script
- `Loop::run()` returns when nothing referenced is left and can be called again , on Swoole a call inside a task waits there until the other tasks are done
- A delay that is longer than the loop can count , `INF` included , never fires and can still be cancelled
- `Loop::cancel()` accepts an id that already fired or was cancelled and does nothing then

The driver is Swoole when the extension is loaded in the CLI and Revolt otherwise. `Loop::set('revolt')` , `Loop::set('swoole')` or the environment variable `ASYNCIO_DRIVER` pick one explicitly , `Loop::set()` must be called before anything else uses the loop and throws a `LogicException` afterwards

* * *

## ⚠️ Limits

- Everything runs on one thread , a function that blocks or computes for a long time holds every task. Move such work to a worker with `Process\offload()` , see [process.md](process.md)
- On Swoole the shortest sleep is one millisecond , so `delay(0)` yields for a millisecond there
- A suspended task keeps its stack , roughly 10 to 20 KB , see the `tasks` benchmark in [testing.md](testing.md)
- An unbounded `Queue` , `Flow` buffer or `TaskGroup` grows as far as the producer pushes it , give them a capacity or a concurrency when the producer can be faster than the consumer