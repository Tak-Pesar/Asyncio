<h1 align = 'center'>
  Asyncio Processes
</h1>

<p align = 'center'>
  Child processes with non-blocking streams and a pool of worker processes for blocking work
</p>

* * *

## 🧩 Overview

| Piece | Purpose |
|------------|------------|
| `Process\Process` | Starts a command without a shell , with streams , signals , limits and timeouts |
| `Process\Stream` | The non-blocking stdin , stdout and stderr of a process |
| `Process\Result` | Exit code , signal , output and duration of a finished command |
| `Process\WorkerPool` | A bounded pool of PHP worker processes that run tasks in parallel |
| `Process\Worker` | What a task can ask about the worker it runs in |

Processes are started with `proc_open` and an argument array , never through a shell , so arguments are passed as they are and need no escaping. `Process::shell()` is the explicit exception

* * *

## ▶️ Running commands

```php
<?php

require 'vendor/autoload.php';

use Tak\Asyncio\Loop;

use function Tak\Asyncio\async;

use function Tak\Asyncio\Process\run;

use function Tak\Asyncio\Process\start;

async(function() : void {
    $result = run(['git','log','--oneline','-5'],cwd : '/srv/app',timeout : 10);
    echo $result->code , PHP_EOL , $result->stdout;

    $json = run(['php','tool.php'],input : 'data on stdin',check : true)->json();

    $process = start(['ffmpeg','-i','in.mp4','out.webm'],stderr : 'null');
    foreach($process->getStdout()->lines() as $line){
        echo $line , PHP_EOL;
    }
    echo $process->wait() , PHP_EOL;
});

Loop::run();
```

`run($command,...)` waits for the command and returns a `Result` , `start($command,...)` returns the running `Process` , `shell($line,...)` runs a line through `/bin/sh -c` or `cmd /C`

| Option | Default | Meaning |
|------------|------------|------------|
| `cwd` | the current one | Working directory , it must exist |
| `env` , `inherit` | none , `true` | Extra environment variables , `inherit : false` starts with only those |
| `stdin` , `stdout` , `stderr` | `pipe` | `pipe` , `null` , `inherit` , a file path or a resource |
| `merge` | `false` | Send stderr into stdout |
| `limits` | none | Resource limits , see below |
| `timeout` , `grace` | `0` , `5` | Kill the process after `timeout` seconds , first `SIGTERM` and after `grace` seconds `SIGKILL` |
| `tree` | `false` | Signal the descendants of the process too |
| `verbatim` | `false` | Only on Windows : hand the arguments to the program as they are written , without quotes around them |
| `cancellation` | none | Terminates the process when it is cancelled |
| `input` | none | Only `run()` : a string or an iterable written to stdin while the output is read |
| `limit` | 64 MB | Only `run()` : the most output to keep , more is an error |
| `check` | `false` | Only `run()` : throw a `ProcessError` when the exit code is not `0` |

- `Result` : `code` , `signal` , `stdout` , `stderr` , `duration` , `isSuccessful()` , `lines()` , `json()` , `throw()`
- `Process` : `getPid()` , `isRunning()` , `wait($timeout)` , `getExitCode()` , `getSignal()` , `signal($signal)` , `terminate($grace)` , `kill()` , `getDuration()` , `getStats()`
- `Stream` : `read()` , `readExactly()` , `readLine()` , `readAll($limit)` , `lines()` , `write()` , `end()` , `close()` , every read takes a timeout and a cancellation
- `Process::find($name)` looks a command up in `PATH` , `Process::capabilities()` reports what works on this platform
- A missing command , an empty command , an argument with a NUL byte and a missing working directory throw a `ProcessError` before anything is started
- A process that is still running when its `Process` object is dropped is killed , `unreference()` lets the loop end while it runs

### Limits

```php
$result = run(['php','untrusted.php'],limits : ['cpu'=>5,'memory'=>256 << 20,'files'=>64,'processes'=>8,'filesize'=>10 << 20],timeout : 30);
```

`limits` sets POSIX resource limits in the child before the command starts : `cpu` seconds , `memory` , `data` , `stack` and `filesize` in bytes , `files` , `processes` and `core`. They need `ext-posix` , an unknown name or a platform without them throws a `ProcessError` instead of running unlimited

* * *

## 🧵 Worker pool

A worker is a separate PHP process , so a task there may block , compute for seconds or use a blocking extension without stopping the loop of the parent

```php
<?php

require 'vendor/autoload.php';

use Tak\Asyncio\Loop;

use Tak\Asyncio\Process\WorkerPool;

use function Tak\Asyncio\async;

use function Tak\Asyncio\await;

use function Tak\Asyncio\Process\offload;

async(function() : void {
    echo offload('hash_file','sha256','/srv/big.iso') , PHP_EOL;

    $pool = new WorkerPool(max : 4,taskTimeout : 60,maxTasks : 500);
    $thumbnails = $pool->map($images,[Thumbnailer::class,'make']);
    $future = $pool->submit('App\Tasks\report',[2025],priority : 10,progress : fn(mixed $update) : int => print($update.PHP_EOL));
    echo $future->await() , PHP_EOL;
    $pool->close();
});

Loop::run();
```

A task is a function name , a static method ( `[Class::class,'method']` or `'Class::method'` ) , or an object with `__invoke` or `[$object,'method']` whose object can be serialized. Arguments and results travel serialized between the processes

- **A closure can not be a task** , it can not be serialized. Put the code in a named function or a class the autoloader finds
- `offload($task,...$arguments)` uses a shared pool , `pool()` returns or replaces it
- `submit()` returns a `Future` , `run()` awaits it , `map($items,$task)` runs one task per item and keeps the keys
- Inside a task `Worker::emit($value)` sends progress to the `progress` closure and `Worker::isWorker()` tells where the code runs
- An exception in a task arrives as a `WorkerError` with the original class , message , code , file , line and trace
- What a task prints is passed to the `output` closure of the pool line by line , by default it goes to the stderr of the parent

| Option | Default | Meaning |
|------------|------------|------------|
| `max` | CPU count | The most workers |
| `min` | `0` | Workers kept alive while idle |
| `queueSize` | `1024` | Tasks that may wait , `submit()` waits for room beyond it |
| `idleTimeout` | `30` | Seconds before an idle worker above `min` stops |
| `taskTimeout` | `0` | Default deadline of a task , counted from the moment it starts running , the worker is killed and replaced |
| `maxTasks` | `0` | Recycle a worker after that many tasks |
| `retries` | `0` | Run a task again when its worker crashed |
| `policy` | `fifo` | `fifo` or `lifo` among tasks of the same priority |
| `bootstrap` | none | Files every worker loads at start |
| `env` , `cwd` , `ini` | inherited | Environment , directory and `php.ini` values of the workers |
| `limits` | none | Resource limits of every worker |
| `heartbeat` , `startTimeout` | `15` , `15` | Seconds between the health checks of idle workers and the time a worker may take to start |
| `maxMessageSize` | 64 MB | The largest serialized argument list or result |
| `autoload` | Composer's | The autoloader the workers load , also `ASYNCIO_AUTOLOAD` |
| `binary` | `PHP_BINARY` | The PHP binary of the workers |

- A worker that crashes or is killed fails only the task it was running , with the exit code or signal in the error , and is replaced
- A task that times out or is cancelled kills its worker , because a blocked process can not be interrupted in any other way
- `close($grace)` stops taking tasks , lets the running ones finish for `$grace` seconds and kills the rest , `kill()` stops everything at once
- `getStats()` reports workers , busy and idle counts , queued , completed , failed , crashed , timed out and retried tasks , `getWorkers()` lists every worker with its pid , state , task count and memory

* * *

## 🔁 Revolt and Swoole

- On Revolt with a POSIX system the pipes of a process are watched by the loop directly
- On Swoole and on Windows pipes can not be watched like that , so the child is connected through local TCP sockets instead. That is automatic , `sockets : true` forces it elsewhere
- On Windows a pipe can not be read without blocking the whole loop , so `sockets : false` is ignored there
- `write()` hands the data to the system in pieces of 64 KB and waits when the process is not reading. Windows takes a single write of any size into its own memory at once , so one large piece would never wait there
- On Windows a process that exits resets its sockets and what the parent had not read yet is lost , so stdout and stderr are written to temporary files there and read from them while the process runs. Nothing is lost that way , new output is seen within 20 ms and the files are removed when the stream ends. `files : true` does the same elsewhere , `files : false` goes back to sockets
- The worker pool keeps sockets on Windows too , its workers stay alive between tasks
- The exit of a process is noticed through a watch pipe on file descriptor 3 of the child , without polling and without `SIGCHLD`
- The API and the tests in `tests/ProcessTest.php` are the same on both drivers

* * *

## ⚠️ Limits

- No pseudo terminal , a program that insists on a TTY does not get one
- No process groups or sessions , `tree : true` finds the descendants through `/proc` at the moment of the signal , so it needs Linux
- Resource limits are soft limits set with `ext-posix` , a process may lower them further but a privileged one could raise them. The `memory` limit is the address space , which some runtimes reserve generously
- The `cpu` limit is set by `sh` inside the child , the process that starts it has usually used more CPU time than the limit and would be stopped by it
- Windows uses a socket for stdin , temporary files for stdout and stderr and `cmd /C` for `shell()` , signals , resource limits and `tree` are not available there
- PHP quotes every argument on Windows and escapes `&` , `|` , `%` and the like for `cmd` , so a line would reach it as one plain word. `shell()` starts `cmd /D /S /C "line"` with `verbatim : true` for that reason
- With temporary files a stream ends when the process itself exits , output of a grandchild that outlives it is not read , and the file grows with the output until then
- On Windows the exit of a process is noticed by polling , at most 50 ms late
- `Process::SIGUSR1` , `SIGUSR2` , `SIGCONT` and `SIGSTOP` carry the number of the platform , they differ between Linux , macOS and the BSDs
- The child gets file descriptor 3 , a program that uses that descriptor itself conflicts with it
- Workers are processes , not threads : arguments and results are copied , and a resource such as an open socket can not be passed