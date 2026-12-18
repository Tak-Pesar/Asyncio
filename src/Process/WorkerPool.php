<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Process;

use Tak\Asyncio\Loop;

use Tak\Asyncio\TaskState;

use Tak\Asyncio\Cancellation;

use Tak\Asyncio\Sync\Waiters;

use Tak\Asyncio\Promise\Future;

use Tak\Asyncio\Promise\DeferredFuture;

use Tak\Asyncio\Errors\ClosedError;

use Tak\Asyncio\Errors\TimeoutError;

use Tak\Asyncio\Errors\CancelledError;

use function Tak\Asyncio\async;

final class WorkerPool {
	private array $workers = array();
	private array $queue = array();
	private array $running = array();
	private array $counters = array('submitted'=>0,'completed'=>0,'failed'=>0,'retried'=>0,'crashed'=>0,'spawned'=>0,'recycled'=>0,'timeouts'=>0,'cancelled'=>0);
	private int $sequence = 0;
	private int $failures = 0;
	private bool $closed = false;
	private ? string $sweeper = null;
	private ? string $last = null;
	private Waiters $space;
	private Waiters $settled;
	private array $files;
	private ? string $autoload;

	public function __construct(private int $max = 0,private int $min = 0,private int $queueSize = 1024,private float $idleTimeout = 30,private float $taskTimeout = 0,private int $maxTasks = 0,private int $retries = 0,string | array | null $bootstrap = null,private ? array $env = null,private ? string $cwd = null,private array $limits = array(),private array $ini = array(),private float $heartbeat = 15,private float $startTimeout = 15,private int $maxMessageSize = 1 << 26,private string $policy = 'fifo',private ? \Closure $output = null,private ? string $binary = null,? string $autoload = null){
		$this->max = $max > 0 ? $max : self::cpus();
		$this->min = max(0,min($min,$this->max));
		if(in_array($policy,array('fifo','lifo'),true) === false){
			throw new \InvalidArgumentException('The policy must be fifo or lifo');
		}
		$this->files = array_values(array_map(static fn(string $file) : string => realpath($file) ?: throw new ProcessError('The bootstrap file '.$file.' was not found'),(array) $bootstrap));
		$this->autoload = $autoload ?? self::autoloader();
		$this->space = new Waiters();
		$this->settled = new Waiters();
		$this->grow($this->min);
	}
	public static function cpus() : int {
		static $count = null;
		if(is_null($count)){
			$count = intval(getenv('NUMBER_OF_PROCESSORS') ?: 0);
			if($count < 1 and is_readable('/proc/cpuinfo')){
				$count = preg_match_all('/^processor\s*:/m',strval(@file_get_contents('/proc/cpuinfo')));
			} else if($count < 1 and in_array(PHP_OS_FAMILY,array('Darwin','BSD'),true) and function_exists('shell_exec')){
				$count = intval(@shell_exec('sysctl -n hw.ncpu 2>/dev/null'));
			}
			$count = max(1,min(64,intval($count) ?: 4));
		}
		return $count;
	}
	public static function autoloader() : ? string {
		$path = getenv('ASYNCIO_AUTOLOAD') ?: null;
		if(is_null($path) and class_exists(\Composer\Autoload\ClassLoader::class,false)){
			$path = dirname(strval((new \ReflectionClass(\Composer\Autoload\ClassLoader::class))->getFileName()),2).DIRECTORY_SEPARATOR.'autoload.php';
		}
		return (is_null($path) === false and is_file($path)) ? $path : null;
	}
	public function submit(callable | string | array | object $task,array $arguments = array(),float $timeout = 0,? Cancellation $cancellation = null,int $priority = 0,? \Closure $progress = null) : Future {
		if($this->closed){
			throw new ClosedError('The worker pool is closed');
		}
		$cancellation?->throwIfCancelled();
		if($task instanceof \Closure){
			throw new ProcessError('Closures can not be sent to a worker process , use a function name , a static method or an invokable object');
		}
		$id = ++$this->sequence;
		try {
			$frame = serialize(array('type'=>'task','id'=>$id,'task'=>$task,'arguments'=>array_values($arguments)));
		} catch(\Throwable $error){
			throw new ProcessError('The task can not be serialized : '.$error->getMessage(),0,$error);
		}
		if(strlen($frame) > $this->maxMessageSize){
			throw new ProcessError('The task is larger than '.$this->maxMessageSize.' bytes');
		}
		while(count($this->queue) >= $this->queueSize){
			$this->space->wait(-1,$cancellation);
			if($this->closed){
				throw new ClosedError('The worker pool is closed');
			}
		}
		$job = new \stdClass();
		$job->id = $id;
		$job->frame = $frame;
		$job->deferred = new DeferredFuture();
		$job->timeout = $timeout > 0 ? $timeout : $this->taskTimeout;
		$job->priority = $priority;
		$job->progress = $progress;
		$job->attempts = 0;
		$job->worker = null;
		$job->timer = null;
		$job->done = false;
		$job->cancellation = $cancellation;
		$job->subscription = $cancellation?->subscribe(function(? \Throwable $exception = null) use($job) : void {
			$this->counters['cancelled'] += intval($job->done === false);
			$this->abandon($job,$exception ?? new CancelledError('The task was cancelled'));
		});
		$this->queue[$id] = $job;
		$this->counters['submitted']++;
		$this->dispatch();
		return $job->deferred->getFuture();
	}
	public function run(callable | string | array | object $task,array $arguments = array(),float $timeout = 0,? Cancellation $cancellation = null,int $priority = 0,? \Closure $progress = null) : mixed {
		return $this->submit($task,$arguments,$timeout,TaskState::cancellation($cancellation),$priority,$progress)->await();
	}
	public function map(iterable $items,callable | string | array | object $task,float $timeout = 0,? Cancellation $cancellation = null) : array {
		$cancellation = TaskState::cancellation($cancellation);
		$futures = array();
		try {
			foreach($items as $key => $item){
				$futures[$key] = $this->submit($task,array($item),$timeout,$cancellation);
			}
			return array_map(static fn(Future $future) : mixed => $future->await(),$futures);
		} catch(\Throwable $error){
			array_map(static fn(Future $future) : Future => $future->ignore(),$futures);
			throw $error;
		}
	}
	public function getStats() : array {
		$states = array_count_values(array_map(static fn(\stdClass $worker) : string => $worker->state,$this->workers));
		return array_merge(array(
			'workers'=>count($this->workers),
			'starting'=>$states['starting'] ?? 0,
			'idle'=>($states['idle'] ?? 0) + ($states['checking'] ?? 0),
			'busy'=>$states['busy'] ?? 0,
			'queued'=>count($this->queue),
			'running'=>count($this->running)
		),$this->counters);
	}
	public function getWorkers() : array {
		return array_values(array_map(static fn(\stdClass $worker) : array => array('id'=>$worker->id,'pid'=>$worker->process->getPid(),'state'=>$worker->state,'tasks'=>$worker->tasks,'memory'=>$worker->memory,'age'=>microtime(true) - $worker->started),$this->workers));
	}
	public function isClosed() : bool {
		return $this->closed;
	}
	public function close(float $grace = 5) : void {
		if($this->closed === false){
			$this->closed = true;
			$this->space->fail(new ClosedError('The worker pool is closed'));
			$deadline = microtime(true) + max(0,$grace);
			while(count($this->queue) + count($this->running) > 0 and ($remaining = $deadline - microtime(true)) > 0){
				try {
					$this->settled->wait($remaining,null,null,false);
				} catch(TimeoutError){
					break;
				}
			}
			foreach(array_merge($this->queue,$this->running) as $job){
				$this->abandon($job,new ClosedError('The worker pool was closed before the task finished'));
			}
			foreach($this->workers as $worker){
				if($worker->state === 'idle'){
					$worker->state = 'stopping';
					async($this->stop(...),$worker)->ignore();
				} else if($worker->state !== 'stopping'){
					$worker->process->kill();
				}
			}
			$deadline = microtime(true) + 1;
			while(empty($this->workers) === false and ($remaining = $deadline - microtime(true)) > 0){
				try {
					$this->settled->wait($remaining,null,null,false);
				} catch(TimeoutError){
					break;
				}
			}
			$this->kill();
		}
	}
	public function kill() : void {
		$this->closed = true;
		if(is_null($this->sweeper) === false){
			Loop::cancel($this->sweeper);
			$this->sweeper = null;
		}
		$this->space->fail(new ClosedError('The worker pool is closed'));
		foreach(array_merge($this->queue,$this->running) as $job){
			$this->abandon($job,new ClosedError('The worker pool was closed before the task finished'));
		}
		foreach($this->workers as $worker){
			$worker->killed = true;
			$worker->process->kill();
			if($worker->state === 'idle'){
				$this->retire($worker,null);
			}
		}
	}
	private function dispatch() : void {
		$waiting = count($this->queue);
		if($waiting === 0 or $this->closed){
			return;
		}
		$idle = array_filter($this->workers,static fn(\stdClass $worker) : bool => $worker->state === 'idle');
		uasort($idle,static fn(\stdClass $a,\stdClass $b) : int => $b->since <=> $a->since);
		foreach($idle as $worker){
			if($waiting-- <= 0){
				break;
			}
			$worker->state = 'waking';
			async($this->work(...),$worker)->ignore();
		}
		$starting = count(array_filter($this->workers,static fn(\stdClass $worker) : bool => in_array($worker->state,array('starting','waking'),true)));
		$this->grow(min($this->max,count($this->workers) + max(0,$waiting) - $starting));
	}
	private function grow(int $target) : void {
		try {
			while(count($this->workers) < $target){
				$this->spawn();
			}
		} catch(\Throwable $error){
			$failure = new WorkerError('The workers can not be started : '.$error->getMessage(),0,$error);
			foreach($this->queue as $job){
				$this->abandon($job,$failure);
			}
		}
	}
	private function next() : ? \stdClass {
		$chosen = null;
		foreach($this->queue as $job){
			if(is_null($chosen) or $job->priority > $chosen->priority or ($job->priority === $chosen->priority and $this->policy === 'lifo')){
				$chosen = $job;
			}
		}
		if(is_null($chosen) === false){
			unset($this->queue[$chosen->id]);
			$this->space->wake();
		}
		return $chosen;
	}
	private function spawn() : void {
		$command = array($this->binary ?? PHP_BINARY);
		foreach($this->ini as $name => $value){
			array_push($command,'-d',$name.chr(61).$value);
		}
		array_push($command,__DIR__.DIRECTORY_SEPARATOR.'runner.php',strval($this->autoload),strval($this->maxMessageSize),...$this->files);
		$worker = new \stdClass();
		$worker->id = ++$this->sequence;
		$worker->process = Process::start($command,cwd : $this->cwd,env : $this->env,limits : $this->limits,files : false)->unreference();
		$worker->state = 'starting';
		$worker->job = null;
		$worker->tasks = 0;
		$worker->memory = 0;
		$worker->started = $worker->since = $worker->checked = microtime(true);
		$worker->log = strval(null);
		$worker->killed = false;
		$worker->pending = strval(null);
		$worker->killed = false;
		$this->workers[$worker->id] = $worker;
		$this->counters['spawned']++;
		$worker->relay = Loop::unreference(Loop::onReadable($worker->process->getStderr()->getResource(),fn() : null => $this->relay($worker)));
		async($this->boot(...),$worker)->ignore();
		if(is_null($this->sweeper) and ($this->idleTimeout > 0 or $this->heartbeat > 0)){
			$reference = \WeakReference::create($this);
			$interval = max(0.05,min(array_filter(array($this->idleTimeout,$this->heartbeat),static fn(float $value) : bool => $value > 0)) / 2);
			$this->sweeper = Loop::unreference(Loop::repeat($interval,static function() use($reference) : void {
				$reference->get()?->sweep();
			}));
		}
	}
	private function relay(\stdClass $worker) : null {
		$resource = $worker->process->getStderr()->getResource();
		$ended = is_resource($resource) === false;
		while($ended === false){
			$chunk = @fread($resource,1 << 16);
			if(is_string($chunk) and $chunk !== strval(null)){
				$worker->pending .= $chunk;
			} else {
				$ended = ($chunk === false or feof($resource));
				break;
			}
		}
		$lines = preg_split('/\r?\n/',$worker->pending);
		$worker->pending = $ended ? strval(null) : strval(array_pop($lines));
		foreach($lines as $line){
			if($line !== strval(null) or $ended === false){
				$worker->log = substr($worker->log.$line.PHP_EOL,-2048);
				try {
					is_null($this->output) ? fwrite(STDERR,$line.PHP_EOL) : ($this->output)($line,$worker->id);
				} catch(\Throwable){
				}
			}
		}
		if($ended and is_null($worker->relay) === false){
			Loop::cancel($worker->relay);
			$worker->relay = null;
		}
		return null;
	}
	private function boot(\stdClass $worker) : void {
		try {
			$ready = $this->receive($worker->process->getStdout(),$this->startTimeout);
			if(($ready['type'] ?? null) !== 'ready'){
				throw new WorkerError('The worker did not start correctly');
			}
		} catch(\Throwable $error){
			$this->retire($worker,$error);
			return;
		}
		$this->failures = 0;
		$worker->state = 'busy';
		$worker->since = microtime(true);
		$this->work($worker);
	}
	private function work(\stdClass $worker) : void {
		try {
			while($this->closed === false or empty($this->queue) === false){
				if($worker->process->isRunning() === false){
					throw new WorkerError('The worker stopped while it was idle');
				}
				$job = $this->next();
				if(is_null($job)){
					$worker->state = 'idle';
					$this->settled->wakeAll();
					return;
				}
				$this->execute($worker,$job);
				$worker->since = microtime(true);
				if($this->maxTasks > 0 and $worker->tasks >= $this->maxTasks){
					$this->counters['recycled']++;
					break;
				}
			}
		} catch(\Throwable $error){
			$this->retire($worker,$error);
			return;
		}
		$this->stop($worker);
	}
	private function check(\stdClass $worker) : void {
		try {
			$this->send($worker,serialize(array('type'=>'ping')));
			$pong = $this->receive($worker->process->getStdout(),max(1.0,$this->heartbeat));
			$worker->memory = intval($pong['memory'] ?? 0);
			$worker->checked = microtime(true);
		} catch(\Throwable $error){
			$this->retire($worker,new WorkerError('The worker did not answer the health check',0,$error));
			return;
		}
		$this->work($worker);
	}
	private function stop(\stdClass $worker) : void {
		$worker->state = 'stopping';
		$worker->killed = true;
		try {
			$this->send($worker,serialize(array('type'=>'stop')));
			$worker->process->getStdin()?->close();
			$worker->process->wait(2);
		} catch(\Throwable){
		}
		$this->retire($worker,null);
	}
	private function retire(\stdClass $worker,? \Throwable $failure) : void {
		if(array_key_exists($worker->id,$this->workers) === false){
			return;
		}
		$job = $worker->job;
		$worker->job = null;
		$starting = $worker->state === 'starting';
		$worker->state = 'stopped';
		unset($this->workers[$worker->id]);
		if(is_null($failure) === false and is_null($job) === false and $worker->killed === false and $worker->process->isRunning()){
			try {
				$worker->process->wait(0.25);
			} catch(\Throwable){
			}
		}
		$worker->process->isRunning() === false || $worker->process->kill();
		$this->relay($worker);
		if(is_null($worker->relay) === false){
			Loop::cancel($worker->relay);
			$worker->relay = null;
		}
		if(is_null($failure) === false and $this->closed === false and $worker->killed === false){
			$this->counters['crashed']++;
			$this->failures += intval($starting);
		}
		if(is_null($job) === false and $job->done === false){
			$this->crashed($worker,$job,$failure);
		}
		if($starting and $this->failures >= 3){
			$error = new WorkerError('The workers can not be started'.$this->detail($worker),0,$failure);
			foreach($this->queue as $queued){
				$this->abandon($queued,$error);
			}
			$this->failures = 0;
		}
		$this->settled->wakeAll();
		if($this->closed === false){
			$this->grow($this->min);
			$this->dispatch();
		}
	}
	private function execute(\stdClass $worker,\stdClass $job) : void {
		$stream = $worker->process->getStdout();
		$worker->state = 'busy';
		$worker->log = strval(null);
		$worker->job = $job;
		$job->worker = $worker;
		$job->attempts++;
		$this->running[$job->id] = $job;
		if($job->timeout > 0){
			$job->timer = Loop::delay($job->timeout,function() use($job) : void {
				$job->timer = null;
				$this->counters['timeouts'] += intval($job->done === false);
				$this->abandon($job,new TimeoutError('The task did not finish within '.$job->timeout.' seconds'));
			});
		}
		$this->send($worker,$job->frame);
		while(true){
			$message = $this->receive($stream,0);
			if(($message['id'] ?? null) !== $job->id){
				continue;
			}
			if($message['type'] === 'progress'){
				if(is_null($job->progress) === false and $job->done === false){
					try {
						($job->progress)($message['value']);
					} catch(\Throwable){
					}
				}
				continue;
			}
			$worker->tasks++;
			$worker->memory = intval($message['memory'] ?? $worker->memory);
			$worker->job = null;
			$worker->state = 'waking';
			$worker->since = microtime(true);
			if($message['type'] === 'result'){
				$this->settle($job,null,$message['value']);
			} else {
				$this->settle($job,new WorkerError(strval($message['message'] ?? 'The task failed'),intval($message['code'] ?? 0),null,$message['class'] ?? null,$message['origin'] ?? null,$message['trace'] ?? null));
			}
			break;
		}
	}
	private function crashed(\stdClass $worker,\stdClass $job,? \Throwable $failure) : void {
		unset($this->running[$job->id]);
		if($job->attempts <= $this->retries and $this->closed === false){
			is_null($job->timer) || Loop::cancel($job->timer);
			$job->timer = $job->worker = null;
			$this->counters['retried']++;
			$this->queue[$job->id] = $job;
		} else {
			$code = $worker->process->getExitCode();
			$this->settle($job,new WorkerError('The worker stopped while running the task'.(is_null($code) ? strval(null) : ' with the exit code '.$code).$this->detail($worker),0,$failure));
		}
	}
	private function detail(\stdClass $worker) : string {
		return trim($worker->log) === strval(null) ? strval(null) : ' : '.trim(substr(trim($worker->log),-512));
	}
	private function abandon(\stdClass $job,\Throwable $error) : void {
		if($job->done === false){
			$worker = $job->worker;
			$queued = array_key_exists($job->id,$this->queue);
			unset($this->queue[$job->id]);
			$this->settle($job,$error);
			if($queued){
				$this->space->wake();
			} else if(is_null($worker) === false and $worker->job === $job){
				$worker->killed = true;
				$worker->process->kill();
			}
		}
	}
	private function settle(\stdClass $job,? \Throwable $error,mixed $value = null) : void {
		if($job->done === false){
			$job->done = true;
			unset($this->running[$job->id]);
			is_null($job->timer) || Loop::cancel($job->timer);
			$job->timer = null;
			if(is_null($job->subscription) === false){
				$job->cancellation->unsubscribe($job->subscription);
				$job->subscription = $job->cancellation = null;
			}
			$this->counters[is_null($error) ? 'completed' : 'failed']++;
			if(is_null($error)){
				$job->deferred->complete($value);
			} else {
				$job->deferred->error($error);
			}
			$this->settled->wakeAll();
		}
	}
	private function sweep() : void {
		$now = microtime(true);
		$kept = count(array_filter($this->workers,static fn(\stdClass $worker) : bool => in_array($worker->state,array('stopping','stopped'),true) === false));
		foreach($this->workers as $worker){
			if($worker->state === 'idle'){
				if($worker->process->isRunning() === false){
					$this->retire($worker,new WorkerError('The worker stopped while it was idle'));
				} else if($this->idleTimeout > 0 and $now - $worker->since >= $this->idleTimeout and $kept > $this->min){
					$kept--;
					$worker->state = 'stopping';
					async($this->stop(...),$worker)->ignore();
				} else if($this->heartbeat > 0 and $now - max($worker->checked,$worker->since) >= $this->heartbeat){
					$worker->state = 'checking';
					async($this->check(...),$worker)->ignore();
				}
			}
		}
	}
	private function send(\stdClass $worker,string $frame) : void {
		$worker->process->getStdin()->write(pack('N',strlen($frame)).$frame);
	}
	private function receive(Stream $stream,float $timeout) : array {
		$length = unpack('N',$stream->readExactly(4,$timeout))[1];
		if($length > $this->maxMessageSize){
			throw new WorkerError('The worker sent a message of '.$length.' bytes');
		}
		$message = unserialize($stream->readExactly($length,$timeout));
		return is_array($message) ? $message : throw new WorkerError('The worker sent a message that can not be read');
	}
	public function __destruct(){
		$this->kill();
	}
}

?>