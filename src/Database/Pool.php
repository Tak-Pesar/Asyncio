<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database;

use Tak\Asyncio\Loop;

use Tak\Asyncio\Cancellation;

use Tak\Asyncio\Database\Errors\PoolError;

use Tak\Asyncio\Database\Errors\CancelledError;

final class Pool implements Executor {
	private Config $config;
	private array $idle = array();
	private array $busy = array();
	private array $waiters = array();
	private array $drains = array();
	private int $size = 0;
	private int $next = 0;
	private bool $closed = false;
	private ? string $timer = null;

	public function __construct(Config | string $config,private readonly int $max = 10,private readonly int $min = 0,private readonly float $idleTimeout = 60,private readonly float $healthInterval = 30,private ? \Closure $factory = null){
		$this->config = is_string($config) ? Config::parse($config) : $config;
		if($this->max < 1 or $this->min < 0 or $this->min > $this->max){
			throw new \InvalidArgumentException('Invalid pool limits !');
		}
		if($this->idleTimeout > 0){
			$reference = \WeakReference::create($this);
			$this->timer = Loop::repeat(max(0.1,$this->idleTimeout / 2),static fn() : null => $reference->get()?->reap());
			Loop::unreference($this->timer);
		}
	}
	public function acquire(? Cancellation $cancellation = null) : Connection {
		while(true){
			if($this->closed){
				throw new PoolError('The pool is closed');
			}
			if($cancellation?->isRequested()){
				throw new CancelledError('The operation was cancelled before a connection was acquired');
			}
			if($entry = array_pop($this->idle)){
				list($connection,$since) = $entry;
				if($connection->isAlive() and (microtime(true) - $since < $this->healthInterval or $connection->ping())){
					$this->busy[spl_object_id($connection)] = $connection;
					return $connection;
				}
				$this->size--;
				$connection->close();
				continue;
			}
			if($this->size < $this->max){
				$this->size++;
				try {
					$connection = is_null($this->factory) ? create($this->config) : call_user_func($this->factory,$this->config);
					$connection->connect($cancellation);
				} catch(\Throwable $error){
					$this->size--;
					$this->wake();
					throw $error;
				}
				if($this->closed){
					$this->size--;
					$connection->close();
					continue;
				}
				$this->busy[spl_object_id($connection)] = $connection;
				return $connection;
			}
			$suspension = Loop::getSuspension();
			$key = $this->next++;
			$this->waiters[$key] = $suspension;
			$id = $cancellation?->subscribe(function(? \Throwable $exception) use($key,$suspension) : void {
				if(array_key_exists($key,$this->waiters)){
					unset($this->waiters[$key]);
					$suspension->throw(new CancelledError('The operation was cancelled while waiting for a connection',0,$exception));
				}
			});
			try {
				$connection = $suspension->suspend();
			} finally {
				$cancellation?->unsubscribe(strval($id));
			}
			if($connection instanceof Connection){
				return $connection;
			}
		}
	}
	public function release(Connection $connection) : void {
		$id = spl_object_id($connection);
		if(array_key_exists($id,$this->busy) === false){
			return;
		}
		unset($this->busy[$id]);
		if($this->closed or $connection->isClosed() or $connection->isIdle() === false){
			$this->size--;
			$connection->close();
			$this->wake();
			$this->drained();
		} else if($this->waiters){
			$key = array_key_first($this->waiters);
			$suspension = $this->waiters[$key];
			unset($this->waiters[$key]);
			$this->busy[$id] = $connection;
			$suspension->resume($connection);
		} else {
			$this->idle []= array($connection,microtime(true));
		}
	}
	public function use(callable $callback,? Cancellation $cancellation = null) : mixed {
		$connection = $this->acquire($cancellation);
		try {
			return $callback($connection);
		} finally {
			$this->release($connection);
		}
	}
	public function query(string $sql,array $parameters = array(),? Cancellation $cancellation = null) : Result {
		return $this->use(static fn(Executor $connection) : Result => $connection->query($sql,$parameters,$cancellation),$cancellation);
	}
	public function execute(string $sql,array $parameters = array(),? Cancellation $cancellation = null) : Result {
		return $this->use(static fn(Sql $connection) : Result => $connection->execute($sql,$parameters,$cancellation),$cancellation);
	}
	public function stream(string $sql,array $parameters = array(),? Cancellation $cancellation = null) : Cursor {
		$connection = $this->acquire($cancellation);
		try {
			$cursor = $connection->stream($sql,$parameters,$cancellation);
		} catch(\Throwable $error){
			$this->release($connection);
			throw $error;
		}
		$fetch = static function() use($cursor) : ? array {
			return $cursor->fetch();
		};
		$close = function(bool $exhausted) use($cursor,$connection) : void {
			try {
				$cursor->close();
			} finally {
				$this->release($connection);
			}
		};
		return new Cursor($fetch,$close,$cursor->columns);
	}
	public function prepare(string $sql,? Cancellation $cancellation = null) : Statement {
		$this->use(static fn(Executor $connection) : null => $connection->prepare($sql,$cancellation)->close(),$cancellation);
		return new Statement(
			$sql,
			fn(array $parameters,? Cancellation $cancellation) : Result => $this->execute($sql,$parameters,$cancellation),
			fn(array $parameters,? Cancellation $cancellation) : Cursor => $this->stream($sql,$parameters,$cancellation)
		);
	}
	public function begin(? string $isolation = null,? Cancellation $cancellation = null) : Transaction {
		$connection = $this->acquire($cancellation);
		try {
			$transaction = $connection->begin($isolation,$cancellation);
		} catch(\Throwable $error){
			$this->release($connection);
			throw $error;
		}
		return $transaction->finally(fn() : null => $this->release($connection));
	}
	public function transaction(callable $callback,? string $isolation = null,? Cancellation $cancellation = null) : mixed {
		$transaction = $this->begin($isolation,$cancellation);
		try {
			$result = $callback($transaction);
			if($transaction->isActive()){
				$transaction->commit();
			}
			return $result;
		} catch(\Throwable $error){
			if($transaction->isActive()){
				try {
					$transaction->rollback();
				} catch(\Throwable){
				}
			}
			throw $error;
		}
	}
	public function __call(string $name,array $arguments) : mixed {
		return $this->use(static fn(Connection $connection) : mixed => $connection->$name(...$arguments));
	}
	public function getIdleCount() : int {
		return count($this->idle);
	}
	public function getBusyCount() : int {
		return count($this->busy);
	}
	public function getSize() : int {
		return $this->size;
	}
	public function getWaitingCount() : int {
		return count($this->waiters);
	}
	public function getConfig() : Config {
		return $this->config;
	}
	public function isClosed() : bool {
		return $this->closed;
	}
	public function close(float $timeout = -1) : void {
		if($this->closed === false){
			$this->closed = true;
			if(is_null($this->timer) === false){
				Loop::cancel($this->timer);
				$this->timer = null;
			}
			$idle = $this->idle;
			$this->idle = array();
			foreach($idle as list($connection)){
				$this->size--;
				$connection->close();
			}
			$waiters = $this->waiters;
			$this->waiters = array();
			foreach($waiters as $suspension){
				$suspension->resume();
			}
		}
		if($this->busy){
			$suspension = Loop::getSuspension();
			$key = $this->next++;
			$this->drains[$key] = $suspension;
			$id = $timeout > 0 ? Loop::delay($timeout,function() use($key,$suspension) : void {
				if(array_key_exists($key,$this->drains)){
					unset($this->drains[$key]);
					$suspension->resume(false);
				}
			}) : null;
			if($suspension->suspend() === false){
				foreach($this->busy as $connection){
					$connection->close();
				}
			} else if(is_null($id) === false){
				Loop::cancel($id);
			}
		}
	}
	private function wake() : void {
		if($this->waiters and $this->size < $this->max){
			$key = array_key_first($this->waiters);
			$suspension = $this->waiters[$key];
			unset($this->waiters[$key]);
			$suspension->resume();
		}
	}
	private function drained() : void {
		if($this->closed and empty($this->busy)){
			$drains = $this->drains;
			$this->drains = array();
			foreach($drains as $suspension){
				$suspension->resume(true);
			}
		}
	}
	private function reap() : void {
		$now = microtime(true);
		foreach($this->idle as $index => list($connection,$since)){
			if($this->size > $this->min and $now - $since >= $this->idleTimeout){
				unset($this->idle[$index]);
				$this->size--;
				$connection->close();
			}
		}
		$this->idle = array_values($this->idle);
	}
	public function __destruct(){
		if(is_null($this->timer) === false){
			Loop::cancel($this->timer);
		}
		foreach($this->idle as list($connection)){
			$connection->close();
		}
	}
}

?>