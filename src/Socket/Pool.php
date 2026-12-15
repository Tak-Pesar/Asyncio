<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Socket;

use Tak\Asyncio\Loop;

use Tak\Asyncio\Cancellation;

use Tak\Asyncio\Sync\Waiters;

use Tak\Asyncio\Errors\ClosedError;

final class Pool {
	private array $idle = array();
	private array $counts = array();
	private array $waiters = array();
	private Waiters $global;
	private int $total = 0;
	private bool $closed = false;
	private ? string $timer = null;
	private array $stats = array('created'=>0,'reused'=>0,'discarded'=>0,'waited'=>0);

	public function __construct(private readonly \Closure $factory,private readonly int $maxPerKey = 8,private readonly int $maxTotal = 256,private readonly float $idleTimeout = 60,private readonly ? \Closure $validate = null,private readonly ? \Closure $destroy = null){
		if($maxPerKey < 1 or $maxTotal < 1){
			throw new \InvalidArgumentException('Invalid pool limits !');
		}
		$this->global = new Waiters;
		if($idleTimeout > 0){
			$reference = \WeakReference::create($this);
			$this->timer = Loop::repeat(max(0.1,$idleTimeout / 2),static fn() : null => $reference->get()?->reap());
			Loop::unreference($this->timer);
		}
	}
	public function acquire(string $key,float $timeout = -1,? Cancellation $cancellation = null) : object {
		while(true){
			if($this->closed){
				throw new ClosedError('The pool is closed');
			}
			while(empty($this->idle[$key]) === false){
				list($connection) = array_pop($this->idle[$key]);
				if(is_null($this->validate) or call_user_func($this->validate,$connection)){
					$this->stats['reused']++;
					return $connection;
				}
				$this->discard($key,$connection);
			}
			unset($this->idle[$key]);
			if(($this->counts[$key] ?? 0) < $this->maxPerKey){
				if($this->total >= $this->maxTotal and $this->evict() === false){
					$this->stats['waited']++;
					$this->global->wait($timeout,$cancellation);
					continue;
				}
				$this->counts[$key] = ($this->counts[$key] ?? 0) + 1;
				$this->total++;
				try {
					$connection = call_user_func($this->factory,$key,$cancellation);
				} catch(\Throwable $error){
					$this->forget($key);
					throw $error;
				}
				$this->stats['created']++;
				return $connection;
			}
			$this->stats['waited']++;
			$this->waiters[$key] ??= new Waiters;
			$connection = $this->waiters[$key]->wait($timeout,$cancellation);
			if(is_object($connection)){
				$this->stats['reused']++;
				return $connection;
			}
		}
	}
	public function release(string $key,object $connection,bool $reusable = true) : void {
		if($this->closed or $reusable === false or (is_null($this->validate) === false and call_user_func($this->validate,$connection) === false)){
			$this->discard($key,$connection);
		} else if(isset($this->waiters[$key]) and $this->waiters[$key]->wake($connection)){
			return;
		} else {
			$this->idle[$key] []= array($connection,microtime(true));
		}
	}
	public function discard(string $key,object $connection) : void {
		$this->stats['discarded']++;
		try {
			is_null($this->destroy) ? (method_exists($connection,'close') and $connection->close()) : call_user_func($this->destroy,$connection);
		} catch(\Throwable){
		}
		$this->forget($key);
	}
	private function forget(string $key) : void {
		$this->total--;
		if(--$this->counts[$key] <= 0){
			unset($this->counts[$key]);
		}
		if(isset($this->waiters[$key]) and $this->waiters[$key]->wake() === false and count($this->waiters[$key]) === 0){
			unset($this->waiters[$key]);
		}
		$this->global->wake();
	}
	private function evict() : bool {
		foreach($this->idle as $key => $entries){
			foreach($entries as $index => list($connection)){
				unset($this->idle[$key][$index]);
				if(empty($this->idle[$key])){
					unset($this->idle[$key]);
				}
				$this->discard($key,$connection);
				return true;
			}
		}
		return false;
	}
	private function reap() : void {
		$now = microtime(true);
		foreach($this->idle as $key => $entries){
			foreach($entries as $index => list($connection,$since)){
				if($now - $since >= $this->idleTimeout){
					unset($this->idle[$key][$index]);
					$this->discard($key,$connection);
				}
			}
			if(empty($this->idle[$key])){
				unset($this->idle[$key]);
			} else {
				$this->idle[$key] = array_values($this->idle[$key]);
			}
		}
	}
	public function getStats() : array {
		return $this->stats + array('total'=>$this->total,'idle'=>array_sum(array_map(count(...),$this->idle)),'keys'=>count($this->counts));
	}
	public function getIdleCount(? string $key = null) : int {
		return is_null($key) ? array_sum(array_map(count(...),$this->idle)) : count($this->idle[$key] ?? array());
	}
	public function getSize(? string $key = null) : int {
		return is_null($key) ? $this->total : ($this->counts[$key] ?? 0);
	}
	public function isClosed() : bool {
		return $this->closed;
	}
	public function close() : void {
		if($this->closed === false){
			$this->closed = true;
			if(is_null($this->timer) === false){
				Loop::cancel($this->timer);
				$this->timer = null;
			}
			$idle = $this->idle;
			$this->idle = array();
			foreach($idle as $key => $entries){
				foreach($entries as list($connection)){
					$this->discard($key,$connection);
				}
			}
			$error = new ClosedError('The pool is closed');
			foreach($this->waiters as $waiters){
				$waiters->fail($error);
			}
			$this->global->fail($error);
		}
	}
	public function __destruct(){
		if(is_null($this->timer) === false){
			Loop::cancel($this->timer);
		}
	}
}

?>