<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Sync;

use Tak\Asyncio\Loop;

use Tak\Asyncio\Cancellation;

final class RateLimiter {
	private Waiters $waiters;
	private float $tokens;
	private float $updated;
	private ? string $timer = null;

	public function __construct(private readonly float $rate,private readonly int $burst = 1){
		if($rate <= 0 or $burst < 1){
			throw new \InvalidArgumentException('The rate and the burst of a limiter must be positive');
		}
		$this->waiters = new Waiters;
		$this->tokens = floatval($burst);
		$this->updated = microtime(true);
	}
	public function acquire(int $tokens = 1,float $timeout = -1,? Cancellation $cancellation = null) : void {
		if($tokens < 1 or $tokens > $this->burst){
			throw new \InvalidArgumentException('The number of tokens must be between 1 and the burst of '.$this->burst);
		}
		if($this->tryAcquire($tokens) === false){
			$this->schedule($tokens);
			try {
				$this->waiters->wait($timeout,$cancellation,$tokens);
			} catch(\Throwable $error){
				$this->pump();
				throw $error;
			}
		}
	}
	public function tryAcquire(int $tokens = 1) : bool {
		$this->refill();
		if(count($this->waiters) === 0 and $this->tokens >= $tokens){
			$this->tokens -= $tokens;
			return true;
		} else {
			return false;
		}
	}
	public function getAvailable() : float {
		$this->refill();
		return $this->tokens;
	}
	public function getWaitingCount() : int {
		return count($this->waiters);
	}
	private function refill() : void {
		$now = microtime(true);
		$this->tokens = min(floatval($this->burst),$this->tokens + ($now - $this->updated) * $this->rate);
		$this->updated = $now;
	}
	private function schedule(int $tokens) : void {
		if(is_null($this->timer)){
			$this->timer = Loop::delay(max(0.001,($tokens - $this->tokens) / $this->rate),function() : void {
				$this->timer = null;
				$this->pump();
			});
		}
	}
	private function pump() : void {
		$this->refill();
		while(is_null($tokens = $this->waiters->peek()) === false){
			if($this->tokens + 1e-9 >= $tokens){
				$this->tokens = max(0.0,$this->tokens - $tokens);
				$this->waiters->wake();
			} else {
				$this->schedule($tokens);
				return;
			}
		}
		if(is_null($this->timer) === false){
			Loop::cancel($this->timer);
			$this->timer = null;
		}
	}
	public function __destruct(){
		if(is_null($this->timer) === false){
			Loop::cancel($this->timer);
		}
	}
}

?>