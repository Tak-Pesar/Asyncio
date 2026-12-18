<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Promise;

use Tak\Asyncio\Loop;

final class FutureState {
	public bool $isComplete = false;
	public bool $ignore = false;
	public mixed $result = null;
	public ? \Closure $catch = null;
	public ? \Closure $finally = null;
	public ? \Throwable $error = null;
	public array $suspensions = [];
	public array $callbacks = [];
	public int $next = 0;

	public function complete(mixed $value = null) : void {
		if($this->isComplete === false){
			$this->result = $value;
			$this->isComplete = true;
			$suspensions = $this->suspensions;
			$this->suspensions = [];
			foreach($suspensions as $suspension){
				$suspension->resume($value);
			}
			if(is_null($this->finally) === false){
				call_user_func($this->finally);
			}
			$this->settle();
		}
	}
	public function ignore() : void {
		$this->ignore = true;
	}
	public function catch(\Closure $catch) : void {
		$this->catch = $catch;
		if($this->isComplete and is_null($this->error) === false){
			Loop::queue($catch,$this->error);
		}
	}
	public function finally(\Closure $finally) : void {
		$this->finally = $finally;
		if($this->isComplete){
			Loop::queue($finally);
		}
	}
	public function done(\Closure $callback) : void {
		if($this->isComplete){
			Loop::queue($callback,$this->error,$this->result);
		} else {
			$this->callbacks []= $callback;
		}
	}
	public function error(\Throwable $throwable) : void {
		if($this->isComplete === false){
			$this->error = $throwable;
			$this->isComplete = true;
			$suspensions = $this->suspensions;
			$this->suspensions = [];
			foreach($suspensions as $suspension){
				if(is_null($this->catch) and $this->ignore === false){
					$suspension->throw($throwable);
				} else {
					$suspension->resume();
				}
			}
			if(is_null($this->catch) === false){
				call_user_func($this->catch,$throwable);
			}
			if(is_null($this->finally) === false){
				call_user_func($this->finally);
			}
			$this->settle();
		}
	}
	private function settle() : void {
		$callbacks = $this->callbacks;
		$this->callbacks = [];
		foreach($callbacks as $callback){
			Loop::queue($callback,$this->error,$this->result);
		}
	}
}

?>