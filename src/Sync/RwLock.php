<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Sync;

use Tak\Asyncio\Cancellation;

final class RwLock {
	private Waiters $waiters;
	private int $readers = 0;
	private bool $writer = false;

	public function __construct(){
		$this->waiters = new Waiters;
	}
	public function acquireRead(float $timeout = -1,? Cancellation $cancellation = null) : Lock {
		if($this->writer === false and count($this->waiters) === 0){
			$this->readers++;
		} else {
			try {
				$this->waiters->wait($timeout,$cancellation,false);
			} catch(\Throwable $error){
				$this->grant();
				throw $error;
			}
		}
		return new Permit(function() : void {
			$this->readers--;
			$this->grant();
		});
	}
	public function acquireWrite(float $timeout = -1,? Cancellation $cancellation = null) : Lock {
		if($this->writer === false and $this->readers === 0 and count($this->waiters) === 0){
			$this->writer = true;
		} else {
			try {
				$this->waiters->wait($timeout,$cancellation,true);
			} catch(\Throwable $error){
				$this->grant();
				throw $error;
			}
		}
		return new Permit(function() : void {
			$this->writer = false;
			$this->grant();
		});
	}
	public function read(callable $callback,float $timeout = -1,? Cancellation $cancellation = null) : mixed {
		$lock = $this->acquireRead($timeout,$cancellation);
		try {
			return $callback();
		} finally {
			$lock->release();
		}
	}
	public function write(callable $callback,float $timeout = -1,? Cancellation $cancellation = null) : mixed {
		$lock = $this->acquireWrite($timeout,$cancellation);
		try {
			return $callback();
		} finally {
			$lock->release();
		}
	}
	public function getReaders() : int {
		return $this->readers;
	}
	public function isWriting() : bool {
		return $this->writer;
	}
	public function getWaitingCount() : int {
		return count($this->waiters);
	}
	private function grant() : void {
		while($this->writer === false and count($this->waiters) > 0){
			if($this->waiters->peek()){
				if($this->readers === 0){
					$this->writer = true;
					$this->waiters->wake();
				}
				break;
			} else {
				$this->readers++;
				$this->waiters->wake();
			}
		}
	}
}

?>