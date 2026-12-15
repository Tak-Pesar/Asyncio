<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Sync;

final class Permit implements Lock {
	public function __construct(private ? \Closure $release){
	}
	public function release(float $timeout = -1) : void {
		if(is_null($this->release) === false){
			$release = $this->release;
			$this->release = null;
			$release();
		}
	}
	public function isReleased() : bool {
		return is_null($this->release);
	}
}

?>