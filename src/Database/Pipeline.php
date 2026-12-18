<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database;

use Tak\Asyncio\Cancellation;

use Tak\Asyncio\Sync\Mutex;

use Tak\Asyncio\Database\Errors\ConnectionError;

abstract class Pipeline implements Connection {
	protected Config $config;
	protected Stream $stream;
	protected Mutex $mutex;
	protected bool $reading = false;
	protected bool $closed = false;

	public function __construct(Config | string $config){
		$this->config = is_string($config) ? Config::parse($config) : $config;
		$this->stream = new Stream($this->config);
		$this->mutex = new Mutex;
	}
	public function connect(? Cancellation $cancellation = null) : void {
		$this->closed = false;
		$this->ready();
	}
	public function isAlive() : bool {
		return $this->stream->isAlive();
	}
	public function isClosed() : bool {
		return $this->closed or $this->stream->isClosed();
	}
	public function close() : void {
		$this->closed = true;
		$this->fail(new ConnectionError('The connection is closed'));
	}
	public function getConfig() : Config {
		return $this->config;
	}
	protected function ready() : void {
		if($this->reading or $this->stream->isAlive()){
			return;
		}
		$lock = $this->mutex->acquire();
		try {
			if($this->stream->isAlive() === false){
				if($this->closed){
					throw new ConnectionError('The connection is closed');
				}
				$this->establish();
			}
		} finally {
			$lock->release();
		}
	}
	abstract protected function establish() : void;

	abstract protected function fail(\Throwable $error) : void;
}

?>