<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Database;

use Tak\Asyncio\Cancellation;

interface Connection {
	public function connect(? Cancellation $cancellation = null) : void;

	public function ping(? Cancellation $cancellation = null) : bool;

	public function isAlive() : bool;

	public function isClosed() : bool;

	public function isIdle() : bool;

	public function close() : void;

	public function getConfig() : Config;
}

?>