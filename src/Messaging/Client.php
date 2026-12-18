<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Messaging;

interface Client {
	public function connect() : static;
	public function publish(string $topic,string $body,array $headers = array()) : mixed;
	public function subscribe(string $topic,? callable $handler = null) : Subscription;
	public function on(string $event,\Closure $listener) : static;
	public function isConnected() : bool;
	public function getStats() : array;
	public function close() : void;
}

?>