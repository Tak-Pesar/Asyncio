<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Socket;

class ProxyError extends ConnectError {
	public function __construct(string $message,public readonly bool $permanent = false,public readonly ? int $status = null,? \Throwable $previous = null,public readonly ? string $location = null){
		parent::__construct($message,intval($status),$previous);
	}
}

?>
