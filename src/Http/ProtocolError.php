<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Http;

final class ProtocolError extends HttpError {
	public function __construct(string $message,public readonly int $error = 1,public readonly int $stream = 0,bool $retryable = false,? \Throwable $previous = null){
		parent::__construct($message,0,$previous,$retryable);
	}
}

?>