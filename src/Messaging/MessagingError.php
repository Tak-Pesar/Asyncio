<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Messaging;

class MessagingError extends \RuntimeException {
	public function __construct(string $message,int $code = 0,? \Throwable $previous = null,public readonly bool $retryable = false){
		parent::__construct($message,$code,$previous);
	}
}

?>