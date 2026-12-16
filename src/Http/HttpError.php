<?php

declare(strict_types = 1);

namespace Tak\Asyncio\Http;

class HttpError extends \RuntimeException {
	public function __construct(string $message,int $status = 0,? \Throwable $previous = null,public readonly bool $retryable = false,public readonly ? Response $response = null){
		parent::__construct($message,$status,$previous);
	}
	public function getStatus() : int {
		return $this->getCode();
	}
}

?>